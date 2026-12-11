"""Durable per-recipient, per-entry checkpoints for YouTube collections."""

import asyncio
import json
import re
import sys
from dataclasses import replace
from pathlib import Path
from typing import TYPE_CHECKING
from urllib.parse import urlencode

from aiogram.exceptions import TelegramAPIError
from aiogram.types import InlineKeyboardButton, InlineKeyboardMarkup

from .media import CommandError, run, workspace
from .model import MediaError, Request, Subscriber
from .providers import Gallery, YtDlp, classify, is_board, youtube_url
from .store import Store

if TYPE_CHECKING:
    from .jobs import Jobs

MAX_ENTRIES = 500
# Retries may repeat downloads, never confirmed Telegram deliveries.
SCHEMA = """
CREATE TABLE IF NOT EXISTS collection_items (
 chat INTEGER NOT NULL, message INTEGER NOT NULL, pos INTEGER NOT NULL, video TEXT,
 state TEXT NOT NULL DEFAULT 'pending',
 PRIMARY KEY(chat,message,pos),
 FOREIGN KEY(chat,message) REFERENCES subscribers(chat,message) ON DELETE CASCADE
);
"""


async def entries(request: Request, directory: Path, budget: int) -> list[tuple[int, str | None]]:
    first = request.range_start
    last = request.range_end or first + MAX_ENTRIES - 1
    if not 1 <= first <= last <= 10000 or last - first + 1 > MAX_ENTRIES:
        raise MediaError("collection_range", f"Обери до {MAX_ENTRIES} позицій за раз.")
    end = last if request.range_end else last + 1
    if request.action == "board":
        if not is_board(request.platform, request.source):
            raise MediaError("board", "Потрібне посилання на публічну дошку або її розділ.")
        # Checkpoint pin ID + within-pin media position, never a short-lived CDN URL.
        try:
            raw = await run(
                sys.executable,
                "-m",
                "gallery_dl",
                "--config-ignore",
                "--no-input",
                "--range",
                f"1-{end}",
                "--print",
                "{id}:{num}",
                "--",
                request.source,
                directory=directory,
                budget=budget,
            )
        except CommandError as exc:
            raise classify(exc.stderr) from exc
        refs = list(dict.fromkeys(raw.decode().splitlines()))
        if any(not re.fullmatch(r"[0-9]{1,30}:[1-9][0-9]{0,3}", ref) for ref in refs):
            raise MediaError("board_metadata", "Pinterest не повернув стабільні позиції.")
        if not request.range_end and len(refs) > last:
            raise MediaError("collection_range", f"Понад {MAX_ENTRIES} елементів. Обери діапазон.")
        result: list[tuple[int, str | None]] = [
            (i, refs[i - 1]) for i in range(first, min(last, len(refs)) + 1)
        ]
        if not result:
            raise MediaError("empty", "Дошка або цей діапазон порожні.")
        return result
    try:
        raw = await run(
            sys.executable,
            "-m",
            "yt_dlp",
            "--ignore-config",
            "--no-plugin-dirs",
            "--flat-playlist",
            "--yes-playlist",
            "--ignore-errors",
            "--no-progress",
            "--socket-timeout",
            "12",
            "--retries",
            "1",
            "--use-extractors",
            "youtube:tab,youtube",
            "--playlist-items",
            f"{first}:{end}",
            "--print",
            "%(.{id,playlist_index})j",
            "--",
            youtube_url(request),
            directory=directory,
            budget=budget,
        )
    except CommandError as exc:
        raise classify(exc.stderr) from exc
    found: list[tuple[int, str | None]] = []
    seen: set[int] = set()
    try:
        for line in raw.splitlines():
            row = json.loads(line)
            pos = int(row["playlist_index"])
            if pos in seen or not first <= pos <= end:
                raise ValueError
            seen.add(pos)
            video = str(row.get("id") or "")
            found.append((pos, video if re.fullmatch(r"[A-Za-z0-9_-]{11}", video) else None))
    except (KeyError, TypeError, ValueError) as exc:
        raise MediaError("collection_metadata", "Не вдалося прочитати позиції плейлиста.") from exc
    if not request.range_end and any(pos > last for pos, _ in found):
        raise MediaError("collection_range", f"Понад {MAX_ENTRIES} позицій. Обери конкретний діапазон.")
    if not found:
        raise MediaError("empty", "Немає доступних елементів у цьому діапазоні.")
    return sorted(found)


async def fill(store: Store, sub: Subscriber, tracks: list[tuple[int, str | None]]) -> None:
    async with store.atomic():
        await store.db.executemany(
            "INSERT OR IGNORE INTO collection_items(chat,message,pos,video) VALUES (?,?,?,?)",
            [(sub.chat, sub.status_message, pos, ref) for pos, ref in tracks],
        )


async def set_state(store: Store, sub: Subscriber, pos: int, state: str) -> None:
    async with store.lock:
        await store.write(
            "UPDATE collection_items SET state=? WHERE chat=? AND message=? AND pos=?",
            (state, sub.chat, sub.status_message, pos),
        )


async def mark(store: Store, sub: Subscriber, action: str) -> bool:
    """Pause after current item, resume pending items, or explicitly retry failures."""
    key = sub.chat, sub.status_message
    async with store.atomic():
        row = await store.one(
            """SELECT j.id,j.state job_state,j.key,s.state sub_state FROM subscribers s
             JOIN jobs j ON j.id=s.job WHERE s.chat=? AND s.message=? AND s.user=?
             AND EXISTS (SELECT 1 FROM collection_items WHERE chat=s.chat AND message=s.message)""",
            (*key, sub.user),
        )
        if row is None:
            return False
        if action == "cancel":
            if row["sub_state"] not in {"pending", "sending", "paused", "failed"}:
                return False
            await store.write(
                "UPDATE collection_items SET state='cancelled' WHERE chat=? AND message=? "
                "AND state='pending'",
                key,
            )
            await store.write("UPDATE subscribers SET state='cancelled' WHERE chat=? AND message=?", key)
            return True
        if action == "pause":
            if row["sub_state"] not in {"pending", "sending"}:
                return False
            return bool(
                await store.write("UPDATE subscribers SET state='paused' WHERE chat=? AND message=?", key)
            )
        if action not in {"resume", "retry"} or row["sub_state"] not in {"failed", "paused", "uncertain"}:
            return False
        if action == "retry":
            await store.write(
                "UPDATE collection_items SET state='pending' WHERE chat=? AND message=? AND state='failed'",
                key,
            )
        if not await store.one(
            "SELECT 1 FROM collection_items WHERE chat=? AND message=? AND state='pending'", key
        ):
            return False
        if await store.one(
            "SELECT 1 FROM jobs WHERE key=? AND id!=? AND state IN ('queued','running')",
            (row["key"], row["id"]),
        ):
            raise MediaError("busy", "Цей плейлист ще обробляється. Спробуй пізніше.")
        await store.write("UPDATE subscribers SET state='pending' WHERE chat=? AND message=?", key)
        if row["job_state"] not in {"queued", "running"}:
            await store.write("UPDATE jobs SET state='queued',finished=NULL WHERE id=?", (row["id"],))
        return True


async def render(jobs: "Jobs", sub: Subscriber, active: bool = False) -> None:
    async with jobs.store.lock:
        rows = await jobs.store.rows(
            "SELECT state,COUNT(*) n FROM collection_items WHERE chat=? AND message=? GROUP BY state",
            (sub.chat, sub.status_message),
        )
    counts = {row["state"]: row["n"] for row in rows}
    if not counts:
        return
    done, failed, unsure = counts.get("done", 0), counts.get("failed", 0), counts.get("uncertain", 0)
    text = f"Колекція · надіслано {done}/{sum(counts.values())}"
    if failed:
        text += f" · невдало {failed}"
    if unsure:
        text += f" · перевір чат: {unsure} непідтверджених"
    if counts.get("cancelled"):
        text += f" · скасовано {counts['cancelled']}"
    keys = []
    if active:
        keys.append(InlineKeyboardButton(text="Пауза після елемента", callback_data="collection:pause"))
        keys.append(InlineKeyboardButton(text="Скасувати", callback_data="collection:cancel"))
    else:
        if counts.get("pending"):
            keys.append(InlineKeyboardButton(text="Продовжити", callback_data="collection:resume"))
        if failed:
            keys.append(InlineKeyboardButton(text="Повторити невдалі", callback_data="collection:retry"))
    try:
        await jobs.bot.edit_message_text(
            text,
            chat_id=sub.chat,
            message_id=sub.status_message,
            reply_markup=InlineKeyboardMarkup(inline_keyboard=[keys]) if keys else None,
        )
    except TelegramAPIError:
        pass


async def deliver(jobs: "Jobs", request: Request, sub: Subscriber, directory: Path) -> None:
    key = sub.chat, sub.status_message
    if not await jobs.store.one("SELECT 1 FROM collection_items WHERE chat=? AND message=?", key):
        async with asyncio.timeout(jobs.config.timeout):
            await fill(jobs.store, sub, await entries(request, directory, jobs.config.max_upload))
    # Freeze item identities once; moving or inserting a YouTube playlist entry does not change a retry.
    provider = next((p for p in jobs.providers.choices(request) if isinstance(p, (YtDlp, Gallery))), None)
    if provider is None:
        raise MediaError("disabled", "Маршрут колекції вимкнено.")
    host = (
        "music.youtube.com" if request.source.startswith("https://music.youtube.com/") else "www.youtube.com"
    )
    await render(jobs, sub, True)
    while True:
        async with jobs.store.atomic():
            current = await jobs.store.one("SELECT state FROM subscribers WHERE chat=? AND message=?", key)
            if not current or current["state"] != "sending":
                break
            item = await jobs.store.one(
                "SELECT * FROM collection_items WHERE chat=? AND message=? AND state='pending' "
                "ORDER BY pos LIMIT 1",
                key,
            )
            if not item:
                failed = await jobs.store.one(
                    "SELECT 1 FROM collection_items WHERE chat=? AND message=? "
                    "AND state IN ('failed','uncertain')",
                    key,
                )
                await jobs.store.write(
                    "UPDATE subscribers SET state=? WHERE chat=? AND message=?",
                    ("failed" if failed else "done", *key),
                )
                break
        pos, video = int(item["pos"]), item["video"]
        if not video:
            await set_state(jobs.store, sub, pos, "failed")
            continue
        single = replace(
            request,
            source=f"https://{host}/watch?" + urlencode({"v": video}),
            action="mp3" if request.action == "playlist_mp3" else "video",
            range_start=1,
            range_end=0,
        )
        if request.action == "board":
            pin_id, index = video.split(":", 1)
            single = replace(
                request,
                source=f"https://www.pinterest.com/pin/{pin_id}/",
                range_start=int(index),
                range_end=int(index),
            )
        try:
            if await jobs.store.disabled(request.platform):
                raise MediaError("disabled", "Платформу вимкнено.")
            async with workspace(directory) as temp:
                async with asyncio.timeout(jobs.config.timeout):
                    result = await provider.fetch(single, temp)
                if len(result.files) != 1:
                    raise MediaError("collection_item", "Не отримано один файл.")
                async with jobs.store.atomic():
                    owner = await jobs.store.one(
                        "SELECT state FROM subscribers WHERE chat=? AND message=?", key
                    )
                    if not owner or owner["state"] == "cancelled":
                        break
                    await jobs.store.write(
                        "UPDATE collection_items SET state='sending' WHERE chat=? AND message=? AND pos=?",
                        (*key, pos),
                    )
                try:
                    await jobs.send_artifact(sub, result.files[0])
                except TelegramAPIError:
                    # Telegram might have accepted this send before a network break.
                    await set_state(jobs.store, sub, pos, "uncertain")
                else:
                    await set_state(jobs.store, sub, pos, "done")
        except (MediaError, TimeoutError):
            await set_state(jobs.store, sub, pos, "failed")
        await render(jobs, sub, True)
    await render(jobs, sub)
