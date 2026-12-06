import asyncio
import re
import time
from pathlib import Path
from typing import Any

import aiohttp

from .model import MediaError, Result

SPECIAL = re.compile(r'([+\-!(){}\[\]^"~*?:\\/])')
SEARCH_ENDPOINT = "https://musicbrainz.org/ws/2/recording"
AUDD_ENDPOINT = "https://api.audd.io/"


class Music:
    def __init__(self, session: aiohttp.ClientSession, contact: str, token: str):
        self.session = session
        self.contact = contact
        self.token = token
        self.search_lock = asyncio.Lock()
        self.last_search = 0.0
        self.cache: dict[str, tuple[float, str]] = {}

    async def search(self, title: str) -> str:
        title = " ".join(title.split())[:100].strip()
        if len(title) < 2:
            raise MediaError("search_query", "Введи назву треку, за бажанням додай виконавця.")
        if not self.contact:
            raise MediaError("music_disabled", "Пошук музики ще не налаштований.")
        async with self.search_lock:
            now = time.monotonic()
            key = title.casefold()
            if key in self.cache and now - self.cache[key][0] < 300:
                return self.cache[key][1]
            await asyncio.sleep(max(0.0, self.last_search + 1.05 - now))
            self.last_search = time.monotonic()
            escaped = SPECIAL.sub(r"\\\1", title)
            try:
                async with self.session.get(
                    SEARCH_ENDPOINT,
                    params={"query": escaped, "fmt": "json", "limit": "5"},
                    headers={"User-Agent": f"MySaver/0.1 ({self.contact})"},
                    allow_redirects=False,
                ) as response:
                    response.raise_for_status()
                    payload: dict[str, Any] = await response.json()
            except (aiohttp.ClientError, TimeoutError) as exc:
                raise MediaError("music_search", "Каталог музики зараз недоступний.") from exc
            lines = []
            for record in payload.get("recordings", []):
                title = str(record.get("title", ""))[:110]
                artists = ", ".join(str(credit.get("name", "")) for credit in record.get("artist-credit", []))
                ref = record.get("id", "")
                if not re.fullmatch(r"[0-9a-f-]{36}", ref):
                    continue
                suffix = record.get("disambiguation", "")
                alternate = f" · {suffix[:80]}" if isinstance(suffix, str) and suffix else ""
                lines.append(f"{title} · {artists[:95]}{alternate}\nhttps://musicbrainz.org/recording/{ref}")
            result = "Знайшов у MusicBrainz\n\n" + "\n\n".join(lines) if lines else "Треків не знайшов."
            if len(self.cache) >= 128:
                self.cache.pop(next(iter(self.cache)))
            self.cache[key] = (time.monotonic(), result)
            return result

    async def recognize(self, sample: Path) -> Result:
        if not self.token:
            raise MediaError("recognition_disabled", "Розпізнавання ще не налаштоване.")
        data = aiohttp.FormData()
        data.add_field("api_token", self.token)
        try:
            audio = await asyncio.to_thread(sample.read_bytes)
            data.add_field("file", audio, filename="sample.mp3", content_type="audio/mpeg")
            async with self.session.post(AUDD_ENDPOINT, data=data, allow_redirects=False) as res:
                res.raise_for_status()
                payload: dict[str, Any] = await res.json()
        except (aiohttp.ClientError, TimeoutError, OSError) as exc:
            raise MediaError("recognition_failed", "Сервіс розпізнавання зараз недоступний.") from exc
        if payload.get("status") != "success":
            raise MediaError("recognition_failed", "Сервіс розпізнавання не прийняв запит.")
        match = payload.get("result")
        if not isinstance(match, dict):
            return Result(text="Трек не розпізнав. Можеш надіслати інший уривок.")
        track = f"{match.get('artist', '')} · {match.get('title', '')}"
        album = match.get("album")
        return Result(text=f"Знайшов трек\n{track}" + (f"\nАльбом · {album}" if album else ""))
