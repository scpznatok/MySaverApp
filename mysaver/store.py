import asyncio
import json
import time
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import asdict
from pathlib import Path
from typing import Any

import aiosqlite

from .model import Job, MediaError, Request, Subscriber, TelegramFile

SCHEMA = """
PRAGMA journal_mode=WAL;
PRAGMA foreign_keys=ON;
PRAGMA busy_timeout=5000;
CREATE TABLE IF NOT EXISTS users (
    id INTEGER PRIMARY KEY, last_seen INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS jobs (
    id INTEGER PRIMARY KEY, key TEXT NOT NULL, platform TEXT NOT NULL,
    payload TEXT NOT NULL, state TEXT NOT NULL DEFAULT 'queued',
    created INTEGER NOT NULL, finished INTEGER
);
CREATE UNIQUE INDEX IF NOT EXISTS jobs_active ON jobs(key) WHERE state IN ('queued','running');
CREATE INDEX IF NOT EXISTS jobs_queue ON jobs(state, id);
CREATE TABLE IF NOT EXISTS subscribers (
    job INTEGER NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
    chat INTEGER NOT NULL, user INTEGER NOT NULL, message INTEGER NOT NULL,
    state TEXT NOT NULL DEFAULT 'pending',
    PRIMARY KEY (chat, message)
);
CREATE INDEX IF NOT EXISTS subscribers_job ON subscribers(job, state);
CREATE INDEX IF NOT EXISTS subscribers_user ON subscribers(user, state);
CREATE TABLE IF NOT EXISTS files (
    key TEXT PRIMARY KEY, files TEXT NOT NULL, expires INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS preferences (
    user INTEGER NOT NULL, platform TEXT NOT NULL, quality INTEGER NOT NULL,
    PRIMARY KEY(user, platform)
);
CREATE TABLE IF NOT EXISTS blocked (platform TEXT PRIMARY KEY);
CREATE TABLE IF NOT EXISTS auto_groups (chat INTEGER PRIMARY KEY);
CREATE TABLE IF NOT EXISTS errors (
    id INTEGER PRIMARY KEY, platform TEXT NOT NULL, code TEXT NOT NULL, happened INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS outcomes (
    platform TEXT PRIMARY KEY, ok INTEGER NOT NULL, failed INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS counters (
    name TEXT PRIMARY KEY, value INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS recognition_usage (
    day INTEGER NOT NULL, user INTEGER NOT NULL, used INTEGER NOT NULL,
    PRIMARY KEY(day,user)
);
CREATE TABLE IF NOT EXISTS health (
    provider TEXT NOT NULL, platform TEXT NOT NULL, code TEXT NOT NULL,
    checked INTEGER NOT NULL, last_ok INTEGER, PRIMARY KEY(provider, platform)
);
"""


class Store:
    def __init__(self, db: aiosqlite.Connection):
        self.db = db
        self.lock = asyncio.Lock()

    @classmethod
    async def open(cls, path: Path) -> "Store":
        db = await aiosqlite.connect(path, isolation_level=None)
        db.row_factory = aiosqlite.Row
        try:
            async with db.executescript(SCHEMA):
                pass
            return cls(db)
        except BaseException:
            await db.close()
            raise

    async def close(self) -> None:
        await self.db.close()

    @asynccontextmanager
    async def atomic(self) -> AsyncIterator[None]:
        async with self.lock:
            await self.write("BEGIN IMMEDIATE")
            try:
                yield
                await self.db.commit()
            except BaseException:
                await self.db.rollback()
                raise

    async def write(self, sql: str, values: tuple[Any, ...] = ()) -> int:
        async with self.db.execute(sql, values) as cursor:
            return cursor.rowcount

    async def one(self, sql: str, values: tuple[Any, ...] = ()) -> aiosqlite.Row | None:
        async with self.db.execute(sql, values) as cursor:
            return await cursor.fetchone()

    async def rows(self, sql: str, values: tuple[Any, ...] = ()) -> list[aiosqlite.Row]:
        async with self.db.execute(sql, values) as cursor:
            return list(await cursor.fetchall())

    async def recover(self) -> list[Subscriber]:
        async with self.atomic():
            uncertain = await self.rows("SELECT * FROM subscribers WHERE state='sending'")
            await self.write("UPDATE subscribers SET state='uncertain' WHERE state='sending'")
            await self.write(
                """UPDATE jobs SET state='queued' WHERE state='running' AND EXISTS
                   (SELECT 1 FROM subscribers WHERE job=jobs.id AND state='pending')"""
            )
            await self.write(
                "UPDATE jobs SET state='stopped', finished=? WHERE state='running'", (int(time.time()),)
            )
        return [Subscriber(row["chat"], row["user"], row["message"]) for row in uncertain]

    async def enqueue(self, request: Request, subscriber: Subscriber) -> Job:
        now = int(time.time())
        key = request.key()
        async with self.atomic():
            await self.write(
                "INSERT INTO users VALUES (?,?) ON CONFLICT(id) DO UPDATE SET last_seen=excluded.last_seen",
                (subscriber.user, now),
            )
            counts = await self.one(
                """SELECT COUNT(*) AS total, COUNT(CASE WHEN user=? THEN 1 END) AS personal
                   FROM subscribers WHERE state IN ('pending','sending')""",
                (subscriber.user,),
            )
            if counts and (counts["total"] >= 100 or counts["personal"] >= 10):
                raise MediaError("queue_full", "Черга заповнена. Спробуй після завершення поточних завдань.")
            await self.write(
                "INSERT OR IGNORE INTO jobs(key,platform,payload,created) VALUES (?,?,?,?)",
                (key, request.platform, request.encode(), now),
            )
            row = await self.one("SELECT id FROM jobs WHERE key=? AND state IN ('queued','running')", (key,))
            if row is None:
                raise RuntimeError("No active job")
            await self.write(
                "INSERT INTO subscribers(job,chat,user,message) VALUES (?,?,?,?)",
                (row["id"], subscriber.chat, subscriber.user, subscriber.status_message),
            )
            return Job(row["id"], key, request)

    async def claim(self, exclude: tuple[str, ...]) -> Job | None:
        async with self.atomic():
            sql = """SELECT j.* FROM jobs j WHERE j.state='queued'
                AND EXISTS (SELECT 1 FROM subscribers WHERE job=j.id AND state='pending')"""
            if exclude:
                sql += f" AND j.platform NOT IN ({','.join('?' for _ in exclude)})"
            row = await self.one(sql + " ORDER BY j.id LIMIT 1", exclude)
            if row is None:
                return None
            await self.write("UPDATE jobs SET state='running' WHERE id=?", (row["id"],))
            return Job(row["id"], row["key"], Request(**json.loads(row["payload"])))

    async def cancel(self, sub: Subscriber) -> tuple[int, bool] | None:
        async with self.atomic():
            values = (sub.chat, sub.status_message, sub.user)
            row = await self.one(
                "SELECT job FROM subscribers WHERE chat=? AND message=? AND user=? AND state='pending'",
                values,
            )
            if not row:
                return None
            job_id = int(row["job"])
            await self.write(
                "UPDATE subscribers SET state='cancelled' WHERE chat=? AND message=? AND user=?", values
            )
            live = await self.one(
                "SELECT 1 FROM subscribers WHERE job=? AND state IN ('pending','sending')", (job_id,)
            )
            if not live:
                await self.write(
                    """UPDATE jobs SET state='cancelled', finished=?
                       WHERE id=? AND state IN ('queued','running')""",
                    (int(time.time()), job_id),
                )
            return job_id, live is None

    async def next_delivery(self, job_id: int, state: str = "done") -> Subscriber | None:
        async with self.atomic():
            row = await self.one(
                "SELECT * FROM subscribers WHERE job=? AND state='pending' ORDER BY rowid LIMIT 1",
                (job_id,),
            )
            if row is None:
                await self.write(
                    "UPDATE jobs SET state=?, finished=? WHERE id=? AND state='running'",
                    (state, int(time.time()), job_id),
                )
                return None
            await self.write(
                "UPDATE subscribers SET state='sending' WHERE chat=? AND message=?",
                (row["chat"], row["message"]),
            )
            return Subscriber(row["chat"], row["user"], row["message"])

    async def delivered(self, sub: Subscriber, success: bool) -> None:
        async with self.lock:
            await self.write(
                "UPDATE subscribers SET state=? WHERE chat=? AND message=?",
                ("done" if success else "failed", sub.chat, sub.status_message),
            )

    async def uncertain(self, job_id: int) -> list[Subscriber]:
        async with self.atomic():
            rows = await self.rows("SELECT * FROM subscribers WHERE job=? AND state='sending'", (job_id,))
            await self.write(
                "UPDATE subscribers SET state='uncertain' WHERE job=? AND state='sending'", (job_id,)
            )
        return [Subscriber(row["chat"], row["user"], row["message"]) for row in rows]

    async def get_cache(self, key: str) -> tuple[TelegramFile, ...]:
        async with self.lock:
            row = await self.one("SELECT files FROM files WHERE key=? AND expires>?", (key, int(time.time())))
        return tuple(TelegramFile(**item) for item in json.loads(row["files"])) if row else ()

    async def set_cache(self, key: str, files: tuple[TelegramFile, ...], ttl: int) -> None:
        async with self.lock:
            if files:
                data = json.dumps([asdict(item) for item in files])
                await self.write(
                    "INSERT OR REPLACE INTO files VALUES (?,?,?)", (key, data, int(time.time()) + ttl)
                )
            else:
                await self.write("DELETE FROM files WHERE key=?", (key,))

    async def count(self, name: str, increment: bool = False) -> int:
        async with self.lock:
            if increment:
                await self.write(
                    "INSERT INTO counters VALUES (?,1) ON CONFLICT(name) DO UPDATE SET value=value+1",
                    (name,),
                )
            row = await self.one("SELECT value FROM counters WHERE name=?", (name,))
        return int(row["value"]) if row else 0

    async def reserve_recognition(self, user: int) -> bool:
        day = int(time.time()) // 86400
        async with self.atomic():
            row = await self.one(
                """SELECT COALESCE(SUM(used),0) total,
                   COALESCE(SUM(CASE WHEN user=? THEN used END),0) personal
                   FROM recognition_usage WHERE day=?""",
                (user, day),
            )
            if row is None or row["total"] >= 10 or row["personal"] >= 3:
                return False
            await self.write(
                "INSERT INTO recognition_usage VALUES (?,?,1) "
                "ON CONFLICT(day,user) DO UPDATE SET used=used+1",
                (day, user),
            )
            return True

    async def seen(self, user: int) -> None:
        async with self.lock:
            await self.write(
                "INSERT INTO users VALUES (?,?) ON CONFLICT(id) DO UPDATE SET last_seen=excluded.last_seen",
                (user, int(time.time())),
            )

    async def quality(self, user: int, platform: str, quality: int | None = None) -> int:
        async with self.lock:
            if quality:
                await self.write(
                    "INSERT OR REPLACE INTO preferences VALUES (?,?,?)", (user, platform, quality)
                )
                return quality
            row = await self.one(
                "SELECT quality FROM preferences WHERE user=? AND platform=?", (user, platform)
            )
            return int(row["quality"]) if row else (2160 if platform == "tiktok" else 720)

    async def disabled(self, platform: str) -> bool:
        async with self.lock:
            return bool(await self.one("SELECT 1 FROM blocked WHERE platform=?", (platform,)))

    async def set_disabled(self, platform: str, disabled: bool) -> None:
        async with self.lock:
            if disabled:
                await self.write("INSERT OR IGNORE INTO blocked VALUES (?)", (platform,))
            else:
                await self.write("DELETE FROM blocked WHERE platform=?", (platform,))

    async def auto_enabled(self, chat: int) -> bool:
        async with self.lock:
            return bool(await self.one("SELECT 1 FROM auto_groups WHERE chat=?", (chat,)))

    async def toggle_auto(self, chat: int) -> bool:
        async with self.atomic():
            if await self.write("DELETE FROM auto_groups WHERE chat=?", (chat,)):
                return False
            await self.write("INSERT INTO auto_groups VALUES (?)", (chat,))
            return True

    async def attempt(self, provider: str, platform: str, code: str) -> None:
        now = int(time.time())
        async with self.lock:
            await self.write(
                """INSERT INTO health VALUES (?,?,?,?,?)
                   ON CONFLICT(provider,platform) DO UPDATE SET code=excluded.code, checked=excluded.checked,
                   last_ok=COALESCE(excluded.last_ok,health.last_ok)""",
                (provider, platform, code, now, now if code == "ok" else None),
            )

    async def outcome(self, platform: str, code: str) -> None:
        now = int(time.time())
        async with self.atomic():
            await self.write(
                """INSERT INTO outcomes VALUES (?,?,?) ON CONFLICT(platform) DO UPDATE SET
                   ok=ok+excluded.ok, failed=failed+excluded.failed""",
                (platform, int(code == "ok"), int(code != "ok")),
            )
            if code != "ok":
                await self.write(
                    "INSERT INTO errors(platform,code,happened) VALUES (?,?,?)", (platform, code, now)
                )

    async def prune(self) -> None:
        now = int(time.time())
        async with self.atomic():
            await self.write("DELETE FROM jobs WHERE finished < ?", (now - 30 * 86400,))
            await self.write("DELETE FROM errors WHERE happened < ?", (now - 30 * 86400,))
            await self.write("DELETE FROM files WHERE expires <= ?", (now,))
            await self.write("DELETE FROM recognition_usage WHERE day < ?", (now // 86400 - 2,))

    async def stats(self) -> tuple[int, int, int, list[aiosqlite.Row]]:
        async with self.lock:
            users = await self.one(
                "SELECT COUNT(*) n, COUNT(CASE WHEN last_seen>=? THEN 1 END) active FROM users",
                (int(time.time()) - 7 * 86400,),
            )
            queue = await self.one("SELECT COUNT(*) n FROM jobs WHERE state IN ('queued','running')")
            breakdown = await self.rows("SELECT * FROM outcomes ORDER BY (ok+failed) DESC")
        if users is None or queue is None:
            raise RuntimeError("Missing counts")
        return users["n"], users["active"], queue["n"], breakdown

    async def recent(self, health: bool) -> list[aiosqlite.Row]:
        async with self.lock:
            if health:
                return await self.rows("SELECT * FROM health ORDER BY checked DESC LIMIT 15")
            return await self.rows("SELECT * FROM errors ORDER BY id DESC LIMIT 12")

    async def activity(self, days: int) -> tuple[list[aiosqlite.Row], list[aiosqlite.Row]]:
        cutoff = int(time.time()) - days * 86400
        async with self.lock:
            deliveries = await self.rows(
                """SELECT s.state, COUNT(*) n FROM jobs j
                   JOIN subscribers s ON j.id=s.job
                   WHERE j.finished>=? GROUP BY s.state""",
                (cutoff,),
            )
            sources = await self.rows(
                """SELECT platform, COUNT(*) n FROM jobs
                   WHERE created>=? GROUP BY platform ORDER BY n DESC, platform LIMIT 8""",
                (cutoff,),
            )
        return deliveries, sources

    async def runtime_stats(self) -> tuple[list[aiosqlite.Row], int, int, int]:
        now = int(time.time())
        async with self.lock:
            queue = await self.rows(
                """SELECT state, COUNT(*) n, MIN(created) oldest
                   FROM jobs WHERE state IN ('queued','running') GROUP BY state"""
            )
            cache = await self.one("SELECT COUNT(*) n FROM files WHERE expires>?", (now,))
            groups = await self.one("SELECT COUNT(*) n FROM auto_groups")
            recognition = await self.one(
                "SELECT COALESCE(SUM(used),0) n FROM recognition_usage WHERE day=?", (now // 86400,)
            )
        return (
            queue,
            int(cache["n"]) if cache else 0,
            int(groups["n"]) if groups else 0,
            int(recognition["n"]) if recognition else 0,
        )
