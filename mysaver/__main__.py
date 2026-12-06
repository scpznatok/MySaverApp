import asyncio
import logging
import os
import shutil
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

import aiohttp
from aiogram import Bot, Dispatcher
from aiogram.client.session.aiohttp import AiohttpSession
from aiogram.client.telegram import TelegramAPIServer
from aiogram.types import ErrorEvent

from .bot import Interface
from .config import Config
from .jobs import Jobs
from .links import PublicResolver
from .music import Music
from .providers import Fetcher, Providers
from .store import Store

LOGGER = logging.getLogger("mysaver")


async def report_error(event: ErrorEvent) -> bool:
    LOGGER.error("telegram_update error=%s", type(event.exception).__name__)
    return True


@contextmanager
def instance(path: Path) -> Iterator[None]:
    with path.open("ab+") as lock:
        lock.seek(0)
        try:
            if os.name == "nt":
                import msvcrt

                msvcrt.locking(lock.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl

                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as exc:
            raise RuntimeError("MySaver is already using this data directory") from exc
        yield


async def main() -> None:
    config = Config.from_env()
    for program in ("ffmpeg", "ffprobe"):
        if shutil.which(program) is None:
            raise RuntimeError(f"{program} is required")
    await asyncio.to_thread(config.data.mkdir, parents=True, exist_ok=True)
    with instance(config.data / "instance.lock"):
        await serve(config)


async def serve(config: Config) -> None:
    store = await Store.open(config.data / "mysaver.sqlite3")
    session = (
        AiohttpSession(
            api=TelegramAPIServer.from_base(config.local_api, is_local=True),
            timeout=90,
        )
        if config.local_api
        else AiohttpSession(timeout=90)
    )
    bot = Bot(config.token, session=session)
    try:
        timeout = aiohttp.ClientTimeout(total=90, sock_connect=9, sock_read=25)
        async with (
            aiohttp.ClientSession(
                timeout=timeout,
                connector=aiohttp.TCPConnector(
                    resolver=PublicResolver(),
                    limit=12,
                    ttl_dns_cache=0,
                ),
            ) as public,
            aiohttp.ClientSession(timeout=timeout) as internal,
        ):
            providers = Providers(config, store, Fetcher(public, internal, config.cobalt))
            music = Music(public, config.music_contact, config.audd)
            jobs = Jobs(config, store, bot, providers, music)
            dispatcher = Dispatcher()
            dispatcher.errors.register(report_error)
            dispatcher.include_router(Interface(config, store, providers, jobs, music).router())
            await jobs.start()
            try:
                await dispatcher.start_polling(
                    bot,
                    close_bot_session=False,
                    allowed_updates=dispatcher.resolve_used_update_types(),
                    tasks_concurrency_limit=24,
                )
            finally:
                await jobs.close()
    finally:
        await bot.session.close()
        await store.close()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s %(message)s")
    logging.getLogger("aiogram.event").setLevel(logging.WARNING)
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
