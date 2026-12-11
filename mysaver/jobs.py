import asyncio
import logging
import shutil
import time
from pathlib import Path

from aiogram import Bot
from aiogram.exceptions import TelegramAPIError, TelegramBadRequest, TelegramRetryAfter
from aiogram.types import FSInputFile, InlineKeyboardButton, InlineKeyboardMarkup, ReplyParameters

from . import collections
from .config import Config
from .media import convert, workspace
from .model import Artifact, Job, Kind, MediaError, Request, Result, Subscriber, TelegramFile
from .providers import Providers
from .store import Store

LOGGER = logging.getLogger(__name__)
CANCEL = InlineKeyboardMarkup(
    inline_keyboard=[
        [InlineKeyboardButton(text="Скасувати", callback_data="cancel")],
    ]
)
STALE = ("wrong file identifier", "wrong remote file", "file_id not found")


class StaleFile(Exception):
    pass


class Jobs:
    def __init__(
        self,
        config: Config,
        store: Store,
        bot: Bot,
        providers: Providers,
    ):
        self.config = config
        self.store = store
        self.bot = bot
        self.providers = providers
        self.wake = asyncio.Event()
        self.scheduler = asyncio.Lock()
        self.active: dict[int, tuple[str, asyncio.Task[None]]] = {}
        self.tasks: list[asyncio.Task[None]] = []
        self.temp = config.data / "work"

    async def start(self) -> None:
        await asyncio.to_thread(self.temp.mkdir, parents=True, exist_ok=True)
        await asyncio.to_thread(self.remove_leftovers)
        for sub in await self.store.recover():
            await self.status(sub, "Надсилання перервалося. Перевір чат перед повторною спробою.")
        self.wake.set()
        self.tasks = [asyncio.create_task(self.worker()) for _ in range(self.config.workers)]
        self.tasks.append(asyncio.create_task(self.prune()))

    def remove_leftovers(self) -> None:
        for path in self.temp.glob("job-*"):
            if path.is_dir() and not path.is_symlink():
                shutil.rmtree(path)

    async def prune(self) -> None:
        while True:
            await self.store.prune()
            await asyncio.sleep(3600)

    async def close(self) -> None:
        for task in self.tasks:
            task.cancel()
        await asyncio.gather(*self.tasks, return_exceptions=True)

    async def enqueue(self, request: Request, sub: Subscriber) -> None:
        await self.store.enqueue(request, sub)
        self.wake.set()

    async def cancel(self, sub: Subscriber) -> bool:
        async with self.scheduler:
            result = await self.store.cancel(sub)
            if result is None:
                return False
            job_id, orphan = result
            if orphan and job_id in self.active:
                self.active[job_id][1].cancel()
            self.wake.set()
        await self.status(sub, "Скасовано.")
        return True

    async def worker(self) -> None:
        while True:
            task = None
            async with self.scheduler:
                busy = tuple({platform for platform, _ in self.active.values()})
                job = await self.store.claim(busy)
                if job is None:
                    self.wake.clear()
                else:
                    task = asyncio.create_task(self.process(job))
                    self.active[job.id] = (job.request.platform, task)
            if job is None or task is None:
                await self.wake.wait()
                continue
            try:
                await task
            except asyncio.CancelledError:
                current = asyncio.current_task()
                if current is not None and current.cancelling():
                    raise
            finally:
                async with self.scheduler:
                    self.active.pop(job.id, None)
                    self.wake.set()

    async def process(self, job: Job) -> None:
        request = job.request
        is_cacheable = request.action not in {"story", "playlist", "playlist_mp3", "board"}
        try:
            if request.platform != "local" and await self.store.disabled(request.platform):
                raise MediaError("platform_disabled", "Платформу вимкнено.")
            disk = await asyncio.to_thread(shutil.disk_usage, self.temp)
            if disk.free < self.config.max_upload * 5 * self.config.workers:
                raise MediaError("disk_limit", "На сервері замало місця для обробки. Спробуй пізніше.")
            if (request.action in {"playlist", "playlist_mp3"} and request.platform == "youtube") or (
                request.action == "board" and request.platform == "pinterest"
            ):
                if request.platform not in self.config.platforms or not self.providers.choices(request):
                    raise MediaError("unsupported", "Маршрут колекції не перевірено.")
                async with workspace(self.temp) as directory:
                    while sub := await self.store.next_delivery(job.id):
                        try:
                            await collections.deliver(self, request, sub, directory)
                        except MediaError as exc:
                            await self.store.delivered(sub, False)
                            await self.status(sub, str(exc))
                return
            async with asyncio.timeout(self.config.timeout), workspace(self.temp) as directory:
                files = await self.store.get_cache(job.key) if is_cacheable else ()
                result: Result | None = None
                sent_any = False
                while sub := await self.pending(job, files, result, directory):
                    result = sub[0]
                    sent_any = sent_any or sub[1]
                    if sub[2]:
                        files = sub[2]
                        if is_cacheable:
                            ttl = 3600 if request.action == "avatar" else 86400 if request.scope else 604800
                            await self.store.set_cache(job.key, files, ttl)
                    elif files and sub[3]:
                        files = ()
                await self.store.outcome(request.platform, "ok" if sent_any else "delivery")
        except asyncio.CancelledError:
            raise
        except (MediaError, TimeoutError) as exc:
            if isinstance(exc, MediaError):
                await self.fail(job, exc.code, str(exc))
            else:
                await self.fail(
                    job, "timeout", "Завдання тривало надто довго. Спробуй менший файл або нижчу якість."
                )
        except Exception as exc:
            LOGGER.error("job=%s platform=%s error=%s", job.id, request.platform, type(exc).__name__)
            await self.fail(job, "internal", "Не вдалося завершити завдання.")

    async def pending(
        self,
        job: Job,
        files: tuple[TelegramFile, ...],
        result: Result | None,
        directory: Path,
    ) -> tuple[Result | None, bool, tuple[TelegramFile, ...], bool] | None:
        if result is None and not files:
            result = await self.prepare(job.request, directory)
        sub = await self.store.next_delivery(job.id)
        if sub is None:
            return None
        invalid_cache = False
        try:
            if files:
                try:
                    for index, item in enumerate(files):
                        try:
                            await self.send(sub, item.file_id, item.kind, item.name)
                        except StaleFile:
                            invalid_cache = True
                            await self.store.set_cache(job.key, (), 0)
                            if index:
                                raise MediaError(
                                    "partial_delivery", "Надіслано частину файлів. Спробуй ще раз."
                                ) from None
                            raise
                except StaleFile:
                    if result is None:
                        result = await self.prepare(job.request, directory)
                else:
                    await self.store.count("file_id", increment=True)
                    await self.complete(sub, result.text if result else "")
                    return result, True, (), False
            if result is None:
                raise RuntimeError("Missing media result")
            new_files = tuple([await self.send_artifact(sub, item) for item in result.files])
            await self.complete(sub, result.text)
            return result, True, new_files, invalid_cache
        except (MediaError, TelegramAPIError) as exc:
            await self.store.delivered(sub, False)
            await self.status(sub, str(exc) if isinstance(exc, MediaError) else "Не вдалося надіслати файл.")
            return result, False, (), invalid_cache
        except asyncio.CancelledError:
            raise
        except Exception:
            await self.store.delivered(sub, False)
            raise

    async def prepare(self, request: Request, directory: Path) -> Result:
        if request.platform != "local":
            return await self.providers.fetch(request, directory)
        file = await self.bot.get_file(request.source)
        if not file.file_path or file.file_size is None or file.file_size > self.config.max_input:
            raise MediaError("input_size", "Файл перевищує дозволений розмір або недоступний.")
        source = directory / "original"
        await self.bot.download_file(file.file_path, source, timeout=45)
        if not source.is_file() or source.stat().st_size > self.config.max_input:
            raise MediaError("input_size", "Файл перевищує дозволений розмір або недоступний.")
        result = await convert(source, request.action, self.config.max_upload, request.start, request.end)
        return result

    async def complete(self, sub: Subscriber, caption: str) -> None:
        await self.store.delivered(sub, True)
        if caption:
            await self.status(sub, caption)
        else:
            try:
                await self.bot.delete_message(sub.chat, sub.status_message)
            except TelegramAPIError:
                await self.status(sub, "Готово.")

    async def fail(self, job: Job, code: str, reason: str) -> None:
        await self.store.outcome(job.request.platform, code)
        for sub in await self.store.uncertain(job.id):
            await self.status(sub, "Надсилання перервалося. Перевір чат перед повторною спробою.")
        while sub := await self.store.next_delivery(job.id, "failed"):
            await self.store.delivered(sub, False)
            await self.status(sub, reason)

    async def status(self, sub: Subscriber, text: str) -> None:
        try:
            await self.bot.edit_message_text(text[:4000], chat_id=sub.chat, message_id=sub.status_message)
        except TelegramAPIError as exc:
            LOGGER.info("status_update_failed error=%s", type(exc).__name__)

    async def send_artifact(self, sub: Subscriber, item: Artifact) -> TelegramFile:
        return await self.send(sub, FSInputFile(item.path), item.kind, item.path.name)

    async def send(self, sub: Subscriber, file: FSInputFile | str, kind: Kind, name: str) -> TelegramFile:
        for attempt in range(2):
            params = ReplyParameters(message_id=sub.status_message, allow_sending_without_reply=True)
            try:
                if kind == "video":
                    message = await self.bot.send_video(
                        sub.chat, file, supports_streaming=True, reply_parameters=params
                    )
                    entry = message.video
                elif kind == "audio":
                    message = await self.bot.send_audio(sub.chat, file, reply_parameters=params)
                    entry = message.audio
                elif kind == "sticker":
                    message = await self.bot.send_sticker(sub.chat, file, reply_parameters=params)
                    entry = message.sticker
                else:
                    message = await self.bot.send_document(sub.chat, file, reply_parameters=params)
                    entry = message.document
                if entry is None:
                    raise MediaError("telegram_result", "Telegram не підтвердив отримання файла.")
                return TelegramFile(entry.file_id, kind, name)
            except TelegramRetryAfter as exc:
                if attempt or exc.retry_after > 15:
                    raise
                await asyncio.sleep(exc.retry_after)
            except TelegramBadRequest as exc:
                if isinstance(file, str) and any(reason in exc.message.lower() for reason in STALE):
                    raise StaleFile from exc
                raise
        raise RuntimeError("Sending loop did not resolve")


def timestamp(seconds: int | None) -> str:
    return time.strftime("%d.%m %H:%M", time.localtime(seconds)) if seconds is not None else "ще немає"
