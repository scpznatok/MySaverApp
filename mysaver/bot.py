import asyncio
import re
import secrets
import shutil
import time
from dataclasses import dataclass, replace
from typing import Any

from aiogram import Bot, F, Router
from aiogram.exceptions import TelegramAPIError
from aiogram.filters import Command, CommandObject, CommandStart
from aiogram.types import (
    CallbackQuery,
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    InlineQuery,
    InlineQueryResultCachedAudio,
    InlineQueryResultCachedDocument,
    InlineQueryResultCachedVideo,
    InlineQueryResultsButton,
    KeyboardButton,
    Message,
    ReplyKeyboardMarkup,
)
from aiogram.types.inline_query_result_union import InlineQueryResultUnion

from . import collections
from .config import Config
from .exports import NO_FILE_EXPORT
from .jobs import CANCEL, Jobs, timestamp
from .links import links, normalize
from .media import workspace
from .model import Action, MediaError, Request, Subscriber
from .providers import SUPPORTED_QUALITY, Providers
from .store import Store

LABELS: dict[Action, str] = {
    "video": "Відео",
    "compress": "Стиснути відео",
    "tgs": "Анімований стікер TGS",
    "mp3": "MP3",
    "m4a": "M4A",
    "opus": "OPUS",
    "wav": "WAV",
    "gif": "GIF · до 10 с",
    "webp": "WebP",
    "photos": "Фото файлами",
    "slides": "Фото зі звуком у MP4",
    "cover": "Обкладинка",
    "subtitles": "Субтитри",
    "playlist": "Плейлист · відео",
    "playlist_mp3": "Плейлист · MP3",
    "board": "Зберегти дошку",
    "trim": "Обрізати",
    "sticker": "Статичний стікер",
    "video_sticker": "Відеостікер · до 3 с",
    "original": "Оригінальне аудіо",
    "trim_audio": "Обрізати аудіо",
    "detail": "Інформація та доступна якість",
    "profile_posts": "Останні публікації власника",
    "photo_item": "Фото за номером",
    "avatar": "Аватарка",
    "story": "Історії",
    "photos_audio": "Фото й звук",
    "post": "Усі файли допису",
}
SETTINGS = "Налаштування"
SITES = "Підтримувані сайти"
CONVERTER = "Конвертер"
ADMIN_SECTIONS = (
    ("home", "Огляд"),
    ("24h", "За 24 години"),
    ("7d", "За 7 днів"),
    ("all", "За весь час"),
    ("providers", "Провайдери"),
    ("errors", "Помилки"),
    ("platforms", "Платформи"),
)


def keyboard(rows: list[list[InlineKeyboardButton]]) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(inline_keyboard=rows)


def button(text: str, callback: str, primary: bool = False) -> InlineKeyboardButton:
    return InlineKeyboardButton(text=text, callback_data=callback, style="primary" if primary else None)


def chunks(items: list[InlineKeyboardButton], size: int = 2) -> list[list[InlineKeyboardButton]]:
    return [items[index : index + size] for index in range(0, len(items), size)]


@dataclass(frozen=True, slots=True)
class Menu:
    user: int
    chat: int
    expires: float
    sources: tuple[str, ...]
    platform: str
    actions: tuple[Action, ...]
    quality: int = 720
    file_id: str = ""
    unique_file: str = ""
    quality_options: tuple[int, ...] = ()


@dataclass(frozen=True, slots=True)
class Prompt:
    menu: Menu
    action: Action
    collection: bool = False


def seconds(raw: str) -> float:
    parts = raw.replace(",", ".").split(":")
    if not 1 <= len(parts) <= 3 or not all(item for item in parts):
        raise ValueError
    if not all(re.fullmatch(r"[0-9]{1,5}", item) for item in parts[:-1]):
        raise ValueError
    if not re.fullmatch(r"[0-9]{1,5}(?:\.[0-9]{1,3})?", parts[-1]):
        raise ValueError
    value = 0.0
    for item in parts:
        value = value * 60 + float(item)
    if not 0 <= value <= 86400:
        raise ValueError
    return value


def file_from(message: Message) -> tuple[Any, str] | None:
    if message.video:
        return message.video, "video"
    if message.animation:
        return message.animation, "video"
    if message.audio:
        return message.audio, "audio"
    if message.voice:
        return message.voice, "audio"
    if message.video_note:
        return message.video_note, "video"
    if message.photo:
        return message.photo[-1], "image"
    if message.sticker and message.sticker.is_animated:
        return message.sticker, "tgs"
    if message.document:
        if (message.document.file_name or "").lower().endswith(".tgs"):
            return message.document, "tgs"
        mime = message.document.mime_type or ""
        return message.document, mime.split("/", 1)[0] if "/" in mime else "document"
    return None


class Interface:
    def __init__(self, config: Config, store: Store, providers: Providers, jobs: Jobs):
        self.config = config
        self.store = store
        self.providers = providers
        self.jobs = jobs
        self.menus: dict[str, Menu] = {}
        self.prompts: dict[tuple[int, int], Prompt] = {}
        self.inline_links: dict[str, tuple[int, str, float]] = {}

    def allowed(self, user: int, chat: int, chat_type: str) -> bool:
        return user in self.config.users and (chat_type == "private" or chat in self.config.groups)

    def bounded_menu(self, menu: Menu) -> str:
        self.menus = {key: item for key, item in self.menus.items() if item.expires >= time.monotonic()}
        if len(self.menus) >= 512:
            self.menus.pop(next(iter(self.menus)))
        key = secrets.token_urlsafe(8)
        self.menus[key] = menu
        return key

    def menu_markup(self, key: str, menu: Menu) -> InlineKeyboardMarkup:
        actions = []
        for index, action in enumerate(menu.actions):
            label = LABELS[action]
            if action == "video" and menu.platform != "local":
                label = f"Відео · до {menu.quality}p"
            actions.append(button(label, f"do:{key}:{index}", index == 0))
        rows = chunks(actions)
        if menu.platform == "youtube" and "video" in menu.actions:
            rows.append([button("Інша якість", f"quality:{key}")])
        for index, title in enumerate(menu.actions):
            if title in {"playlist", "playlist_mp3", "board"}:
                rows.append([button(f"Діапазон · {LABELS[title]}", f"range:{key}:{index}")])
        return keyboard(rows)

    async def start(self, message: Message, command: CommandObject) -> None:
        sender = message.from_user
        if sender is None or not self.allowed(sender.id, message.chat.id, message.chat.type):
            if message.chat.type == "private":
                await message.answer("MySaver зараз працює в приватному режимі.")
            return
        await self.store.seen(sender.id)
        params = command.args or ""
        if params.startswith("link_"):
            item = self.inline_links.pop(params[5:], None)
            if item and item[0] == sender.id and item[2] >= time.monotonic():
                await self.offer_links(message, [item[1]])
                return
            await message.answer("Це запрошення вже недійсне. Надішли посилання сюди.")
            return
        rows = [[KeyboardButton(text=CONVERTER, style="primary"), KeyboardButton(text=SETTINGS)]]
        default = [KeyboardButton(text=SITES)]
        await message.answer(
            "MySaver\nНадішли посилання або файл.",
            reply_markup=ReplyKeyboardMarkup(keyboard=[*rows, default], resize_keyboard=True),
        )

    async def offer_links(self, message: Message, sources: list[str]) -> None:
        sender = message.from_user
        if sender is None:
            return
        if len(sources) > 10:
            await message.answer("Надішли до 10 посилань одним повідомленням.")
            return
        batch: list[tuple[str, str, list[Action], int]] = []
        errors = []
        for raw in sources:
            try:
                platform, url = normalize(raw)
                quality = await self.store.quality(sender.id, platform)
                actions: list[Action] = await self.providers.actions(platform, url, quality)
                if platform == "instagram" and (
                    sender.id not in self.config.admins or message.chat.type != "private"
                ):
                    actions = [a for a in actions if a not in {"story", "avatar", "profile_posts"}]
                if not actions:
                    errors.append(platform)
                    continue
                if url not in {item[1] for item in batch}:
                    batch.append((platform, url, actions, quality))
            except MediaError:
                errors.append("посилання")
        if not batch:
            if message.chat.type == "private":
                if len(errors) == 1 and errors[0] in NO_FILE_EXPORT:
                    await message.answer(
                        f"{errors[0]}: для цього посилання немає дозволеного експорту аудіофайлу. "
                        "Інший запис замість твого не підставляю."
                    )
                else:
                    await message.answer("Для цих посилань завантаження зараз недоступне.")
            return
        if message.chat.type != "private":
            if not await self.store.auto_enabled(message.chat.id):
                return
            for platform, url, actions, quality in batch:
                await self.submit(message, sender.id, Request(platform, url, actions[0], quality))
            return
        if len(batch) > 1:
            accepted = tuple(item[1] for item in batch)
            menu = Menu(sender.id, message.chat.id, time.monotonic() + 900, accepted, "batch", ("video",))
            key = self.bounded_menu(menu)
            text = f"Доступних посилань · {len(batch)}."
            if errors:
                text += f" Недоступних · {len(errors)}."
            await message.answer(text, reply_markup=keyboard([[button("Завантажити", f"do:{key}:0", True)]]))
            return
        platform, url, actions, quality = batch[0]
        if await self.store.user_auto(sender.id, platform):
            await self.submit(message, sender.id, Request(platform, url, actions[0], quality))
            return
        menu = Menu(
            sender.id, message.chat.id, time.monotonic() + 900, (url,), platform, tuple(actions), quality
        )
        key = self.bounded_menu(menu)
        await message.answer("Що зберегти?", reply_markup=self.menu_markup(key, menu))

    async def submit(
        self,
        message: Message,
        user: int,
        request: Request,
        existing: bool = False,
    ) -> None:
        if request.platform == "instagram" and request.action in {"avatar", "story", "profile_posts"}:
            if user not in self.config.admins or message.chat.type != "private" or message.chat.id != user:
                return
            request = replace(request, scope=f"instagram-owner:{user}")
        progress = message
        if existing:
            await message.edit_text("У черзі…", reply_markup=CANCEL)
        else:
            progress = await message.reply("У черзі…", reply_markup=CANCEL)
        sub = Subscriber(message.chat.id, user, progress.message_id)
        try:
            await self.jobs.enqueue(request, sub)
        except MediaError as exc:
            await self.jobs.status(sub, str(exc))

    async def callback(self, query: CallbackQuery) -> None:
        if not isinstance(query.message, Message) or not query.data:
            await query.answer()
            return
        message = query.message
        uid = query.from_user.id
        if not self.allowed(uid, message.chat.id, message.chat.type):
            await query.answer("Дія недоступна.", show_alert=True)
            return
        if query.data == "cancel":
            cancelled = await self.jobs.cancel(Subscriber(message.chat.id, uid, message.message_id))
            await query.answer(
                "Скасовано" if cancelled else "Завдання вже завершилось або належить іншому учаснику."
            )
            return
        args = query.data.split(":")
        if args[0] == "collection" and len(args) == 2:
            sub = Subscriber(message.chat.id, uid, message.message_id)
            try:
                async with self.jobs.scheduler:
                    changed = await collections.mark(self.store, sub, args[1])
                    if changed:
                        self.jobs.wake.set()
            except MediaError as exc:
                await query.answer(str(exc))
                return
            await query.answer("Готово" if changed else "Дія вже недоступна.")
            if changed:
                await collections.render(self.jobs, sub, active=args[1] not in {"pause", "cancel"})
            return
        if args[0] == "setting":
            await self.settings_callback(query, message, args)
            return
        if args[0] == "adm":
            await self.admin_callback(query, message, args)
            return
        menu = self.menus.get(args[1]) if len(args) >= 2 else None
        if (
            menu is None
            or menu.user != uid
            or menu.chat != message.chat.id
            or menu.expires < time.monotonic()
        ):
            await query.answer("Це меню вже недоступне.", show_alert=True)
            return
        if args[0] == "quality":
            await query.answer()
            if menu.platform != "youtube" or "video" not in menu.actions:
                return
            options: tuple[int, ...] = ()
            if "detail" in menu.actions:
                try:
                    async with asyncio.timeout(18), workspace(self.jobs.temp) as temp:
                        detail = await self.providers.fetch(
                            Request(menu.platform, menu.sources[0], "detail"), temp
                        )
                        options = detail.quality_heights
                except (MediaError, TimeoutError):
                    pass
            label = (
                "Якість, яку пропонує це відео:"
                if options
                else "Не вдалося підтвердити формати. Обери лише верхню межу якості:"
            )
            options = options or SUPPORTED_QUALITY
            self.menus[args[1]] = replace(menu, quality_options=options)
            rows = chunks([button(f"{value}p", f"pick:{args[1]}:{value}") for value in options])
            await message.edit_text(label, reply_markup=keyboard(rows))
            return
        if args[0] not in {"do", "pick", "range"} or len(args) != 3 or not args[2].isdigit():
            await query.answer()
            return
        index = int(args[2])
        if (args[0] in {"do", "range"} and index >= len(menu.actions)) or (
            args[0] == "pick" and index not in menu.quality_options
        ):
            await query.answer()
            return
        del self.menus[args[1]]
        await query.answer()
        action = menu.actions[index] if args[0] in {"do", "range"} else "video"
        quality = index if args[0] == "pick" else menu.quality
        if args[0] == "range" and action in {"playlist", "playlist_mp3", "board"}:
            self.prompts[(message.chat.id, uid)] = Prompt(menu, action, collection=True)
            cap = collections.MAX_ENTRIES
            await message.edit_text(f"Введи першу й останню позиції, до {cap} за раз. Наприклад 1 10.")
            return
        if action in {"trim", "trim_audio", "subtitles", "photo_item"}:
            self.prompts[(message.chat.id, uid)] = Prompt(menu, action)
            hint = (
                "Введи початок і кінець, наприклад 0:12 0:27."
                if action in {"trim", "trim_audio"}
                else "Введи номер фотографії в каруселі, починаючи з 1."
                if action == "photo_item"
                else ("Введи код мови субтитрів, наприклад uk або en.")
            )
            await message.edit_text(hint)
            return
        if menu.platform == "batch":
            await message.edit_text(f"Посилань у пакеті · {len(menu.sources)}")
            for source in menu.sources:
                platform, _ = normalize(source)
                quality = await self.store.quality(uid, platform)
                actions = await self.providers.actions(platform, source, quality)
                if actions:
                    await self.submit(message, uid, Request(platform, source, actions[0], quality))
            return
        await self.submit(message, uid, self.request(menu, action, quality), existing=True)

    def request(
        self,
        menu: Menu,
        action: Action,
        quality: int,
        language: str = "uk",
        start: float = 0,
        end: float = 0,
    ) -> Request:
        if menu.file_id:
            return Request(
                "local",
                menu.file_id,
                action,
                quality,
                language,
                start,
                end,
                f"user:{menu.user}:chat:{menu.chat}",
                menu.unique_file,
            )
        return Request(menu.platform, menu.sources[0], action, quality, language, start, end)

    async def on_message(self, message: Message) -> None:
        sender = message.from_user
        if sender is None or not self.allowed(sender.id, message.chat.id, message.chat.type):
            return
        raw = message.text or message.caption or ""
        urls = links(raw)
        if message.chat.type != "private":
            if urls:
                await self.offer_links(message, urls)
            return
        uid = sender.id
        await self.store.seen(uid)
        if raw == SETTINGS:
            await self.settings(message)
            return
        if raw == SITES:
            active = await self.providers.enabled_platforms()
            await message.answer(
                "Увімкнені джерела\n" + ", ".join(active)
                if active
                else "Завантаження з сайтів ще недоступне."
            )
            return
        if raw == CONVERTER:
            await message.answer("Надішли фото, аудіо або відео. Покажу формати, які можна з нього отримати.")
            return
        if urls:
            await self.offer_links(message, urls)
            return
        item = file_from(message)
        if item is not None:
            file, kind = item
            if (file.file_size or 0) > self.config.max_input:
                await message.answer("Файл перевищує дозволений розмір.")
                return
            self.prompts.pop((message.chat.id, uid), None)
            if kind == "audio":
                actions: tuple[Action, ...] = ("mp3", "m4a", "opus", "wav", "trim")
            elif kind == "tgs":
                actions = ("tgs",)
            elif kind == "image":
                actions = ("webp", "sticker")
            elif kind == "video":
                actions = (
                    "video",
                    "compress",
                    "mp3",
                    "m4a",
                    "opus",
                    "wav",
                    "gif",
                    "webp",
                    "trim",
                    "sticker",
                    "video_sticker",
                )
            else:
                await message.answer("Надішли медіафайл із розпізнаваним типом або як фото, аудіо чи відео.")
                return
            menu = Menu(
                uid,
                message.chat.id,
                time.monotonic() + 900,
                (),
                "local",
                actions,
                file_id=file.file_id,
                unique_file=file.file_unique_id,
            )
            key = self.bounded_menu(menu)
            text = "Що зробити з файлом?"
            await message.answer(text, reply_markup=self.menu_markup(key, menu))
            return
        prompt = self.prompts.get((message.chat.id, uid))
        if prompt and prompt.menu.expires >= time.monotonic():
            await self.read_prompt(message, prompt, raw)
            return

    async def read_prompt(self, message: Message, prompt: Prompt, raw: str) -> None:
        menu = prompt.menu
        if prompt.collection:
            fields = raw.split()
            if len(fields) != 2 or not all(re.fullmatch(r"[0-9]{1,5}", field) for field in fields):
                await message.answer("Вкажи дві позиції, наприклад 1 10.")
                return
            first, last = map(int, fields)
            cap = collections.MAX_ENTRIES
            if not 1 <= first <= last <= 10000 or last - first + 1 > cap:
                await message.answer(f"Діапазон має містити до {cap} позицій.")
                return
            request = Request(
                menu.platform, menu.sources[0], prompt.action, menu.quality, range_start=first, range_end=last
            )
        elif prompt.action == "photo_item":
            if not raw.isascii() or not raw.isdigit() or not 1 <= int(raw) <= self.config.batch:
                await message.answer(f"Вкажи номер від 1 до {self.config.batch}.")
                return
            request = Request(
                menu.platform,
                menu.sources[0],
                "photo_item",
                menu.quality,
                range_start=int(raw),
                range_end=int(raw),
            )
        elif prompt.action in {"trim", "trim_audio"}:
            try:
                start, end = (seconds(part) for part in raw.split())
                if start >= end:
                    raise ValueError
            except ValueError:
                await message.answer("Вкажи два значення, наприклад 0:12 0:27.")
                return
            request = self.request(menu, prompt.action, menu.quality, start=start, end=end)
        else:
            if not re.fullmatch(r"[a-z]{2,3}(?:-[A-Z]{2})?", raw.strip()):
                await message.answer("Вкажи код мови, наприклад uk, en або pt-BR.")
                return
            request = self.request(menu, "subtitles", menu.quality, raw.strip())
        self.prompts.pop((message.chat.id, menu.user), None)
        await self.submit(message, menu.user, request)

    async def settings(self, message: Message) -> None:
        rows = [[button("YouTube", "setting:youtube"), button("TikTok", "setting:tiktok")]]
        for name in await self.providers.enabled_platforms():
            state = (
                "увімк."
                if message.from_user and await self.store.user_auto(message.from_user.id, name)
                else "вимк."
            )
            rows.append([button(f"Авто · {name} · {state}", f"setting:auto:{name}")])
        await message.answer("Якість і автозавантаження", reply_markup=keyboard(rows))

    async def settings_callback(self, query: CallbackQuery, message: Message, args: list[str]) -> None:
        if len(args) == 3 and args[1] == "auto" and message.chat.type == "private":
            if args[2] not in await self.providers.enabled_platforms():
                await query.answer("Платформу вимкнено.")
                return
            enabled = await self.store.toggle_user_auto(query.from_user.id, args[2])
            await query.answer("Увімкнено" if enabled else "Вимкнено")
            markup = message.reply_markup
            if markup:
                for row in markup.inline_keyboard:
                    for key in row:
                        if key.callback_data == query.data:
                            key.text = f"Авто · {args[2]} · " + ("увімк." if enabled else "вимк.")
                await message.edit_reply_markup(reply_markup=markup)
            return
        if len(args) < 2 or args[1] not in {"youtube", "tiktok"} or message.chat.type != "private":
            await query.answer()
            return
        platform = args[1]
        if len(args) == 3 and args[2].isdigit() and int(args[2]) in SUPPORTED_QUALITY:
            await self.store.quality(query.from_user.id, platform, int(args[2]))
        selected = await self.store.quality(query.from_user.id, platform)
        name = "YouTube" if platform == "youtube" else "TikTok"
        rows = chunks(
            [
                button(
                    ("✓ " if value == selected else "") + f"{value}p",
                    f"setting:{platform}:{value}",
                    value == selected,
                )
                for value in SUPPORTED_QUALITY
            ]
        )
        await query.answer()
        try:
            await message.edit_text(f"{name} · якість до {selected}p", reply_markup=keyboard(rows))
        except TelegramAPIError as exc:
            if "message is not modified" not in exc.message.lower():
                raise

    async def group_auto(self, message: Message, bot: Bot) -> None:
        if message.from_user is None or message.chat.id not in self.config.groups:
            return
        if message.from_user.id not in self.config.users:
            return
        member = await bot.get_chat_member(message.chat.id, message.from_user.id)
        if member.status not in {"administrator", "creator"}:
            return
        enabled = await self.store.toggle_auto(message.chat.id)
        await message.reply("Автозавантаження ввімкнено." if enabled else "Автозавантаження вимкнено.")

    async def admin(self, message: Message) -> None:
        if (
            message.from_user
            and message.from_user.id in self.config.admins
            and message.chat.type == "private"
        ):
            await message.answer(await self.admin_overview(), reply_markup=self.admin_markup("home"))

    def admin_markup(self, selected: str) -> InlineKeyboardMarkup:
        return keyboard(chunks([button(name, f"adm:{key}", key == selected) for key, name in ADMIN_SECTIONS]))

    async def admin_overview(self) -> str:
        total, active, _, _ = await self.store.stats()
        queue, cached, groups = await self.store.runtime_stats()
        states = {row["state"]: row["n"] for row in queue}
        oldest = min((row["oldest"] for row in queue if row["state"] == "queued"), default=None)
        wait = f"\nНайдовше в черзі · {max(0, int(time.time()) - oldest) // 60} хв" if oldest else ""
        disk = await asyncio.to_thread(shutil.disk_usage, self.config.data)
        enabled = await self.providers.enabled_platforms()
        return (
            "MySaver · Огляд\n\n"
            f"Користувачів · {total}, активних за 7 днів · {active}\n"
            f"У черзі · {states.get('queued', 0)}, обробляється · {states.get('running', 0)}"
            f"{wait}\n\n"
            f"Увімкнено платформ · {len(enabled)}\n"
            f"Груп з автозавантаженням · {groups}\n"
            f"Чинних записів кешу · {cached}\n"
            f"Вільно на диску · {disk.free / 1024**3:.1f} ГБ"
        )

    async def admin_callback(self, query: CallbackQuery, message: Message, args: list[str]) -> None:
        if query.from_user.id not in self.config.admins or message.chat.type != "private" or len(args) < 2:
            await query.answer()
            return
        section = args[1]
        markup = self.admin_markup(section)
        if section == "home":
            text = await self.admin_overview()
        elif section in {"24h", "7d"}:
            deliveries, sources = await self.store.activity(1 if section == "24h" else 7)
            counts = {row["state"]: row["n"] for row in deliveries}
            title = "За останні 24 години" if section == "24h" else "За останні 7 днів"
            popular = "\n".join(f"{row['platform']} · {row['n']}" for row in sources) or "Завдань поки немає."
            text = (
                f"{title}\n\n"
                f"Надіслано · {counts.get('done', 0)}\n"
                f"З помилкою · {counts.get('failed', 0)}\n"
                f"Скасовано · {counts.get('cancelled', 0)}\n"
                f"Надсилання не підтверджено · {counts.get('uncertain', 0)}\n\n"
                f"Нові завдання за джерелами\n{popular}"
            )
        elif section == "all":
            _, _, _, breakdown = await self.store.stats()
            cache_hits = await self.store.count("file_id")
            lines = "\n".join(
                f"{row['platform']} · {row['ok']} успішних / {row['failed']} з помилкою" for row in breakdown
            )
            text = (
                f"Завдання за весь час\nЗ кешу надіслано · {cache_hits}\n\n{lines or 'Завдань поки немає.'}"
            )
        elif section == "providers":
            rows = await self.store.recent(health=True)
            text = "Провайдери\n" + (
                "\n".join(
                    f"{row['provider']} · {row['platform']} · {row['code']}\n"
                    f"Перевірено {timestamp(row['checked'])}, останній успіх {timestamp(row['last_ok'])}"
                    for row in rows
                )
                or "Ще немає результатів перевірки."
            )
        elif section == "errors":
            rows = await self.store.recent(health=False)
            text = "Останні помилки\n" + (
                "\n".join(f"{timestamp(row['happened'])} · {row['platform']} · {row['code']}" for row in rows)
                or "Помилок ще немає."
            )
        elif section == "platforms":
            configured = self.config.platforms & {
                route.split(":", 1)[0] for route in self.config.verified_routes
            }
            if len(args) == 4 and args[2] in configured and args[3] in {"on", "off"}:
                await self.store.set_disabled(args[2], disabled=args[3] == "off")
            rows = []
            for name in sorted(configured):
                disabled = await self.store.disabled(name)
                action = "on" if disabled else "off"
                rows.append(
                    button(
                        f"{'○' if disabled else '✓'} {name}", f"adm:platforms:{name}:{action}", not disabled
                    )
                )
            markup = keyboard([*markup.inline_keyboard, *chunks(rows)])
            text = "Платформи" if rows else "Платформи\nПеревірені маршрути ще не налаштовані."
        else:
            await query.answer()
            return
        await query.answer()
        try:
            await message.edit_text(text, reply_markup=markup)
        except TelegramAPIError as exc:
            if "message is not modified" not in exc.message.lower():
                raise

    async def inline(self, query: InlineQuery) -> None:
        if query.from_user.id not in self.config.users:
            await query.answer([], cache_time=0, is_personal=True)
            return
        urls = links(query.query)
        results: list[InlineQueryResultUnion] = []
        switch: InlineQueryResultsButton | None = None
        if urls:
            try:
                platform, source = normalize(urls[0])
                quality = await self.store.quality(query.from_user.id, platform)
                actions = await self.providers.actions(platform, source, quality)
            except MediaError:
                actions = []
                platform, source, quality = "", "", 720
            for action in actions:
                if action in {
                    "playlist",
                    "playlist_mp3",
                    "board",
                    "story",
                    "avatar",
                    "profile_posts",
                    "detail",
                    "photo_item",
                    "trim",
                    "trim_audio",
                }:
                    continue
                key = Request(platform, source, action, quality).key()
                for index, item in enumerate(await self.store.get_cache(key)):
                    result_id = f"{key[:36]}-{index}"
                    if item.kind == "audio":
                        results.append(InlineQueryResultCachedAudio(id=result_id, audio_file_id=item.file_id))
                    elif item.kind == "video":
                        results.append(
                            InlineQueryResultCachedVideo(
                                id=result_id,
                                video_file_id=item.file_id,
                                title=item.name,
                            )
                        )
                    elif item.kind == "document":
                        results.append(
                            InlineQueryResultCachedDocument(
                                id=result_id,
                                document_file_id=item.file_id,
                                title=item.name,
                            )
                        )
            if actions and not results:
                if len(self.inline_links) >= 128:
                    self.inline_links.pop(next(iter(self.inline_links)))
                ticket = secrets.token_urlsafe(9)
                self.inline_links[ticket] = (query.from_user.id, source, time.monotonic() + 600)
                switch = InlineQueryResultsButton(text="Відкрити в MySaver", start_parameter="link_" + ticket)
        await query.answer(results[:50], cache_time=0, is_personal=True, button=switch)

    def router(self) -> Router:
        router = Router(name="mysaver")
        router.message.register(self.start, CommandStart())
        router.message.register(self.admin, Command("admin"))
        router.message.register(self.group_auto, Command("auto"), F.chat.type.in_({"group", "supergroup"}))
        router.callback_query.register(self.callback)
        router.inline_query.register(self.inline)
        router.message.register(self.on_message)
        return router
