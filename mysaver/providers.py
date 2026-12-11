import asyncio
import json
import re
import sys
import time
from dataclasses import replace
from pathlib import Path
from typing import Any, Protocol
from urllib.parse import parse_qs, urlencode, urljoin, urlsplit, urlunsplit

import aiohttp
from aiofiles import open as open_file

from .config import Config
from .exports import NO_FILE_EXPORT, PUBLISHER_TRACKS, Jamendo
from .links import DOMAINS, normalize, valid_remote
from .media import AUDIO, CommandError, audit_audio, convert, inspect_media, run, slideshow, verified
from .model import Action, Artifact, Kind, MediaError, Request, Result
from .social_api import Bluesky, InstagramOwner, Threads
from .store import Store

FORMATS: dict[str, tuple[str, Kind]] = {
    "image/jpeg": ("jpg", "document"),
    "image/png": ("png", "document"),
    "image/webp": ("webp", "document"),
    "image/gif": ("gif", "document"),
    "video/mp4": ("mp4", "video"),
    "video/webm": ("webm", "document"),
    "audio/mpeg": ("mp3", "audio"),
    "audio/mp4": ("m4a", "audio"),
    "audio/aac": ("aac", "document"),
    "audio/opus": ("opus", "document"),
    "audio/flac": ("flac", "document"),
    "audio/ogg": ("ogg", "document"),
    "audio/wav": ("wav", "document"),
    "audio/x-wav": ("wav", "document"),
}
EXTENSIONS: dict[str, Kind] = {ext: kind for ext, kind in FORMATS.values()}
EXTENSIONS.update(
    {
        "mkv": "document",
        "vtt": "document",
        "srt": "document",
        "jpeg": "document",
        "alac": "document",
        "aiff": "document",
    }
)
IMAGES = {"jpg", "jpeg", "png", "webp", "gif"}
SUPPORTED_QUALITY = (360, 480, 720, 1080, 1440, 2160)

COBALT = {
    "youtube",
    "tiktok",
    "instagram",
    "pinterest",
    "snapchat",
    "twitch",
    "reddit",
    "x",
    "facebook",
    "bluesky",
    "vimeo",
    "dailymotion",
    "streamable",
    "bilibili",
    "loom",
}
YTDLP = set(DOMAINS) - {"threads", "wikimedia", "jamendo", *NO_FILE_EXPORT}
GALLERY = {
    "tiktok",
    "instagram",
    "pinterest",
    "imgur",
    "reddit",
    "x",
    "bluesky",
    "tumblr",
    "wikimedia",
    "flickr",
}


def parts(request: Request) -> list[str]:
    return urlsplit(request.source).path.strip("/").split("/")


def is_board(platform: str, source: str) -> bool:
    route = urlsplit(source).path.strip("/").split("/")
    return platform == "pinterest" and len(route) >= 2 and route[0] not in {"pin", "ideas", "search"}


def instagram_profile(request: Request) -> bool:
    route = parts(request)
    return len(route) == 1 and bool(re.fullmatch(r"[A-Za-z0-9_.]{1,30}", route[0]))


def instagram_story(request: Request) -> bool:
    return parts(request)[0] == "stories"


def image_signature(path: Path, ext: str) -> bool:
    with path.open("rb") as stream:
        head = stream.read(12)
    return (
        ext in {"jpg", "jpeg"}
        and head.startswith(b"\xff\xd8\xff")
        or ext == "png"
        and head.startswith(b"\x89PNG\r\n\x1a\n")
        or ext == "webp"
        and head[:4] == b"RIFF"
        and head[8:12] == b"WEBP"
        or ext == "gif"
        and head[:6] in {b"GIF87a", b"GIF89a"}
    )


class Fetcher:
    def __init__(self, public: aiohttp.ClientSession, internal: aiohttp.ClientSession, origin: str):
        self.public = public
        self.internal = internal
        self.origin = origin

    async def file(
        self,
        url: str,
        directory: Path,
        stem: str,
        limit: int,
        allow_tunnel: bool = False,
    ) -> Artifact:
        for _ in range(5):
            actual = urlsplit(url)
            relative_origin = urlunsplit((actual.scheme, actual.netloc, "", "", ""))
            tunnel = bool(
                allow_tunnel
                and self.origin
                and relative_origin == self.origin
                and actual.path == "/tunnel"
                and actual.fragment == ""
            )
            if not tunnel:
                valid_remote(url)
            session = self.internal if tunnel else self.public
            try:
                async with session.get(
                    url,
                    allow_redirects=False,
                    headers={"User-Agent": "MySaverBot/0.1 (https://t.me/MySaverApp)"},
                ) as response:
                    if response.status in {301, 302, 303, 307, 308}:
                        destination = response.headers.get("Location")
                        if not destination:
                            break
                        url = urljoin(url, destination)
                        continue
                    if response.status in {401, 403}:
                        raise MediaError("access", "Джерело обмежило доступ до файла.")
                    if response.status == 429:
                        raise MediaError("rate_limit", "Провайдер просить зачекати.")
                    if response.status != 200:
                        raise MediaError("remote_http", "Не вдалося отримати медіафайл.", True)
                    if response.content_length is not None and response.content_length > limit:
                        raise MediaError("file_size", "Файл перевищує доступний розмір.")
                    mime = response.content_type
                    fmt = FORMATS.get(mime)
                    if fmt is None and response.content_type == "application/octet-stream":
                        name = response.content_disposition.filename if response.content_disposition else ""
                        ext = Path(name or actual.path).suffix.lower().lstrip(".")
                        if ext in EXTENSIONS:
                            fmt = (ext, EXTENSIONS[ext])
                    if fmt is None:
                        raise MediaError("remote_format", "Джерело повернуло невідомий формат.", True)
                    ext, kind = fmt
                    path = directory / f"{stem}.{ext}"
                    async with open_file(path, "wb") as file:
                        total = 0
                        async for chunk in response.content.iter_chunked(256 * 1024):
                            total += len(chunk)
                            if total > limit:
                                raise MediaError("file_size", "Файл перевищує доступний розмір.")
                            await file.write(chunk)
                    artifact = verified(path, kind, limit).files[0]
                    if ext in IMAGES:
                        if not await asyncio.to_thread(image_signature, path, ext):
                            raise MediaError(
                                "format", "Провайдер повернув не зображення заявленого формату.", True
                            )
                    else:
                        video, audio, _ = await inspect_media(path, max(limit * 4, 1))
                        if (mime.startswith("video/") and not video) or (
                            mime.startswith("audio/") and not audio
                        ):
                            raise MediaError("format", "Тип файла не відповідає заявленому формату.", True)
                    return artifact
            except (aiohttp.ClientError, TimeoutError, OSError) as exc:
                raise MediaError("remote_network", "Мережевий збій під час завантаження.", True) from exc
        raise MediaError("redirects", "Джерело повернуло забагато перенаправлень.", True)


class Provider(Protocol):
    name: str

    def supports(self, request: Request) -> bool: ...
    async def fetch(self, request: Request, directory: Path) -> Result: ...


class Cobalt:
    name = "Cobalt"

    def __init__(self, config: Config, fetcher: Fetcher):
        self.config = config
        self.fetcher = fetcher

    def supports(self, request: Request) -> bool:
        if not self.config.cobalt or request.platform not in COBALT:
            return False
        if request.platform == "instagram" and (instagram_story(request) or instagram_profile(request)):
            return False
        if request.action == "photo_item":
            return request.platform == "instagram"
        if request.action in {"photos", "slides", "original", "photos_audio"}:
            return request.platform == "tiktok" or (
                request.action == "photos"
                and request.platform in {"instagram", "pinterest", "x", "reddit", "bluesky"}
            )
        if request.action == "post":
            return request.platform in {"instagram", "reddit", "x", "bluesky", "pinterest", "snapchat"}
        return request.action in {"video", "mp3", "m4a", "opus"}

    async def fetch(self, request: Request, directory: Path) -> Result:
        audio_mode = request.action in {"mp3", "m4a", "opus", "original"}
        headers = {"Accept": "application/json"}
        if self.config.cobalt_key:
            headers["Authorization"] = f"Api-Key {self.config.cobalt_key}"
        body = {
            "url": request.source,
            "downloadMode": "audio" if audio_mode else "auto",
            "audioFormat": "best"
            if request.action in {"original", "m4a"}
            else "opus"
            if request.action == "opus"
            else "mp3",
            "videoQuality": str(request.quality),
            "tiktokFullAudio": request.action in {"slides", "original", "photos_audio"},
        }
        try:
            async with self.fetcher.internal.post(
                self.config.cobalt + "/",
                json=body,
                headers=headers,
                allow_redirects=False,
            ) as response:
                if response.status == 429:
                    raise MediaError("rate_limit", "Провайдер просить зачекати.")
                if response.status >= 500:
                    raise MediaError("cobalt_http", "Cobalt тимчасово недоступний.", True)
                if response.status in {401, 403}:
                    raise MediaError("access", "Cobalt не дозволив цей запит.")
                result: dict[str, Any] = await response.json()
        except (aiohttp.ClientError, TimeoutError, ValueError) as exc:
            raise MediaError("cobalt_network", "Cobalt тимчасово недоступний.", True) from exc
        size = self.config.max_upload
        status = result.get("status")
        if status == "error":
            code = str((result.get("error") or {}).get("code", "")).lower()
            if any(
                term in code
                for term in ("private", "login", "age", "region", "restricted", "auth", "protected")
            ):
                raise MediaError("access", "Джерело обмежило доступ до цього медіа.")
            raise MediaError("cobalt_extract", "Cobalt не зміг знайти медіа.", True)
        if status == "picker":
            items: list[dict[str, Any]] = result.get("picker") or []
            if request.action in {"photos", "slides", "photos_audio"}:
                items = [item for item in items if item.get("type") == "photo"]
            if request.action == "photo_item":
                position = request.range_start - 1
                if not 0 <= position < len(items) or items[position].get("type") != "photo":
                    raise MediaError("photo_item", "На цій позиції каруселі немає фото.")
                items = [items[position]]
            if audio_mode:
                raise MediaError("audio_picker", "Для цього посилання не отримано окремий звук.", True)
            if not items or len(items) > self.config.batch:
                raise MediaError(
                    "picker_size", "Немає потрібних файлів або допис містить забагато елементів.", True
                )
            files = []
            remaining = size * 2
            for index, item in enumerate(items, 1):
                files.append(
                    await self.fetcher.file(
                        str(item.get("url", "")),
                        directory,
                        f"media-{index:02d}",
                        min(size, remaining),
                        True,
                    )
                )
                remaining -= files[-1].path.stat().st_size
            if request.action in {"slides", "photos_audio"}:
                location = result.get("audio")
                if not isinstance(location, str) or not location:
                    raise MediaError("no_audio", "Звук цього допису недоступний.", True)
                audio = await self.fetcher.file(location, directory, "sound", size, True)
                if request.action == "slides":
                    return await slideshow([file.path for file in files], audio.path, size)
                files.append(audio)
            return Result(tuple(files))
        if status not in {"redirect", "tunnel"}:
            raise MediaError("cobalt_result", "Cobalt не повернув готове медіа.", True)
        if request.action in {"slides", "photos_audio"} or not isinstance(result.get("url"), str):
            raise MediaError("cobalt_result", "Потрібне медіа недоступне для цього посилання.", True)
        file = await self.fetcher.file(result["url"], directory, "media", size, True)
        ext = file.path.suffix[1:]
        if request.action == "photo_item" and request.range_start != 1:
            raise MediaError("photo_item", "На цій позиції немає фото.")
        if request.action in {"photos", "photo_item"} and ext not in IMAGES:
            raise MediaError("no_images", "У дописі немає доступних фото.", True)
        if audio_mode:
            if request.action == "original":
                video, audio, _ = await inspect_media(file.path, size * 4)
                if video or not audio:
                    raise MediaError("audio_format", "Провайдер не повернув окрему аудіодоріжку.", True)
            elif not await audit_audio(file.path, request.action, size):
                return await convert(file.path, request.action, size)
        if request.action == "video" and (
            ext not in {"mp4", "webm", "mkv"} or not (await inspect_media(file.path, size * 4))[0]
        ):
            raise MediaError("video_format", "Не отримано відеодоріжку.", True)
        return Result((file,))


def classify(stderr: str) -> MediaError:
    error = stderr.lower()
    if any(word in error for word in ("429", "too many requests", "rate limit")):
        return MediaError("rate_limit", "Провайдер просить зачекати.")
    if any(
        word in error
        for word in (
            "http error 401",
            "http error 403",
            "403 forbidden",
            "authentication required",
            "sign in",
            "log in",
            "login required",
            "private",
            "members-only",
            "drm",
            "geo-restricted",
            "not available in your country",
        )
    ):
        return MediaError("access", "Потрібен доступ до медіа на платформі.")
    return MediaError("extract", "Не вдалося отримати медіа з цього посилання.", True)


def youtube_url(request: Request) -> str:
    if request.platform != "youtube":
        return request.source
    url = urlsplit(request.source)
    host = "music.youtube.com" if url.hostname == "music.youtube.com" else "www.youtube.com"
    query = parse_qs(url.query)
    if request.action in {"playlist", "playlist_mp3"}:
        playlist = query.get("list", [""])[0]
        if not re.fullmatch(r"[A-Za-z0-9_-]{2,100}", playlist):
            raise MediaError("playlist", "У посиланні немає плейлиста YouTube.")
        return f"https://{host}/playlist?" + urlencode({"list": playlist})
    if url.path != "/watch" or not query.get("v"):
        raise MediaError("youtube_url", "Потрібне посилання на відео, Shorts або плейлист.")
    return f"https://{host}/watch?" + urlencode({"v": query["v"][0]})


class YtDlp:
    name = "yt-dlp"

    def __init__(self, config: Config):
        self.config = config

    def supports(self, request: Request) -> bool:
        if request.platform not in YTDLP:
            return False
        if request.platform in {"soundcloud", "bandcamp"}:
            path = urlsplit(request.source).path
            if request.platform == "bandcamp" and not path.startswith("/track/"):
                return False
            if request.platform == "soundcloud" and (
                path.startswith(("/discover", "/charts", "/search")) or "/sets/" in path
            ):
                return False
            return request.action in {*AUDIO, "original"}
        if request.platform == "tiktok" and request.action in {"cover", "detail", "original"}:
            return True
        if request.action in {"photos", "slides", "original", "board"}:
            return False
        if request.platform == "instagram" and (instagram_story(request) or instagram_profile(request)):
            return False
        if request.action in {
            "cover",
            "subtitles",
            "playlist",
            "playlist_mp3",
            "detail",
            "trim",
            "trim_audio",
        }:
            return request.platform == "youtube"
        return request.action in {"video", *AUDIO}

    async def fetch(self, request: Request, directory: Path) -> Result:
        action = request.action
        size = self.config.max_upload
        playlist = action in {"playlist", "playlist_mp3"}
        args = [
            "--ignore-config",
            "--no-plugin-dirs",
            "--no-progress",
            "--no-warnings",
            "--no-check-formats",
            "--socket-timeout",
            "12",
            "--retries",
            "1",
            "--fragment-retries",
            "1",
            "--extractor-retries",
            "0",
            "--use-extractors",
            "default,-generic",
            "--max-filesize",
            str(size),
            "--restrict-filenames",
            "--windows-filenames",
            "-o",
            "%(playlist_index)03d-%(title).80B-[%(id)s].%(ext)s"
            if playlist
            else "%(title).85B-[%(id)s].%(ext)s",
        ]
        if playlist:
            stop = request.range_end or request.range_start + self.config.batch - 1
            args.extend(("--yes-playlist", "--playlist-items", f"{request.range_start}:{stop}"))
        else:
            args.append("--no-playlist")
        if action == "detail":
            try:
                raw = await run(
                    sys.executable,
                    "-m",
                    "yt_dlp",
                    *args,
                    "--skip-download",
                    "--dump-single-json",
                    "--",
                    youtube_url(request),
                    directory=directory,
                    budget=size,
                )
                meta = json.loads(raw)
            except (CommandError, ValueError) as exc:
                if isinstance(exc, CommandError):
                    raise classify(exc.stderr) from exc
                raise MediaError("metadata", "Некоректна відповідь джерела.") from exc
            available = sorted(
                {
                    f["height"]
                    for f in meta.get("formats", [])
                    if isinstance(f.get("height"), int)
                    and f.get("vcodec") not in {None, "none"}
                    and not f.get("has_drm")
                    and 0 < f["height"] <= 8192
                }
            )
            text = f"{meta.get('title', '')} · {meta.get('duration', 0)} с\nЯкість: " + (
                ", ".join(f"{v}p" for v in available) or "не вказано"
            )
            description = str(meta.get("description") or "")
            return Result(
                text=(text + ("\n" + description if description else ""))[:3500],
                quality_heights=tuple(available),
            )
        if action == "cover":
            args.extend(("--skip-download", "--write-thumbnail"))
        elif action == "subtitles":
            if not re.fullmatch(r"[a-z]{2,3}(?:-[A-Z]{2})?", request.language):
                raise MediaError("language", "Некоректний код мови субтитрів.")
            args.extend(
                (
                    "--skip-download",
                    "--write-subs",
                    "--write-auto-subs",
                    "--sub-langs",
                    request.language,
                    "--sub-format",
                    "vtt/best",
                    "--convert-subs",
                    "srt",
                )
            )
        elif action in AUDIO or action in {"playlist_mp3", "original", "trim_audio"}:
            target = "mp3" if playlist or action == "trim_audio" else action
            preferred = {"mp3": "mp3", "m4a": "m4a", "opus": "webm"}.get(target)
            fmt = "ba" if action == "original" else f"ba[ext={preferred}]/ba/b" if preferred else "ba/b"
            if request.platform == "soundcloud":
                fmt = "download"
            elif request.platform == "bandcamp":
                # Free-download offerings, never the embedded mp3-128 player.
                fmt = "flac/alac/wav/mp3-320"
            args.extend(("-f", fmt))
            if action != "original":
                args.extend(("-x", "--audio-format", target, "--audio-quality", "2"))
        else:
            cap = request.quality
            args.extend(
                (
                    "-f",
                    f"bv[height<={cap}][ext=mp4]+ba[ext=m4a]/b[height<={cap}][ext=mp4]"
                    f"/bv[height<=?{cap}]+ba/b[height<=?{cap}]",
                    "--merge-output-format",
                    "mp4",
                    "--remux-video",
                    "mp4",
                )
            )
        url = youtube_url(request)
        failure: MediaError | None = None
        try:
            await run(
                sys.executable,
                "-m",
                "yt_dlp",
                *args,
                "--",
                url,
                directory=directory,
                budget=size * 4,
            )
        except CommandError as exc:
            failure = classify(exc.stderr)
        if failure and not playlist:
            raise failure
        files = []
        output_budget = size * 2
        entries = await asyncio.to_thread(lambda: sorted(directory.iterdir()))
        for item in entries:
            ext = item.suffix[1:].lower()
            if ext not in EXTENSIONS or not item.is_file() or item.is_symlink():
                continue
            if action == "cover" and ext not in IMAGES:
                continue
            if action == "subtitles" and ext not in {"vtt", "srt"}:
                continue
            if action in AUDIO or action in {"playlist_mp3", "trim_audio"}:
                required = "mp3" if action in {"playlist_mp3", "trim_audio"} else action
                if not await audit_audio(item, required, size):
                    continue
            if action in {"video", "trim", "playlist"} and (
                ext != "mp4" or not (await inspect_media(item, size * 4))[0]
            ):
                continue
            if action == "original":
                video, audio, _ = await inspect_media(item, size * 4)
                if not audio or video:
                    continue
            if item.stat().st_size > size:
                raise MediaError("file_size", "Результат перевищує доступний розмір.")
            output_budget -= item.stat().st_size
            if output_budget < 0:
                failure = MediaError("batch_size", "Плейлист завеликий для одного завдання.")
                break
            files.append(Artifact(item, EXTENSIONS[ext]))
        if not files:
            if failure:
                raise failure
            raise MediaError("no_output", "Файл або субтитри цією мовою недоступні.", True)
        if action in {"trim", "trim_audio"}:
            return await convert(files[0].path, action, size, request.start, request.end)
        note = f"Джерело: {request.platform}" if request.platform in PUBLISHER_TRACKS else ""
        if playlist:
            note = f"Готово файлів · {len(files)}. Межа за один запит · {self.config.batch}."
            if failure:
                note += " Частина позицій недоступна."
        return Result(tuple(files), note)


class Gallery:
    name = "gallery-dl"

    def __init__(self, config: Config, fetcher: Fetcher):
        self.config = config
        self.fetcher = fetcher

    def supports(self, request: Request) -> bool:
        if request.platform not in GALLERY:
            return False
        if request.platform == "instagram" and (instagram_story(request) or instagram_profile(request)):
            return False
        return (
            request.action in {"photos", "board"}
            or (request.action == "photo_item" and request.platform == "instagram")
            or (request.action == "video" and request.platform in {"imgur", "wikimedia", "tumblr"})
        )

    async def fetch(self, request: Request, directory: Path) -> Result:
        last = request.range_end or request.range_start + self.config.batch - 1
        try:
            output = await run(
                sys.executable,
                "-m",
                "gallery_dl",
                "--config-ignore",
                "--no-input",
                "--get-urls",
                "--range",
                f"{request.range_start}-{last + 1}",
                "--",
                request.source,
                directory=directory,
                budget=self.config.max_upload,
            )
        except CommandError as exc:
            raise classify(exc.stderr) from exc
        urls = list(
            dict.fromkeys(line for line in output.decode().splitlines() if line.startswith("https://"))
        )
        size = self.config.max_upload
        files = []
        total = 0
        count = last - request.range_start + 1
        for index, url in enumerate(urls[:count], request.range_start):
            path = await self.fetcher.file(url, directory, f"image-{index:03d}", min(size, size * 2 - total))
            total += path.path.stat().st_size
            if request.action not in {"photos", "photo_item"} or path.path.suffix[1:] in IMAGES:
                files.append(path)
        if not files:
            raise MediaError("no_images", "У дописі немає доступних файлів.", True)
        note = ""
        if len(urls) > count:
            note = f"Є наступні піни. Почни наступний діапазон із {last + 1}."
        return Result(tuple(files), note)


class Providers:
    def __init__(self, config: Config, store: Store, fetcher: Fetcher):
        self.config = config
        self.store = store
        self.options: tuple[Provider, ...] = (
            Jamendo(config, fetcher),
            InstagramOwner(config, fetcher),
            Threads(config, fetcher),
            Cobalt(config, fetcher),
            Bluesky(config, fetcher),
            YtDlp(config),
            Gallery(config, fetcher),
        )
        self.cooldown: dict[tuple[str, str], float] = {}
        self.provider_slots = {provider.name: asyncio.Semaphore(1) for provider in self.options}

    def choices(self, request: Request) -> list[Provider]:
        return [
            provider
            for provider in self.options
            if provider.supports(request)
            and self.config.verified(request.platform, provider.name, request.action)
        ]

    async def enabled_platforms(self) -> list[str]:
        verified = {route.split(":", 1)[0] for route in self.config.verified_routes}
        return [
            name for name in sorted(self.config.platforms & verified) if not await self.store.disabled(name)
        ]

    async def actions(self, platform: str, source: str, quality: int) -> list[Action]:
        if platform not in self.config.platforms or await self.store.disabled(platform):
            return []
        path = urlsplit(source).path
        if is_board(platform, source):
            candidates: tuple[Action, ...] = ("board",)
        elif platform == "instagram" and path.startswith("/stories/"):
            candidates = ("story",)
        elif platform == "instagram" and instagram_profile(Request(platform, source, "avatar")):
            candidates = ("avatar", "profile_posts")
        elif platform in PUBLISHER_TRACKS:
            candidates = ("original", "mp3", "m4a", "opus", "wav")
        elif platform == "youtube":
            playlist: tuple[Action, ...] = (
                ("playlist", "playlist_mp3") if "list" in parse_qs(urlsplit(source).query) else ()
            )
            candidates = (
                playlist
                if path == "/playlist"
                else (
                    "video",
                    "mp3",
                    "m4a",
                    "opus",
                    "wav",
                    "detail",
                    "trim",
                    "trim_audio",
                    "cover",
                    "subtitles",
                    *playlist,
                )
            )
        elif platform == "tiktok":
            candidates = (
                ("original",)
                if "/music/" in path
                else ("photos", "photos_audio", "slides", "original", "cover", "detail")
                if "/photo/" in path
                else ("video", "mp3", "original", "photos", "photos_audio", "slides", "cover", "detail")
                if len(path.strip("/").split("/")) <= 1
                else ("video", "mp3", "original", "cover", "detail")
            )
        elif platform == "threads":
            candidates = ("post",)
        elif platform in {"instagram", "reddit", "x", "bluesky", "pinterest", "snapchat"}:
            candidates = (
                ("post", "video", "photos", "photo_item")
                if platform == "instagram"
                else ("post", "video", "photos")
            )
        elif platform in GALLERY:
            candidates = ("video", "photos")
        else:
            candidates = ("video", "mp3")
        return [action for action in candidates if self.choices(Request(platform, source, action, quality))]

    async def fetch(self, request: Request, directory: Path) -> Result:
        platform, url = normalize(request.source)
        if (
            platform != request.platform
            or platform not in self.config.platforms
            or await self.store.disabled(platform)
        ):
            raise MediaError("platform_disabled", "Завантаження з цієї платформи зараз вимкнене.")
        request = replace(request, source=url)
        if not 1 <= request.range_start <= 10000 or (
            request.range_end
            and not request.range_start <= request.range_end < request.range_start + self.config.batch
        ):
            raise MediaError("collection_range", "Некоректний діапазон колекції.")
        candidates = self.choices(request)
        if request.platform == "youtube":
            candidates.sort(key=lambda provider: provider.name != YtDlp.name)
        last = MediaError("unsupported", "Для цього посилання формат ще недоступний.")
        for index, provider in enumerate(candidates):
            key = (provider.name, platform)
            if self.cooldown.get(key, 0) > time.monotonic():
                last = MediaError("rate_limit", "Провайдер просить зачекати.")
                continue
            target = directory / f"provider-{index}"
            await asyncio.to_thread(target.mkdir)
            try:
                async with self.provider_slots.setdefault(provider.name, asyncio.Semaphore(1)):
                    result = await provider.fetch(request, target)
            except MediaError as exc:
                last = exc
                await self.store.attempt(provider.name, platform, exc.code)
                if exc.code == "rate_limit":
                    self.cooldown[key] = time.monotonic() + 60
                if not exc.fallback:
                    raise
            else:
                await self.store.attempt(provider.name, platform, "ok")
                return result
        raise last
