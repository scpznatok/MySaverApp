"""Downloads from the requested publisher only; never substitute a recording."""

import re
from pathlib import Path
from typing import TYPE_CHECKING
from urllib.parse import urlsplit

from .config import Config
from .media import AUDIO, convert, inspect_media
from .model import MediaError, Request, Result
from .social_api import read_api

if TYPE_CHECKING:
    from .providers import Fetcher

NO_FILE_EXPORT = {"spotify", "applemusic", "deezer", "tidal", "qobuz", "mixcloud"}
PUBLISHER_TRACKS = {"soundcloud", "bandcamp", "jamendo"}


class Jamendo:
    name = "Jamendo"

    def __init__(self, config: Config, fetcher: "Fetcher"):
        self.config = config
        self.fetcher = fetcher

    def supports(self, request: Request) -> bool:
        return bool(
            request.platform == "jamendo"
            and self.config.jamendo_client
            and request.action in {*AUDIO, "original"}
            and re.fullmatch(r"/(?:[a-z]{2}/)?track/[0-9]+(?:/[^/]+)?", urlsplit(request.source).path)
        )

    async def fetch(self, request: Request, directory: Path) -> Result:
        track_id = urlsplit(request.source).path.split("/track/", 1)[1].split("/", 1)[0]
        body = await read_api(
            self.fetcher.public,
            "https://api.jamendo.com/v3.0/tracks/",
            {"client_id": self.config.jamendo_client, "id": track_id, "format": "json"},
        )
        matches = [row for row in body.get("results", []) if str(row.get("id")) == track_id]
        if len(matches) != 1 or matches[0].get("audiodownload_allowed") is not True:
            raise MediaError("download_disabled", "Автор не дозволив завантаження цього треку.")
        track = matches[0]
        url = track.get("audiodownload")
        if not isinstance(url, str) or not url:
            raise MediaError("download_disabled", "Jamendo не надав файл цього треку.")
        media = await self.fetcher.file(url, directory, "track-" + track_id, self.config.max_upload)
        _, audio, duration = await inspect_media(media.path, self.config.max_upload * 4)
        expected = float(track.get("duration") or 0)
        if not audio or not expected or abs(expected - duration) > max(2.0, expected * 0.015):
            raise MediaError("identity", "Тривалість або тип файла не збігається з оригіналом.")
        files = (
            (media,)
            if request.action == "original"
            else (await convert(media.path, request.action, self.config.max_upload)).files
        )
        return Result(
            files,
            f"Джерело: Jamendo · #{track_id} · {track.get('artist_name', '')} · {track.get('name', '')}",
        )
