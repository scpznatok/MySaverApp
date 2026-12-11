import hashlib
import json
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Literal

Action = Literal[
    "video",
    "mp3",
    "m4a",
    "opus",
    "wav",
    "gif",
    "webp",
    "photos",
    "slides",
    "cover",
    "subtitles",
    "playlist",
    "playlist_mp3",
    "board",
    "trim",
    "sticker",
    "video_sticker",
    "original",
    "detail",
    "compress",
    "tgs",
    "photo_item",
    "trim_audio",
    "avatar",
    "profile_posts",
    "story",
    "photos_audio",
    "post",
]
Kind = Literal["video", "audio", "document", "sticker"]


class MediaError(Exception):
    def __init__(self, code: str, message: str, fallback: bool = False):
        super().__init__(message)
        self.code = code
        self.fallback = fallback


@dataclass(frozen=True, slots=True)
class Request:
    platform: str
    source: str
    action: Action
    quality: int = 720
    language: str = "uk"
    start: float = 0
    end: float = 0
    scope: str = ""
    unique_file: str = ""
    range_start: int = 1
    range_end: int = 0

    def encode(self) -> str:
        return json.dumps(asdict(self), sort_keys=True, ensure_ascii=False)

    def key(self) -> str:
        value = asdict(self)
        if self.unique_file:
            value["source"] = self.unique_file
        return hashlib.sha256(json.dumps(value, sort_keys=True).encode()).hexdigest()


@dataclass(frozen=True, slots=True)
class Artifact:
    path: Path
    kind: Kind = "document"


@dataclass(frozen=True, slots=True)
class Result:
    files: tuple[Artifact, ...] = ()
    text: str = ""
    quality_heights: tuple[int, ...] = ()


@dataclass(frozen=True, slots=True)
class TelegramFile:
    file_id: str
    kind: Kind
    name: str


@dataclass(frozen=True, slots=True)
class Job:
    id: int
    key: str
    request: Request


@dataclass(frozen=True, slots=True)
class Subscriber:
    chat: int
    user: int
    status_message: int
