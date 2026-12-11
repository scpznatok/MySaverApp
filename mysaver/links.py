import ipaddress
import re
import socket
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

from aiohttp.abc import AbstractResolver, ResolveResult

from .model import MediaError

DOMAINS = {
    "youtube": ("youtube.com", "youtu.be"),
    "tiktok": ("tiktok.com",),
    "instagram": ("instagram.com",),
    "pinterest": ("pinterest.com", "pin.it"),
    "snapchat": ("snapchat.com",),
    "threads": ("threads.net", "threads.com"),
    "spotify": ("open.spotify.com", "spotify.link"),
    "applemusic": ("music.apple.com",),
    "deezer": ("deezer.com", "deezer.page.link"),
    "tidal": ("tidal.com",),
    "qobuz": ("qobuz.com",),
    "mixcloud": ("mixcloud.com",),
    "jamendo": ("jamendo.com",),
    "soundcloud": ("soundcloud.com", "snd.sc"),
    "bandcamp": ("bandcamp.com",),
    "flickr": ("flickr.com", "flic.kr"),
    "douyin": ("douyin.com",),
    "kick": ("kick.com",),
    "medal": ("medal.tv",),
    "imgur": ("imgur.com",),
    "twitch": ("twitch.tv",),
    "reddit": ("reddit.com", "redd.it"),
    "x": ("x.com", "twitter.com", "t.co"),
    "facebook": ("facebook.com", "fb.watch"),
    "bluesky": ("bsky.app",),
    "vimeo": ("vimeo.com",),
    "dailymotion": ("dailymotion.com", "dai.ly"),
    "streamable": ("streamable.com",),
    "bilibili": ("bilibili.com", "b23.tv"),
    "loom": ("loom.com",),
    "tumblr": ("tumblr.com",),
    "wikimedia": ("commons.wikimedia.org",),
}
TRACKERS = {"fbclid", "igsh", "igshid", "si", "_t", "_r", "is_from_webapp", "ref_src", "share_id"}
URL = re.compile(r"""https?://[^\s<>"']+""", re.I)
YT_ID = re.compile(r"[\w-]{11}", re.ASCII)


def links(text: str) -> list[str]:
    return list(dict.fromkeys(match.rstrip(".,!?);]}") for match in URL.findall(text)))[:11]


def normalize(raw: str) -> tuple[str, str]:
    try:
        parts = urlsplit(raw)
        host = parts.hostname or ""
        port = parts.port
    except ValueError:
        raise MediaError("url", "Некоректне посилання.") from None
    if (
        len(raw) > 2048
        or parts.scheme not in {"https", "http"}
        or parts.username is not None
        or parts.password is not None
        or port is not None
        or "\\" in raw
        or not host.isascii()
        or any(ord(char) < 33 for char in raw)
    ):
        raise MediaError("url", "Некоректне посилання.")
    platform = next(
        (
            name
            for name, domains in DOMAINS.items()
            if any(host == domain or host.endswith("." + domain) for domain in domains)
        ),
        None,
    )
    if platform is None:
        raise MediaError("unsupported", "Це джерело поки недоступне в MySaver.")
    query = [
        (key, value)
        for key, value in parse_qsl(parts.query, keep_blank_values=True)
        if key.lower() not in TRACKERS and not key.lower().startswith("utm_")
    ]
    path = parts.path or "/"
    if platform == "youtube":
        canonical_host = "music.youtube.com" if host == "music.youtube.com" else "www.youtube.com"
        video_id = dict(query).get("v", "")
        if host == "youtu.be" or path.startswith(("/shorts/", "/live/")):
            video_id = path.rstrip("/").rsplit("/", 1)[-1]
        if YT_ID.fullmatch(video_id):
            query = [("v", video_id)] + [(key, val) for key, val in query if key == "list"]
            path = "/watch"
            host = canonical_host
        if path == "/playlist":
            host = canonical_host
    elif len(path) > 1:
        path = path.rstrip("/")
    return platform, urlunsplit(("https", host, path, urlencode(query), ""))


def valid_remote(raw: str) -> None:
    try:
        url = urlsplit(raw)
        allowed = url.scheme == "https" and url.hostname and url.port in {None, 443}
    except ValueError:
        raise MediaError("unsafe_remote", "Провайдер повернув неприпустиму адресу.") from None
    if (
        not allowed
        or url.username is not None
        or url.password is not None
        or len(raw) > 4096
        or "\\" in raw
        or any(ord(char) < 33 for char in raw)
    ):
        raise MediaError("unsafe_remote", "Провайдер повернув неприпустиму адресу.")
    try:
        ipaddress.ip_address(url.hostname or "")
    except ValueError:
        return
    raise MediaError("unsafe_remote", "Провайдер повернув неприпустиму адресу.")


class PublicResolver(AbstractResolver):
    async def resolve(self, host: str, port: int = 0, family: int = socket.AF_INET) -> list[ResolveResult]:
        import asyncio

        rows = await asyncio.get_running_loop().getaddrinfo(
            host,
            port,
            family=family,
            type=socket.SOCK_STREAM,
        )
        result: list[ResolveResult] = []
        for address_family, _, proto, _, address in rows:
            ip = ipaddress.ip_address(address[0])
            actual = ip.ipv4_mapped or ip if isinstance(ip, ipaddress.IPv6Address) else ip
            if not actual.is_global or actual.is_multicast:
                raise OSError("Non-public DNS resolution")
            result.append(
                ResolveResult(
                    hostname=host,
                    host=str(ip),
                    port=port,
                    family=address_family,
                    proto=proto,
                    flags=socket.AI_NUMERICHOST,
                )
            )
        return result

    async def close(self) -> None:
        return None
