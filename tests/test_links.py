import socket

import pytest

from mysaver.bot import seconds
from mysaver.links import PublicResolver, normalize, valid_remote
from mysaver.model import MediaError, Request
from mysaver.providers import youtube_url


def test_youtube_music_keeps_its_host_for_track_and_playlist():
    platform, url = normalize("https://music.youtube.com/watch?v=abcdefghijk&list=PL123&si=track")
    assert url == "https://music.youtube.com/watch?v=abcdefghijk&list=PL123"
    assert youtube_url(Request(platform, url, "m4a")) == "https://music.youtube.com/watch?v=abcdefghijk"
    assert youtube_url(Request(platform, url, "playlist")) == "https://music.youtube.com/playlist?list=PL123"


def test_clean_youtube_preserves_playlist_and_media_id():
    platform, url = normalize("https://youtu.be/abcdefghijk?si=tracking&list=PL123&utm_source=xx")
    assert platform == "youtube"
    assert url == "https://www.youtube.com/watch?v=abcdefghijk&list=PL123"
    assert youtube_url(Request(platform, url, "mp3")) == "https://www.youtube.com/watch?v=abcdefghijk"
    assert (
        youtube_url(Request(platform, url, "playlist_mp3")) == "https://www.youtube.com/playlist?list=PL123"
    )


@pytest.mark.parametrize(
    "source",
    [
        "https://youtube.com.evil.example/",
        "https://youtube.com@evil.example/",
        "https://user:@youtube.com",
        "https://youtube.com:8443/",
        "file:///tmp/video",
        "https://www.instagram.com/\rfoo",
    ],
)
def test_rejects_invalid_source(source: str):
    with pytest.raises(MediaError):
        normalize(source)


@pytest.mark.parametrize(
    "url",
    [
        "https://127.0.0.1/x",
        "https://[::1]/x",
        "https://bad.example:99999/",
        "http://public.example/a",
        "https://foo@public.example/a",
    ],
)
def test_rejects_literal_address_and_malformed_urls(url: str):
    with pytest.raises(MediaError):
        valid_remote(url)


async def test_resolver_rejects_private_and_mapped_multicast(monkeypatch: pytest.MonkeyPatch):
    import asyncio

    async def dns(*args: object, **kwargs: object):
        return [(socket.AF_INET6, socket.SOCK_STREAM, 6, "", ("::ffff:224.0.0.1", 443, 0, 0))]

    monkeypatch.setattr(asyncio.get_running_loop(), "getaddrinfo", dns)
    with pytest.raises(OSError):
        await PublicResolver().resolve("media.example", 443)


def test_time_parsing():
    assert seconds("1:02,5") == 62.5
    assert seconds("0:01:02.25") == 62.25
    with pytest.raises(ValueError):
        seconds("nan")
