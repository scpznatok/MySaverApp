from pathlib import Path

import aiohttp
import pytest
from aiohttp import web

from mysaver.config import Config
from mysaver.media import run
from mysaver.model import MediaError, Request, Result
from mysaver.providers import Cobalt, Fetcher, Providers, classify
from mysaver.store import Store


def config(tmp_path: Path, **kwargs) -> Config:
    return Config(
        "123:xx",
        frozenset({1}),
        frozenset({1}),
        frozenset(),
        tmp_path,
        frozenset({"youtube", "tiktok"}),
        **kwargs,
    )


async def test_unverified_adapters_are_not_routed(tmp_path: Path):
    cfg = config(tmp_path)
    store = await Store.open(tmp_path / "db")
    try:
        async with aiohttp.ClientSession() as client:
            providers = Providers(cfg, store, Fetcher(client, client, ""))
            url = "https://www.youtube.com/watch?v=abcdefghijk"
            assert await providers.actions("youtube", url, 720) == []
            with pytest.raises(MediaError, match="недоступний"):
                await providers.fetch(Request("youtube", url, "mp3"), tmp_path)
    finally:
        await store.close()


async def test_fallback_and_terminal_error(tmp_path: Path):
    cfg = config(tmp_path, verified_routes=frozenset({"youtube:yt-dlp:mp3", "youtube:cobalt:mp3"}))
    calls = []

    class Adapter:
        def __init__(self, name: str, error: MediaError | None = None):
            self.name = name
            self.error = error

        def supports(self, request: Request) -> bool:
            return request.action == "mp3"

        async def fetch(self, request: Request, directory: Path) -> Result:
            calls.append(self.name)
            if self.error:
                raise self.error
            return Result(text="response")

    store = await Store.open(tmp_path / "db")
    try:
        async with aiohttp.ClientSession() as client:
            providers = Providers(cfg, store, Fetcher(client, client, ""))
            first = Adapter("yt-dlp", MediaError("extract", "temporary", True))
            providers.options = (Adapter("Cobalt"), first)
            request = Request("youtube", "https://www.youtube.com/watch?v=abcdefghijk", "mp3")
            assert (await providers.fetch(request, tmp_path)).text == "response"
            assert calls == ["yt-dlp", "Cobalt"]
            first.error = MediaError("access", "private")
            another = tmp_path / "next"
            another.mkdir()
            with pytest.raises(MediaError, match="private"):
                await providers.fetch(request, another)
            assert calls == ["yt-dlp", "Cobalt", "yt-dlp"]
    finally:
        await store.close()


async def test_cobalt_photo_and_audio_picker_without_external_network(tmp_path: Path):
    site = web.Application()
    origin = ""
    bodies = []

    async def picker(request: web.Request) -> web.Response:
        bodies.append(await request.json())
        return web.json_response(
            {
                "status": "picker",
                "picker": [
                    {"type": "photo", "url": origin + "/tunnel?id=1"},
                    {"type": "photo", "url": origin + "/tunnel?id=2"},
                ],
                "audio": origin + "/tunnel?id=3",
            }
        )

    await run(
        "ffmpeg",
        "-v",
        "error",
        "-f",
        "lavfi",
        "-i",
        "sine=duration=0.2",
        str(tmp_path / "picker.mp3"),
        directory=tmp_path,
        budget=2**20,
    )
    await run(
        "ffmpeg",
        "-v",
        "error",
        "-f",
        "lavfi",
        "-i",
        "color=red:s=16x16",
        "-frames:v",
        "1",
        str(tmp_path / "picker.jpg"),
        directory=tmp_path,
        budget=2**20,
    )
    audio, jpeg = (tmp_path / "picker.mp3").read_bytes(), (tmp_path / "picker.jpg").read_bytes()

    async def tunnel(request: web.Request) -> web.Response:
        kind = "audio/mpeg" if request.query.get("id") == "3" else "image/jpeg"
        return web.Response(body=audio if kind == "audio/mpeg" else jpeg, content_type=kind)

    site.router.add_post("/", picker)
    site.router.add_get("/tunnel", tunnel)
    runner = web.AppRunner(site)
    await runner.setup()
    server = web.TCPSite(runner, "127.0.0.1", 0)
    await server.start()
    try:
        origin = f"http://127.0.0.1:{runner.addresses[0][1]}"
        async with aiohttp.ClientSession() as client:
            provider = Cobalt(config(tmp_path, cobalt=origin), Fetcher(client, client, origin))
            req = Request("tiktok", "https://www.tiktok.com/@test/photo/1234", "photos_audio")
            result = await provider.fetch(req, tmp_path)
        assert [item.path.name for item in result.files] == ["media-01.jpg", "media-02.jpg", "sound.mp3"]
        assert bodies[0]["tiktokFullAudio"] is True
    finally:
        await runner.cleanup()


@pytest.mark.parametrize(
    ("error", "fallback"),
    [
        ("HTTP Error 429", False),
        ("Private video", False),
        ("HTTP Error 403: Forbidden", False),
        ("Unsupported URL", True),
    ],
)
def test_error_handling(error: str, fallback: bool):
    assert classify(error).fallback is fallback
