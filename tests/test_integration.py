import asyncio
from pathlib import Path
from types import SimpleNamespace
from typing import cast
from unittest.mock import AsyncMock

import aiohttp
import pytest
from aiogram import Bot
from aiohttp import web

from mysaver import music
from mysaver.__main__ import instance
from mysaver.config import Config
from mysaver.jobs import Jobs
from mysaver.model import Artifact, Request, Result, Subscriber
from mysaver.music import Music
from mysaver.providers import Fetcher, Providers
from mysaver.store import Store


def test_only_one_process_can_use_data_directory(tmp_path: Path):
    lock = tmp_path / "instance.lock"
    with instance(lock):
        with pytest.raises(RuntimeError, match="already"):
            with instance(lock):
                pytest.fail("second instance acquired lock")
    with instance(lock):
        assert lock.exists()


async def test_two_requests_share_worker_and_reuse_telegram_file_id(tmp_path: Path):
    config = Config(
        "123:test",
        frozenset({1}),
        frozenset({1}),
        frozenset(),
        tmp_path,
        frozenset({"tiktok"}),
        verified_routes=frozenset({"tiktok:fixture:photos"}),
    )
    store = await Store.open(tmp_path / "state.sqlite3")
    bot = AsyncMock(spec=Bot)
    bot.send_document.return_value = SimpleNamespace(document=SimpleNamespace(file_id="telegram-id"))
    calls = []

    class AssetProvider:
        name = "fixture"

        def supports(self, request: Request) -> bool:
            return request.action == "photos"

        async def fetch(self, request: Request, directory: Path) -> Result:
            calls.append(request.source)
            path = directory / "file.jpg"
            await asyncio.to_thread(path.write_bytes, b"fixture")
            return Result((Artifact(path),))

    try:
        async with aiohttp.ClientSession() as session:
            providers = Providers(config, store, Fetcher(session, session, ""))
            providers.options = (AssetProvider(),)
            jobs = Jobs(config, store, cast(Bot, bot), providers, Music(session, "", ""))
            req = Request("tiktok", "https://www.tiktok.com/@test/photo/123", "photos", 2160)
            one, two = await asyncio.gather(
                store.enqueue(req, Subscriber(1, 1, 11)),
                store.enqueue(req, Subscriber(2, 1, 12)),
            )
            assert one.id == two.id
            jobs.temp.mkdir()
            claimed = await store.claim(())
            assert claimed == one
            assert claimed is not None
            await jobs.process(claimed)
            await store.enqueue(req, Subscriber(1, 1, 13))
            requested_again = await store.claim(())
            assert requested_again is not None
            await jobs.process(requested_again)
            assert len(calls) == 1
            assert bot.send_document.await_count == 3
            assert bot.send_document.await_args_list[1].args[1] == "telegram-id"
            assert bot.send_document.await_args_list[2].args[1] == "telegram-id"
            assert await store.count("file_id") == 2
            assert not await asyncio.to_thread(list, jobs.temp.glob("*"))
    finally:
        await store.close()


async def test_search_and_recognition_use_metadata_only(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    app = web.Application()
    received = []

    async def search(request: web.Request) -> web.Response:
        received.append(request.query["query"])
        assert request.headers["User-Agent"].startswith("MySaver/")
        return web.json_response(
            {
                "recordings": [
                    {
                        "id": "36aaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa",
                        "title": "Song",
                        "artist-credit": [{"name": "Performer"}],
                        "disambiguation": "live",
                    }
                ]
            }
        )

    async def recognize(request: web.Request) -> web.Response:
        posted = await request.post()
        assert posted["api_token"] == "fixture-token"
        payload = posted["file"]
        assert isinstance(payload, web.FileField)
        assert payload.file.read() == b"sample"
        return web.json_response(
            {
                "status": "success",
                "result": {
                    "artist": "Performer",
                    "title": "Song",
                    "album": "Release",
                },
            }
        )

    app.router.add_get("/search", search)
    app.router.add_post("/recognize", recognize)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    try:
        base = f"http://127.0.0.1:{runner.addresses[0][1]}"
        monkeypatch.setattr(music, "SEARCH_ENDPOINT", base + "/search")
        monkeypatch.setattr(music, "AUDD_ENDPOINT", base + "/recognize")
        sample = tmp_path / "sample.mp3"
        sample.write_bytes(b"sample")
        async with aiohttp.ClientSession() as session:
            service = Music(session, "https://example.org", "fixture-token")
            matches = await service.search("Song?")
            assert "Song · Performer · live" in matches
            assert matches == await service.search("Song?")
            assert received == [r"Song\?"]
            result = await service.recognize(sample)
        assert "Performer · Song" in result.text
        assert not result.files
    finally:
        await runner.cleanup()
