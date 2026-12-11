import gzip
import json
from pathlib import Path
from unittest.mock import AsyncMock

import aiohttp
import pytest

from mysaver import collections, exports, providers
from mysaver.config import Config
from mysaver.media import audit_audio, convert, run
from mysaver.model import Artifact, MediaError, Request, Subscriber
from mysaver.providers import Fetcher, Providers, YtDlp
from mysaver.store import Store

MIB = 1024**2


def cfg(root: Path, **params) -> Config:
    return Config("not-a-token", frozenset(), frozenset(), frozenset(), root, frozenset(), **params)


async def tone(directory: Path, name: str = "sample.wav") -> Path:
    target = directory / name
    await run(
        "ffmpeg",
        "-v",
        "error",
        "-f",
        "lavfi",
        "-i",
        "sine=frequency=440:duration=0.3",
        str(target),
        directory=directory,
        budget=3 * MIB,
    )
    return target


async def test_yt_dlp_opus_validates_file_instead_of_accepting_its_suffix(tmp_path, monkeypatch):
    src = await tone(tmp_path)
    encoded = (await convert(src, "opus", MIB)).files[0].path
    src.unlink()
    downloader = AsyncMock(return_value=b"")
    monkeypatch.setattr(providers, "run", downloader)
    req = Request("youtube", "https://music.youtube.com/watch?v=abcdefghijk", "opus")
    result = await YtDlp(cfg(tmp_path)).fetch(req, tmp_path)
    assert [x.path for x in result.files] == [encoded]
    assert downloader.await_args is not None
    args = downloader.await_args.args
    assert args[-1] == req.source and args[args.index("-f") + 1].startswith("ba[")
    assert await audit_audio(encoded, "opus", MIB)
    encoded.write_bytes(b"not audio")
    with pytest.raises(MediaError):
        await YtDlp(cfg(tmp_path)).fetch(req, tmp_path)


@pytest.mark.parametrize(
    ("platform", "link", "selection"),
    [
        ("bandcamp", "https://label.bandcamp.com/track/example", "flac/alac/wav/mp3-320"),
        ("soundcloud", "https://soundcloud.com/artist/track", "download"),
    ],
)
async def test_publisher_track_only_uses_download_offerings(tmp_path, monkeypatch, platform, link, selection):
    await tone(tmp_path)
    downloader = AsyncMock(return_value=b"")
    monkeypatch.setattr(providers, "run", downloader)
    result = await YtDlp(cfg(tmp_path)).fetch(Request(platform, link, "original"), tmp_path)
    assert result.files and result.files[0].path.suffix == ".wav"
    assert downloader.await_args is not None
    args = downloader.await_args.args
    assert args[args.index("-f") + 1] == selection and args[-1] == link
    assert "-x" not in args


async def test_no_streaming_subscription_fallback(tmp_path):
    st = await Store.open(tmp_path / "db")
    try:
        async with aiohttp.ClientSession() as session:
            adapters = Providers(cfg(tmp_path), st, Fetcher(session, session, ""))
            for name in exports.NO_FILE_EXPORT:
                req = Request(name, "https://example.invalid/track/123", "mp3")
                assert not any(p.supports(req) for p in adapters.options)
    finally:
        await st.close()


async def test_jamendo_requires_exact_id_permission_and_matching_duration(tmp_path, monkeypatch):
    src = await tone(tmp_path)
    row = {
        "id": "123",
        "audiodownload_allowed": True,
        "duration": 0.3,
        "audiodownload": "https://cdn.example.invalid/file",
        "artist_name": "Owner",
        "name": "Fixture",
    }
    async with aiohttp.ClientSession() as session:
        fetcher = Fetcher(session, session, "")
        loader = AsyncMock(return_value=Artifact(src))
        monkeypatch.setattr(fetcher, "file", loader)
        monkeypatch.setattr(exports, "read_api", AsyncMock(return_value={"results": [row]}))
        adapter = exports.Jamendo(cfg(tmp_path, jamendo_client="test-id"), fetcher)
        req = Request("jamendo", "https://www.jamendo.com/track/123/example", "original")
        assert adapter.supports(req) and (await adapter.fetch(req, tmp_path)).files[0].path == src
        assert loader.await_args is not None
        assert loader.await_args.args[0] == row["audiodownload"]
        row["id"] = "432"
        with pytest.raises(MediaError, match="дозволив"):
            await adapter.fetch(req, tmp_path)
        row.update(id="123", audiodownload_allowed=False)
        with pytest.raises(MediaError, match="дозволив"):
            await adapter.fetch(req, tmp_path)
        assert loader.await_count == 1
        row.update(audiodownload_allowed=True, duration=120)
        with pytest.raises(MediaError, match="Тривалість"):
            await adapter.fetch(req, tmp_path)


async def test_collection_checkpoints_do_not_repeat_delivered_or_unknown_positions(tmp_path):
    st = await Store.open(tmp_path / "db")
    try:
        a = Subscriber(5, 1, 22)
        j = await st.enqueue(
            Request("youtube", "https://www.youtube.com/playlist?list=PL01", "playlist_mp3"), a
        )
        await st.claim(())
        assert await st.next_delivery(j.id) == a
        await collections.fill(st, a, [(n, "abcdefghijk") for n in range(1, 5)])
        await collections.set_state(st, a, 1, "done")
        await collections.set_state(st, a, 2, "sending")
        await collections.set_state(st, a, 3, "failed")
        await st.recover()
        assert await st.claim(()) == j and await st.next_delivery(j.id) == a
        assert await collections.mark(st, a, "pause")
        assert not await collections.mark(st, Subscriber(5, 7, 22), "resume")
        assert await st.next_delivery(j.id) is None
        assert await collections.mark(st, a, "retry")
        assert [r["state"] for r in await st.rows("SELECT state FROM collection_items ORDER BY pos")] == [
            "done",
            "uncertain",
            "pending",
            "pending",
        ]
        assert await st.claim(()) == j
    finally:
        await st.close()


async def test_listing_keeps_order_and_rejects_out_of_window(tmp_path, monkeypatch):
    req = Request(
        "youtube", "https://music.youtube.com/playlist?list=PL01", "playlist_mp3", range_start=2, range_end=3
    )
    fixture = AsyncMock(
        return_value=b'{"playlist_index":3,"id":"abcdefghijk"}\n{"playlist_index":2,"id":null}'
    )
    monkeypatch.setattr(collections, "run", fixture)
    assert await collections.entries(req, tmp_path, MIB) == [(2, None), (3, "abcdefghijk")]
    assert fixture.await_args is not None
    assert fixture.await_args.args[-1] == req.source
    fixture.return_value = b'{"playlist_index":4,"id":"abcdefghijk"}'
    with pytest.raises(MediaError):
        await collections.entries(req, tmp_path, MIB)


async def test_personal_auto_is_separate_from_other_users_platforms_and_group(tmp_path):
    st = await Store.open(tmp_path / "db")
    try:
        assert await st.toggle_user_auto(11, "youtube")
        assert await st.user_auto(11, "youtube")
        assert not await st.user_auto(11, "tiktok") and not await st.user_auto(22, "youtube")
        assert not await st.auto_enabled(-11)
        assert not await st.toggle_user_auto(11, "youtube")
    finally:
        await st.close()


async def test_tgs_accepts_vector_file_and_rejects_oversized_or_raster(tmp_path):
    body = {
        "v": "5.7.1",
        "fr": 60,
        "w": 512,
        "h": 512,
        "ip": 0,
        "op": 180,
        "layers": [{"ty": 4, "shapes": []}],
    }
    f = tmp_path / "vector"
    f.write_bytes(gzip.compress(json.dumps(body).encode()))
    result = await convert(f, "tgs", MIB)
    assert result.files[0].path.read_bytes() == f.read_bytes() and result.files[0].kind == "sticker"
    for content in (b"not gzip", gzip.compress(b" " * (2 * MIB + 1))):
        f.write_bytes(content)
        with pytest.raises(MediaError):
            await convert(f, "tgs", MIB)


async def test_board_uses_stable_pin_and_media_position(tmp_path, monkeypatch):
    req = Request(
        "pinterest", "https://www.pinterest.com/test/board/section", "board", range_start=2, range_end=3
    )
    fixture = AsyncMock(return_value=b"12:1\n12:2\n18:1\n12:2\n")
    monkeypatch.setattr(collections, "run", fixture)
    assert await collections.entries(req, tmp_path, MIB) == [(2, "12:2"), (3, "18:1")]
    fixture.return_value = b"wrong row"
    with pytest.raises(MediaError):
        await collections.entries(req, tmp_path, MIB)


async def test_owner_media_requires_private_admin_scope_and_correct_meta_identity(tmp_path, monkeypatch):
    from dataclasses import replace

    from mysaver import social_api

    async with aiohttp.ClientSession() as session:
        fetcher = Fetcher(session, session, "")
        config = replace(
            cfg(tmp_path),
            admins=frozenset({12}),
            instagram_owner="test",
            instagram_token="test",
            instagram_graph_version="v24.0",
        )
        adapter = social_api.InstagramOwner(config, fetcher)
        req = Request("instagram", "https://www.instagram.com/stories/test/123", "story")
        assert adapter.supports(req)
        assert not adapter.supports(replace(req, source="https://www.instagram.com/stories/highlights/123"))
        assert not adapter.supports(replace(req, source="https://www.instagram.com/stories/other/123"))
        api = AsyncMock()
        monkeypatch.setattr(social_api, "read_api", api)
        with pytest.raises(MediaError):
            await adapter.fetch(req, tmp_path)
        api.assert_not_called()
        api.return_value = {"user_id": "123", "username": "other"}
        with pytest.raises(MediaError):
            await adapter.fetch(replace(req, scope="instagram-owner:12"), tmp_path)
        image = tmp_path / "image.jpg"
        image.write_bytes(b"owner fixture")
        file = AsyncMock(return_value=Artifact(image))
        monkeypatch.setattr(fetcher, "file", file)
        api.side_effect = [
            {"user_id": "123", "username": "test"},
            {
                "data": [
                    {"id": "99", "media_url": "https://fixture.invalid/incorrect"},
                    {"id": "123", "media_url": "https://fixture.invalid/correct"},
                ]
            },
        ]
        assert (await adapter.fetch(replace(req, scope="instagram-owner:12"), tmp_path)).files[
            0
        ].path == image
        assert file.await_args is not None and file.await_args.args[0].endswith("/correct")


async def test_quality_menu_uses_unique_unprotected_heights_from_this_video(tmp_path, monkeypatch):
    metadata = {
        "title": "Fixture",
        "description": "Own video",
        "formats": [
            {"height": 240, "vcodec": "h264"},
            {"height": 240, "vcodec": "vp9"},
            {"height": 720, "vcodec": "vp9"},
            {"height": 1080, "vcodec": "h264", "has_drm": True},
            {"height": 999, "vcodec": "none"},
        ],
    }
    monkeypatch.setattr(providers, "run", AsyncMock(return_value=json.dumps(metadata).encode()))
    result = await YtDlp(cfg(tmp_path)).fetch(
        Request("youtube", "https://www.youtube.com/watch?v=abcdefghijk", "detail"), tmp_path
    )
    assert result.quality_heights == (240, 720) and "Own video" in result.text
