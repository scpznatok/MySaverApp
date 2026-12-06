import asyncio
import json
import shutil
import sys
from pathlib import Path

import pytest

from mysaver.media import convert, run, slideshow, workspace
from mysaver.model import Action, MediaError

USE_FFMPEG = pytest.mark.skipif(
    not shutil.which("ffmpeg") or not shutil.which("ffprobe"), reason="FFmpeg required"
)
MIB = 1024**2


async def fixture_video(directory: Path) -> Path:
    source = directory / "input.mp4"
    await run(
        "ffmpeg",
        "-v",
        "error",
        "-f",
        "lavfi",
        "-i",
        "color=navy:s=320x240:d=2",
        "-f",
        "lavfi",
        "-i",
        "sine=frequency=450:duration=2",
        "-c:v",
        "libx264",
        "-c:a",
        "aac",
        "-shortest",
        str(source),
        directory=directory,
        budget=20 * MIB,
    )
    return source


async def probe(path: Path) -> dict:
    data = await run(
        "ffprobe",
        "-v",
        "error",
        "-show_entries",
        "stream=codec_name,width,height:format=duration",
        "-of",
        "json",
        str(path),
        directory=path.parent,
        budget=20 * MIB,
    )
    return json.loads(data)


@USE_FFMPEG
@pytest.mark.parametrize(
    ("action", "codec"),
    [
        ("mp3", "mp3"),
        ("m4a", "aac"),
        ("opus", "opus"),
        ("wav", "pcm_s16le"),
        ("gif", "gif"),
        ("webp", "webp"),
        ("sticker", "webp"),
        ("video_sticker", "vp9"),
        ("trim", "h264"),
    ],
)
async def test_converter_artifacts(tmp_path: Path, action: Action, codec: str):
    source = await fixture_video(tmp_path)
    result = await convert(source, action, 10 * MIB, 0.25, 1.25)
    media = await probe(result.files[0].path)
    assert media["streams"][0]["codec_name"] == codec
    if action in {"sticker", "video_sticker"}:
        assert max(media["streams"][0]["width"], media["streams"][0]["height"]) == 512
        assert len(media["streams"]) == 1
    if action == "video_sticker":
        assert float(media["format"]["duration"]) <= 3
        assert result.files[0].path.stat().st_size <= 256 * 1024
    if action == "trim":
        assert abs(float(media["format"]["duration"]) - 1.0) < 0.12


@USE_FFMPEG
async def test_slideshow_preserves_order_and_produces_sound(tmp_path: Path):
    original = await fixture_video(tmp_path)
    audio = (await convert(original, "mp3", 10 * MIB)).files[0].path
    images = [tmp_path / f"{n}.png" for n in range(2)]
    for image, color in zip(images, ("red", "blue"), strict=True):
        await run(
            "ffmpeg",
            "-v",
            "error",
            "-f",
            "lavfi",
            "-i",
            f"color={color}:s=32x32",
            "-frames:v",
            "1",
            str(image),
            directory=tmp_path,
            budget=20 * MIB,
        )
    with pytest.raises(MediaError, match="Звук"):
        await slideshow(images, None, 10 * MIB)
    result = await slideshow(images, audio, 10 * MIB)
    output = result.files[0].path
    metadata = await probe(output)
    assert [stream["codec_name"] for stream in metadata["streams"]] == ["h264", "aac"]
    for moment, expected_index in (("1", 0), ("4", 2)):
        rgb = await run(
            "ffmpeg",
            "-v",
            "error",
            "-ss",
            moment,
            "-i",
            str(output),
            "-vf",
            "crop=2:2:(iw-2)/2:(ih-2)/2,format=rgb24",
            "-frames:v",
            "1",
            "-f",
            "rawvideo",
            "pipe:1",
            directory=tmp_path,
            budget=20 * MIB,
        )
        assert rgb[expected_index] >= 200


@USE_FFMPEG
async def test_safe_formats_and_workspace_cleanup(tmp_path: Path):
    with pytest.raises(MediaError):
        async with workspace(tmp_path) as directory:
            source = directory / "input"
            source.write_text("ffconcat version 1.0\nfile '/nope.wav'\n")
            await convert(source, "mp3", 10 * MIB)
    assert not await asyncio.to_thread(lambda: list(tmp_path.glob("*")))


async def test_subprocess_timeout(tmp_path: Path):
    with pytest.raises(TimeoutError):
        async with asyncio.timeout(0.25):
            await run(sys.executable, "-c", "import time; time.sleep(10)", directory=tmp_path, budget=MIB)
