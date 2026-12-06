import asyncio
import json
import math
import os
import shutil
import signal
import subprocess
import tempfile
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

from .model import Action, Artifact, Kind, MediaError, Result

DEMUXERS = "mov,matroska,webm,mp3,ogg,wav,flac,aac,avi,mpegts,mp4,gif,image2,png_pipe,jpeg_pipe,webp_pipe"
MEDIA_INPUT = ("-protocol_whitelist", "file,pipe", "-format_whitelist", DEMUXERS)
AUDIO: dict[str, tuple[str, ...]] = {
    "mp3": ("-c:a", "libmp3lame", "-q:a", "2"),
    "m4a": ("-c:a", "aac", "-b:a", "160k"),
    "opus": ("-c:a", "libopus", "-b:a", "112k"),
    "wav": ("-c:a", "pcm_s16le"),
}
MP4 = (
    "-c:v",
    "libx264",
    "-preset",
    "veryfast",
    "-pix_fmt",
    "yuv420p",
    "-c:a",
    "aac",
    "-movflags",
    "+faststart",
)
EVEN = "scale=trunc(iw/2)*2:trunc(ih/2)*2"
STICKER = "scale=512:512:force_original_aspect_ratio=decrease:force_divisible_by=2,setsar=1"


class CommandError(Exception):
    def __init__(self, stderr: str):
        super().__init__("Media process failed")
        self.stderr = stderr


async def read_output(stream: asyncio.StreamReader, limit: int) -> bytes:
    content = bytearray()
    while block := await stream.read(16384):
        content.extend(block)
        if len(content) > limit:
            raise MediaError("output_limit", "Завдання повернуло забагато даних.")
    return bytes(content)


def size_of(directory: Path) -> int:
    total = 0
    for item in directory.rglob("*"):
        try:
            if item.is_file() and not item.is_symlink():
                total += item.stat().st_size
        except FileNotFoundError:
            continue
    return total


async def watch_disk(proc: asyncio.subprocess.Process, directory: Path, budget: int) -> None:
    while proc.returncode is None:
        if await asyncio.to_thread(size_of, directory) > budget:
            raise MediaError("disk_limit", "Медіа перевищує ліміт обробки.")
        try:
            await asyncio.wait_for(proc.wait(), 1)
        except TimeoutError:
            continue


async def stop_process(proc: asyncio.subprocess.Process) -> None:
    if proc.returncode is not None:
        return
    try:
        if os.name == "nt":
            killer = await asyncio.create_subprocess_exec(
                "taskkill",
                "/PID",
                str(proc.pid),
                "/T",
                "/F",
                stdout=asyncio.subprocess.DEVNULL,
                stderr=asyncio.subprocess.DEVNULL,
                creationflags=subprocess.CREATE_NO_WINDOW,
            )
            await killer.wait()
            if proc.returncode is None:
                proc.kill()
        else:
            os.killpg(proc.pid, signal.SIGKILL)
    except ProcessLookupError:
        pass
    await proc.communicate()


async def run(
    *command: str,
    directory: Path,
    budget: int,
    extra_env: tuple[str, ...] = (),
) -> bytes:
    allowed = ("PATH", "PATHEXT", "SYSTEMROOT", "WINDIR", "TEMP", "TMP", "TMPDIR", "HOME", "LANG", "LC_ALL")
    environment = {key: os.environ[key] for key in (*allowed, *extra_env) if key in os.environ}
    environment.update({"PYTHONUTF8": "1", "PYTHONNOUSERSITE": "1"})
    proc = await asyncio.create_subprocess_exec(
        *command,
        cwd=directory,
        stdin=asyncio.subprocess.DEVNULL,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
        start_new_session=os.name != "nt",
        env=environment,
    )
    assert proc.stdout is not None and proc.stderr is not None
    tasks = [
        asyncio.create_task(read_output(proc.stdout, 4 * 1024**2)),
        asyncio.create_task(read_output(proc.stderr, 512 * 1024)),
        asyncio.create_task(watch_disk(proc, directory, budget)),
    ]
    try:
        stdout, stderr, _ = await asyncio.gather(*tasks)
        if await proc.wait():
            raise CommandError(stderr.decode(errors="replace"))
        return stdout if isinstance(stdout, bytes) else b""
    finally:
        for task in tasks:
            if not task.done():
                task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        await stop_process(proc)


@asynccontextmanager
async def workspace(root: Path):
    directory = Path(await asyncio.to_thread(tempfile.mkdtemp, prefix="job-", dir=root))
    try:
        yield directory
    finally:
        await asyncio.to_thread(shutil.rmtree, directory)


async def inspect_media(source: Path, budget: int) -> tuple[bool, bool, float]:
    try:
        output = await run(
            "ffprobe",
            "-v",
            "error",
            *MEDIA_INPUT,
            "-show_entries",
            "stream=codec_type,width,height:format=duration",
            "-of",
            "json",
            str(source),
            directory=source.parent,
            budget=budget,
        )
        info: dict[str, Any] = json.loads(output)
        streams = info.get("streams", [])
        if any(
            stream.get("width", 0) > 8192
            or stream.get("height", 0) > 8192
            or stream.get("width", 0) * stream.get("height", 0) > 40_000_000
            for stream in streams
        ):
            raise MediaError("dimensions", "Зображення завелике для обробки.")
        kinds = {stream["codec_type"] for stream in streams}
        duration = float(info.get("format", {}).get("duration", 0))
        if not math.isfinite(duration):
            raise ValueError
        return "video" in kinds, "audio" in kinds, duration
    except (CommandError, KeyError, ValueError, TypeError) as exc:
        raise MediaError("media_format", "Не вдалося прочитати цей формат медіа.") from exc


async def ffmpeg(directory: Path, budget: int, *args: str) -> None:
    try:
        await run(
            "ffmpeg",
            "-nostdin",
            "-hide_banner",
            "-loglevel",
            "error",
            "-y",
            "-filter_threads",
            "1",
            "-filter_complex_threads",
            "1",
            *args,
            directory=directory,
            budget=budget,
        )
    except CommandError as exc:
        raise MediaError("ffmpeg", "Не вдалося обробити цей файл.") from exc


async def convert(
    source: Path,
    action: Action,
    max_size: int,
    start: float = 0,
    end: float = 0,
) -> Result:
    directory = source.parent
    budget = max_size * 4
    video, audio, duration = await inspect_media(source, budget)
    if not (video or audio):
        raise MediaError("no_stream", "У файлі немає аудіо або відео.")
    if action == "trim" and not (0 <= start < end <= duration + 0.05):
        raise MediaError("trim_range", "Вкажи початок і кінець у межах тривалості файла.")
    if action == "video_sticker" and not (video and duration > 0 and 0 <= start < duration):
        raise MediaError("sticker_input", "Потрібен відеофайл і коректний час початку.")
    initial = (*MEDIA_INPUT, "-threads", "2", "-ss", str(start), "-i", str(source))
    limit = ("-t", str(end - start)) if action == "trim" else ()
    if action in AUDIO or action == "recognize" or (action == "trim" and not video):
        if not audio:
            raise MediaError("no_audio", "У файлі немає аудіодоріжки.")
        suffix = "mp3" if action in {"trim", "recognize"} else action
        output = directory / f"mysaver.{suffix}"
        options = ("-t", "12", "-ac", "1", "-ar", "22050") if action == "recognize" else limit
        await ffmpeg(directory, budget, *initial, *options, "-map", "0:a:0", *AUDIO[suffix], str(output))
        return verified(output, "audio" if suffix in {"mp3", "m4a"} else "document", max_size)
    if not video:
        raise MediaError("no_video", "Для цього формату потрібне відео або зображення.")
    if action == "video_sticker":
        output = directory / "sticker.webm"
        for crf in (32, 42, 51, 60):
            await ffmpeg(
                directory,
                budget,
                *initial,
                "-an",
                "-t",
                "3",
                "-vf",
                f"fps=24,{STICKER}",
                "-threads",
                "2",
                "-c:v",
                "libvpx-vp9",
                "-b:v",
                "0",
                "-crf",
                str(crf),
                "-deadline",
                "good",
                "-cpu-used",
                "4",
                "-pix_fmt",
                "yuva420p",
                str(output),
            )
            if output.stat().st_size <= 256 * 1024:
                return verified(output, "sticker", max_size)
        raise MediaError("sticker_size", "Стікер завеликий. Спробуй простіший фрагмент.")
    if action in {"gif", "webp", "sticker"}:
        output = directory / ("mysaver.gif" if action == "gif" else "mysaver.webp")
        if action == "gif":
            await ffmpeg(
                directory,
                budget,
                *initial,
                "-t",
                "10",
                "-an",
                "-vf",
                "fps=12,scale=480:-2:force_original_aspect_ratio=decrease,"
                "split[a][b];[a]palettegen[p];[b][p]paletteuse",
                str(output),
            )
        else:
            filters = ("-vf", STICKER) if action == "sticker" else ()
            await ffmpeg(
                directory,
                budget,
                *initial,
                "-frames:v",
                "1",
                *filters,
                "-c:v",
                "libwebp",
                "-quality",
                "82",
                str(output),
            )
        files_max = min(max_size, 512 * 1024) if action == "sticker" else max_size
        return verified(output, "sticker" if action == "sticker" else "document", files_max)
    output = directory / "mysaver.mp4"
    await ffmpeg(
        directory,
        budget,
        *initial,
        *limit,
        "-map",
        "0:v:0",
        "-map",
        "0:a:0?",
        "-vf",
        EVEN,
        "-threads",
        "2",
        *MP4,
        str(output),
    )
    return verified(output, "video", max_size)


def verified(path: Path, kind: Kind, max_size: int) -> Result:
    if not path.is_file() or not 0 < path.stat().st_size <= max_size:
        raise MediaError("file_size", "Файл порожній або перевищує ліміт надсилання.")
    return Result((Artifact(path, kind),))


async def slideshow(images: list[Path], audio: Path | None, max_size: int) -> Result:
    if not images:
        raise MediaError("no_images", "У дописі немає доступних фото.")
    if audio is None:
        raise MediaError("no_audio", "Звук цього допису недоступний. Можна зберегти фото окремо.")
    directory = images[0].parent
    budget = max_size * 5
    segments: list[str] = []
    for index, image in enumerate(images):
        segment = f"frame-{index:03d}.mp4"
        await ffmpeg(
            directory,
            budget,
            *MEDIA_INPUT,
            "-threads",
            "2",
            "-i",
            str(image),
            "-vf",
            "scale=720:1280:force_original_aspect_ratio=decrease:force_divisible_by=2,"
            "pad=720:1280:(ow-iw)/2:(oh-ih)/2,setsar=1,tpad=stop_mode=clone:stop_duration=3,fps=25",
            "-t",
            "3",
            "-an",
            "-threads",
            "2",
            *MP4,
            segment,
        )
        segments.append(f"file '{segment}'")
    index_file = directory / "frames.txt"
    await asyncio.to_thread(index_file.write_text, "\n".join(segments), encoding="ascii")
    output = directory / "slides.mp4"
    await ffmpeg(
        directory,
        budget,
        "-f",
        "concat",
        "-safe",
        "1",
        "-i",
        str(index_file),
        "-stream_loop",
        "-1",
        *MEDIA_INPUT,
        "-i",
        str(audio),
        "-map",
        "0:v",
        "-map",
        "1:a:0",
        "-c:v",
        "copy",
        "-c:a",
        "aac",
        "-shortest",
        "-movflags",
        "+faststart",
        str(output),
    )
    return verified(output, "video", max_size)
