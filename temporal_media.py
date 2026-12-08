"""Bounded acquisition and time-aligned observations of actual A/V resources."""

import asyncio
import base64
import hashlib
import json
import math
import re
import subprocess
import wave
from dataclasses import dataclass, field
from html.parser import HTMLParser
from io import BytesIO
from ipaddress import ip_address
from pathlib import Path
from tempfile import TemporaryDirectory
from time import monotonic
from urllib.parse import urljoin, urlsplit
from uuid import NAMESPACE_URL, uuid5

import aiohttp
from PIL import Image, ImageChops, ImageDraw, ImageFont, ImageStat

from .audio_waveform import SAMPLE_RATE, measure_decoded_audio, waveform_unavailable
from .contracts import EvidenceRef, ModelParameters
from .images import (
    PublicImageConnector,
    VISION_PROFILE,
    MessageObservations,
    _crop_image,
    _image_part,
    _image_url,
    _png_bytes,
)
from .media_preanalysis import plan_adaptive_frame_times, probe_video_window
from .media_timeline import build_observation_envelope
from .store import StoreError

ASR_PROFILE = "m2-media-asr-v1"
AUDIO_PROFILE = "m2-media-audio-v1"
VIDEO_PROFILE = "m2-media-video-v1"
MAX_MEDIA_BYTES = 64 * 1024 * 1024
MAX_AUDIO_SECONDS = 20
MAX_VIDEO_CLIP_SECONDS = 20
MAX_VIDEO_CLIP_BYTES = 6 * 1024 * 1024
MAX_FRAMES = 12
OVERVIEW = "描述实际画面、可用字幕或语音及覆盖时间；区分观察和推断。"
MODALITIES = ("frames", "subtitles", "transcript", "audio")
VISUAL_MODES = ("frames", "contact_sheet", "video_clip")
MODALITY_TRACKS = {
    "frames": "video",
    "hard_subtitles": "video",
    "subtitles": "subtitle",
    "transcript": "audio",
    "audio": "audio",
}
MEDIA_TOOL = {
    "type": "function",
    "function": {
        "name": "inspect_media",
        "description": (
            "补看或补听资料中列出的视频和音频。时间单位为秒。按问题选择模态；"
            "要理解动作可以缩小区间并增加帧数，要读硬字幕可裁剪文字区域。"
            "音频一次最多处理20秒；可在后续调用指定下一段。"
        ),
        "parameters": {
            "type": "object",
            "properties": {
                "media_id": {"type": "string"},
                "question": {"type": "string"},
                "start": {"type": "number", "minimum": 0},
                "end": {"type": "number", "exclusiveMinimum": 0},
                "modalities": {
                    "type": "array",
                    "items": {"type": "string", "enum": list(MODALITIES)},
                    "minItems": 1,
                    "uniqueItems": True,
                },
                "frame_count": {"type": "integer", "minimum": 1, "maximum": MAX_FRAMES},
                "crop": {
                    "type": "array",
                    "items": {"type": "integer", "minimum": 0, "maximum": 1000},
                    "minItems": 4,
                    "maxItems": 4,
                    "description": "左、上、右、下，按原图各轴千分比",
                },
            },
            "required": ["media_id", "question"],
            "additionalProperties": False,
        },
    },
}


def observation_tools_allowed(adapter, tools):
    return all(
        tool["function"]["name"]
        in (
            "inspect_media",
            "manage_media_review",
            "observe_bilibili",
            "search_chat_images",
            "web_search",
            "web_open",
            "use_host_llm_tool",
            "use_host_command",
            "qqadmin_recall_message",
        )
        or (
            tool["function"]["name"] == "inspect_image"
            and getattr(adapter, "vision_binding", None) is not None
        )
        for tool in tools
    )


AUDIO_BINDINGS = {ASR_PROFILE: "asr_binding", AUDIO_PROFILE: "audio_binding"}
MEDIA_BINDINGS = {
    VISION_PROFILE: "vision_binding",
    VIDEO_PROFILE: "video_binding",
    **AUDIO_BINDINGS,
}
STALE_CODES = {"STALE_CONTEXT", "SOURCE_DELETED", "SCOPE_DENIED", "STALE_EXECUTOR"}
# FFmpeg receives only an already acquired local file and only self-contained formats.
INPUT_OPTIONS = (
    "-protocol_whitelist",
    "file",
    "-format_whitelist",
    "mov,mp4,m4a,3gp,3g2,mj2,matroska,webm,avi,mpeg,mpegts,flv,ogg,wav,mp3,aac,flac,amr,silk,srt,webvtt",
)
MEDIA_EXTENSIONS = {
    ".mp4": "video",
    ".m4v": "video",
    ".webm": "video",
    ".mov": "video",
    ".mkv": "video",
    ".avi": "video",
    ".ts": "video",
    ".flv": "video",
    ".mp3": "audio",
    ".m4a": "audio",
    ".ogg": "audio",
    ".wav": "audio",
    ".opus": "audio",
    ".aac": "audio",
    ".flac": "audio",
    ".amr": "audio",
}


@dataclass(frozen=True)
class MediaWindow:
    """An acquired fragment with timestamps still on the source time axis."""

    duration: float
    end: float
    original: bytes | None
    tracks: dict


@dataclass
class TemporalInput:
    position: int
    origin: dict
    original: bytes | None = None
    id: str | None = None
    observations: dict = field(default_factory=dict)
    window: MediaWindow | None = None


def store_media(conn, evidence_id, resources):
    conn.executemany(
        "INSERT INTO yy_temporal_media VALUES(?,?,?,?,?,?,?)",
        (
            (
                item.id
                or str(
                    uuid5(
                        NAMESPACE_URL, f"yingying:media:{evidence_id}:{item.position}"
                    )
                ),
                evidence_id,
                item.position,
                json.dumps(item.origin, ensure_ascii=False),
                item.original,
                hashlib.sha256(item.original).hexdigest() if item.original else None,
                json.dumps(item.observations, ensure_ascii=False),
            )
            for item in resources
        ),
    )


async def capture_message_media(components):
    from astrbot.core.utils.media_utils import DownloadFileHTTPError, MediaResolver

    async def capture(position, part):
        kind = "video" if type(part).__name__ == "Video" else "audio"
        original = None
        ref = part.url or part.file or part.path
        if ref:
            try:
                async with asyncio.timeout(20):
                    async with MediaResolver(
                        ref, media_type="video" if kind == "video" else "file"
                    ).as_path() as resolved:
                        with Path(resolved.path).open("rb") as file:
                            original = file.read(MAX_MEDIA_BYTES + 1)
            except (
                DownloadFileHTTPError,
                OSError,
                ValueError,
                aiohttp.ClientError,
                TimeoutError,
            ):
                pass
        if not original or len(original) > MAX_MEDIA_BYTES:
            original = None
        return TemporalInput(
            position, {"kind": "message", "media_type": kind}, original
        )

    return tuple(
        await asyncio.gather(*(capture(pos, part) for pos, part in components))
    )


def _public_url(url):
    parsed = urlsplit(url)
    if (
        parsed.scheme not in {"http", "https"}
        or not parsed.hostname
        or parsed.username is not None
    ):
        return False
    try:
        return ip_address(parsed.hostname).is_global
    except ValueError:
        return True


async def fetch_web_resource(
    url,
    *,
    limit,
    accepted=None,
    headers=None,
    byte_range=None,
    connector_type=PublicImageConnector,
):
    """Read a public HTTP resource and retain its final URL and actual content type."""
    if byte_range is not None:
        start, end = byte_range
        size = end - start + 1
        if not 0 < size <= limit:
            return None
        limit = size
        headers = {
            **(headers or {}),
            "Range": f"bytes={start}-{end}",
            "Accept-Encoding": "identity",
        }
    try:
        async with aiohttp.ClientSession(
            connector=connector_type(),
            timeout=aiohttp.ClientTimeout(total=15),
            trust_env=False,
            headers=headers,
        ) as session:
            for _ in range(6):
                if not _public_url(url) or (
                    byte_range is not None and urlsplit(url).scheme != "https"
                ):
                    return None
                async with session.get(url, allow_redirects=False) as response:
                    if response.status in {301, 302, 303, 307, 308}:
                        location = response.headers.get("Location")
                        if not location:
                            return None
                        url = urljoin(str(response.url), location)
                        continue
                    if byte_range is not None:
                        content_range = re.fullmatch(
                            rf"bytes {start}-{end}/(\d+)",
                            response.headers.get("Content-Range", ""),
                        )
                        if (
                            response.status != 206
                            or not content_range
                            or int(content_range[1]) <= end
                            or response.headers.get("Content-Encoding", "identity")
                            != "identity"
                        ):
                            return None
                    elif response.status != 200:
                        return None
                    if accepted is not None and response.content_type not in accepted:
                        if response.content_type.startswith(("video/", "audio/")):
                            return url, response.content_type, b""
                        return None
                    data = bytearray()
                    async for chunk in response.content.iter_chunked(65536):
                        data.extend(chunk)
                        if len(data) > limit:
                            return None
                    if data and (byte_range is None or len(data) == size):
                        return url, response.content_type, bytes(data)
                    return None
    except (aiohttp.ClientError, OSError, TimeoutError, ValueError):
        return None


def _resolve_reference(base, value):
    if not value:
        return None
    try:
        url = urljoin(base, value)
        return url if _public_url(url) else None
    except ValueError:
        return None


class _PageMedia(HTMLParser):
    def __init__(self, url):
        super().__init__()
        self.url = url
        self.items = []
        self.current = None

    def handle_starttag(self, tag, attrs):
        attrs = dict(attrs)
        src = _resolve_reference(self.url, attrs.get("src"))
        if tag in {"video", "audio"}:
            self.current = {"media_type": tag, "tracks": []}
            self.items.append(self.current)
            if src:
                self.current["url"] = src
        elif self.current is not None and src:
            if tag == "source" and "url" not in self.current:
                self.current["url"] = src
            elif tag == "track" and attrs.get("kind", "subtitles") in {
                "captions",
                "subtitles",
            }:
                self.current["tracks"].append(
                    {"url": src, "language": attrs.get("srclang")}
                )
        elif tag == "a":
            target = _resolve_reference(self.url, attrs.get("href"))
            if target:
                kind = MEDIA_EXTENSIONS.get(Path(urlsplit(target).path).suffix.lower())
                if kind:
                    self.items.append({"url": target, "media_type": kind, "tracks": []})

    def handle_endtag(self, tag):
        if tag in {"video", "audio"}:
            self.current = None


async def discover_web_media(url):
    url = _resolve_reference(url, url)
    if not url:
        return []
    direct = MEDIA_EXTENSIONS.get(Path(urlsplit(url).path).suffix.lower())
    if direct:
        return [{"url": url, "media_type": direct, "tracks": []}]
    page = await fetch_web_resource(
        url, limit=2 * 1024 * 1024, accepted={"text/html", "application/xhtml+xml"}
    )
    if page is None:
        return []
    actual, mime, body = page
    if mime.startswith(("video/", "audio/")):
        return [{"url": actual, "media_type": mime.split("/", 1)[0], "tracks": []}]
    parser = _PageMedia(actual)
    parser.feed(body.decode("utf-8", errors="replace"))
    resources = {}
    for item in parser.items:
        if item.get("url"):
            previous = resources.setdefault(item["url"], item)
            if previous is not item and item["tracks"]:
                previous["tracks"].extend(
                    track for track in item["tracks"] if track not in previous["tracks"]
                )
    return list(resources.values())[:8]


def inspection_args(arguments):
    media_id, question = arguments.get("media_id"), arguments.get("question")
    start, end = arguments.get("start", 0), arguments.get("end")
    frame_count, crop = arguments.get("frame_count", 4), arguments.get("crop")
    modes = arguments.get("modalities", list(MODALITIES))
    if (
        set(arguments)
        - {"media_id", "question", "start", "end", "frame_count", "modalities", "crop"}
        or not isinstance(media_id, str)
        or not isinstance(question, str)
        or not question.strip()
        or len(question) > 4096
        or type(start) not in (int, float)
        or not 0 <= start <= 1_000_000_000
        or (
            end is not None
            and (type(end) not in (int, float) or not start < end <= 1_000_000_000)
        )
        or type(frame_count) is not int
        or not 1 <= frame_count <= MAX_FRAMES
        or not isinstance(modes, list)
        or not modes
        or any(mode not in MODALITIES for mode in modes)
        or (
            crop is not None
            and (
                not isinstance(crop, list)
                or len(crop) != 4
                or any(type(item) is not int or not 0 <= item <= 1000 for item in crop)
                or not (crop[0] < crop[2] and crop[1] < crop[3])
            )
        )
    ):
        return None
    return media_id, {
        "question": question.strip(),
        "start": float(start),
        "end": float(end) if end is not None else None,
        "modalities": [mode for mode in MODALITIES if mode in modes],
        "frame_count": frame_count,
        "crop": crop,
    }


def automatic_args(kind):
    return {
        "question": OVERVIEW,
        "start": 0.0,
        "end": None,
        "modalities": list(MODALITIES if kind == "video" else ("transcript", "audio")),
        "frame_count": 4,
        "crop": None,
        "automatic": True,
    }


def observation_key(options):
    return json.dumps(options, ensure_ascii=False, sort_keys=True)


def _run(executable, *arguments, timeout=8):
    result = subprocess.run(
        (executable, *arguments),
        capture_output=True,
        timeout=timeout,
        check=True,
        creationflags=subprocess.CREATE_NO_WINDOW
        if hasattr(subprocess, "CREATE_NO_WINDOW")
        else 0,
    )
    return result.stdout, result.stderr


async def _decode(operation, *arguments):
    # Keep the input file alive until its worker has closed it, including on Windows.
    worker = asyncio.create_task(asyncio.to_thread(operation, *arguments))
    try:
        return await asyncio.shield(worker)
    except asyncio.CancelledError:
        await asyncio.gather(worker, return_exceptions=True)
        raise


def _timecode(value):
    numbers = value.replace(",", ".").split(":")
    return sum(float(number) * (60**i) for i, number in enumerate(reversed(numbers)))


_SUBTITLE_CUE = re.compile(
    r"(?m)^((?:\d{1,3}:)?\d\d:\d\d[.,]\d{3})\s+-->\s+"
    r"((?:\d{1,3}:)?\d\d:\d\d[.,]\d{3})[^\n]*\n((?:[^\n]+\n?)+)"
)


def _cues(data, start, end):
    text = data.decode("utf-8-sig", errors="replace").replace("\r", "")
    cues = []
    for first, last, line in _SUBTITLE_CUE.findall(text):
        left, right = _timecode(first), _timecode(last)
        if left < end and right > start:
            cues.append({"start": left, "end": right, "text": line.strip()})
    return cues


def _number(data, name, default=None):
    try:
        value = float(data[name])
    except (KeyError, ValueError, TypeError):
        return default
    return value if math.isfinite(value) else default


_LOW_DETAIL_HINT = re.compile(
    r"看不清|模糊|太小|难以辨认|辨认不出|分辨不出|像素过低|分辨率不足|字迹不清",
    re.IGNORECASE,
)


def _pick_overview_frames(frames, count):
    if len(frames) <= count:
        return frames
    if count == 1:
        return [frames[len(frames) // 2]]
    evenly_spaced = max(2, count - 2)
    anchors = {round(i * (len(frames) - 1) / (evenly_spaced - 1)) for i in range(evenly_spaced)}
    differences = []
    previous = None
    for index, (_, data) in enumerate(frames):
        with Image.open(BytesIO(data)) as source:
            thumbnail = source.convert("L").resize((32, 18))
        if previous is not None and index not in anchors:
            change = ImageStat.Stat(ImageChops.difference(previous, thumbnail)).mean[0]
            differences.append((change, index))
        previous = thumbnail
    anchors.update(index for _, index in sorted(differences, reverse=True)[:count - len(anchors)])
    return [frames[index] for index in sorted(anchors)]


def build_contact_sheet(
    raw_frames: list[tuple[float, bytes]],
    *,
    cols: int | None = None,
    cell_width: int = 320,
    cell_height: int = 200,
) -> tuple[bytes, list[dict]]:
    """Compose timestamped FFmpeg frames into a numbered grid PNG via Pillow."""
    if not raw_frames:
        raise ValueError("CONTACT_SHEET_EMPTY")
    n = len(raw_frames)
    grid_cols = cols if cols and cols > 0 else (1 if n <= 1 else (2 if n <= 4 else 3))
    grid_rows = math.ceil(n / grid_cols)
    header_h = 22
    canvas = Image.new(
        "RGB", (grid_cols * cell_width, grid_rows * cell_height), (24, 24, 28)
    )
    draw = ImageDraw.Draw(canvas)
    font = ImageFont.load_default()
    cells: list[dict] = []
    for idx, (pts_s, png_bytes) in enumerate(raw_frames):
        row_idx, col_idx = divmod(idx, grid_cols)
        x0 = col_idx * cell_width
        y0 = row_idx * cell_height
        draw.rectangle(
            [x0, y0, x0 + cell_width - 1, y0 + header_h - 1],
            fill=(16, 16, 20),
        )
        draw.text(
            (x0 + 6, y0 + 4),
            f"#{idx + 1} {pts_s:.3f}s",
            fill=(245, 245, 245),
            font=font,
        )
        with Image.open(BytesIO(png_bytes)) as src:
            frame_img = src.convert("RGB")
            max_w = max(16, cell_width - 4)
            max_h = max(16, cell_height - header_h - 4)
            frame_img.thumbnail((max_w, max_h), Image.Resampling.LANCZOS)
            px = x0 + (cell_width - frame_img.width) // 2
            py = y0 + header_h + (cell_height - header_h - frame_img.height) // 2
            canvas.paste(frame_img, (px, py))
        cells.append(
            {
                "cell": idx + 1,
                "row": row_idx,
                "col": col_idx,
                "pts_ms": round(pts_s * 1000),
                "pts_s": round(pts_s, 3),
            }
        )
    out = BytesIO()
    canvas.save(out, format="PNG")
    return out.getvalue(), cells


class FFmpeg:
    def __init__(self, ffmpeg, ffprobe):
        self.ffmpeg, self.ffprobe = ffmpeg, ffprobe

    def _transform(self, path, *output, seek=(), timeout=8):
        return _run(
            self.ffmpeg,
            "-hide_banner",
            "-nostdin",
            "-threads",
            "1",
            "-filter_threads",
            "1",
            *INPUT_OPTIONS,
            *seek,
            "-i",
            str(path),
            *output,
            timeout=timeout,
        )

    async def mux_fragments(self, fragments):
        """Package local fragments without rebasing either track's timestamps."""
        with TemporaryDirectory(prefix="yingying-dash-") as directory:
            inputs, maps = [], []
            for index, (kind, data) in enumerate(fragments.items()):
                path = Path(directory, kind + ".mp4")
                path.write_bytes(data)
                inputs.extend((*INPUT_OPTIONS, "-i", str(path)))
                maps.extend(("-map", f"{index}:{kind[0]}:0"))
            output = Path(directory, "window.mkv")
            await _decode(
                _run,
                self.ffmpeg,
                "-v",
                "error",
                "-nostdin",
                "-copyts",
                *inputs,
                *maps,
                "-c",
                "copy",
                "-avoid_negative_ts",
                "disabled",
                str(output),
            )
            with output.open("rb") as file:
                data = file.read(MAX_MEDIA_BYTES + 1)
            if 0 < len(data) <= MAX_MEDIA_BYTES:
                return data
            raise ValueError("Invalid fragment output size")

    def probe(self, path):
        raw, _ = _run(
            self.ffprobe,
            "-v",
            "error",
            *INPUT_OPTIONS,
            "-show_entries",
            "format=duration,start_time:stream=index,codec_type,start_time,duration,time_base:stream_tags=language:stream_disposition=attached_pic",
            "-of",
            "json",
            str(path),
        )
        value = json.loads(raw)
        streams = value.get("streams", [])
        tracks = {"video": [], "audio": [], "subtitle": []}
        for stream in streams:
            category = stream.get("codec_type")
            if category in tracks and not stream.get("disposition", {}).get(
                "attached_pic"
            ):
                tracks[category].append(stream)
        metadata = value.get("format", {})
        start_time = _number(metadata, "start_time", 0.0)
        duration = _number(metadata, "duration")
        if (
            duration is None
            or duration <= 0
            or not (tracks["video"] or tracks["audio"])
        ):
            raise ValueError("No timed audiovisual stream")
        return start_time, duration, tracks

    def _sample_frames_at(self, path, stream, start_time, start, end, candidates, crop):
        frames = {}
        expires = monotonic() + max(8.0, len(candidates) * 1.5)
        for candidate in candidates:
            remaining = expires - monotonic()
            if remaining <= 0:
                break
            try:
                data, log = self._transform(
                    path,
                    "-map",
                    f"0:{stream['index']}",
                    "-vf",
                    "scale=960:960:force_original_aspect_ratio=decrease,showinfo",
                    "-frames:v",
                    "1",
                    "-c:v",
                    "png",
                    "-threads",
                    "1",
                    "-f",
                    "image2pipe",
                    "pipe:1",
                    seek=("-ss", f"{candidate:.6f}", "-copyts"),
                    timeout=remaining,
                )
            except (subprocess.SubprocessError, OSError):
                continue
            match = re.search(
                rb"pts_time:\s*(-?[0-9]+(?:\.[0-9]+)?(?:e[+-]?[0-9]+)?)", log
            )
            if data and match:
                timestamp = round(float(match[1]) - start_time, 6)
                if start - 0.000001 <= timestamp < end:
                    if crop is not None:
                        with Image.open(BytesIO(data)) as img:
                            data = _png_bytes(_crop_image(img, crop))
                    frames[timestamp] = data
        return sorted(frames.items())

    def raw_frames_at(self, path, stream, start_time, start, end, timestamps, crop):
        candidates = [float(start_time) + float(ts) for ts in timestamps]
        return self._sample_frames_at(
            path, stream, start_time, start, end, candidates, crop
        )

    def raw_frames(self, path, stream, start_time, start, end, count, crop):
        # The requested positions sample the interval; showinfo supplies actual PTS.
        candidates = [
            start + (end - start) * i / max(1, count) for i in range(count)
        ]
        return self._sample_frames_at(
            path, stream, start_time, start, end, candidates, crop
        )

    def frames(self, path, stream, start_time, start, end, count, crop):
        return [
            (timestamp, _image_url("image/png", data))
            for timestamp, data in self.raw_frames(
                path, stream, start_time, start, end, count, crop
            )
        ]

    def video_clip(
        self,
        path,
        video_stream,
        audio_streams,
        start_time,
        start,
        end,
        include_audio=False,
        max_bytes=MAX_VIDEO_CLIP_BYTES,
    ):
        """Transcode a bounded low-bitrate MP4 segment on the source timeline."""
        right = min(end, start + MAX_VIDEO_CLIP_SECONDS)
        if right <= start:
            return None
        audio_included = bool(include_audio and audio_streams)
        with TemporaryDirectory(prefix="yingying-vclip-") as directory:
            out_path = Path(directory, "clip.mp4")
            args = [
                "-map",
                f"0:{video_stream['index']}",
            ]
            if audio_included:
                args.extend(("-map", f"0:{audio_streams[0]['index']}"))
            args.extend(
                (
                    "-t",
                    f"{right - start:.6f}",
                    "-vf",
                    "scale=480:480:force_original_aspect_ratio=decrease,pad=ceil(iw/2)*2:ceil(ih/2)*2,fps=2",
                    "-c:v",
                    "libx264",
                    "-preset",
                    "ultrafast",
                    "-crf",
                    "30",
                    "-pix_fmt",
                    "yuv420p",
                )
            )
            if audio_included:
                args.extend(("-c:a", "aac", "-ac", "1", "-ar", "16000", "-b:a", "32k"))
            else:
                args.append("-an")
            args.extend(("-movflags", "+faststart", "-f", "mp4", str(out_path)))
            self._transform(
                path,
                *args,
                seek=("-ss", f"{start:.6f}"),
                timeout=15,
            )
            if not out_path.is_file():
                return None
            data = out_path.read_bytes()
            if not 0 < len(data) <= max_bytes:
                return None
            return data, [round(start, 6), round(right, 6)], audio_included

    def wav(self, path, stream, start_time, start, end):
        left = max(start, _number(stream, "start_time", start_time) - start_time)
        right = min(end, left + MAX_AUDIO_SECONDS)
        if right <= left:
            return None
        data, _ = self._transform(
            path,
            "-map",
            f"0:{stream['index']}",
            "-t",
            f"{right - left:.6f}",
            "-vn",
            "-af",
            f"atrim=end={right - left:.6f},aresample=16000:async=1:first_pts=0",
            "-ac",
            "1",
            "-c:a",
            "pcm_s16le",
            "-f",
            "s16le",
            "pipe:1",
            seek=("-ss", f"{left:.6f}"),
        )
        if not data:
            return None
        output = BytesIO()
        with wave.open(output, "wb") as sound:
            sound.setparams((1, 2, 16000, 0, "NONE", "not compressed"))
            sound.writeframes(data)
        return output.getvalue(), [round(left, 6), round(left + len(data) / 32000, 6)]

    def wav_with_waveform(
        self, path, stream, start_time, start, end, timeline_offset, requested,
        make_model_audio,
    ):
        right = min(end, start + MAX_AUDIO_SECONDS)
        data, log = self._transform(
            path,
            "-map",
            f"0:{stream['index']}",
            "-vn",
            "-af",
            f"aresample={SAMPLE_RATE}:osf=s16,"
            f"atrim=start={start_time + start:.6f}:end={start_time + right:.6f},"
            "ashowinfo",
            "-c:a",
            "pcm_s16le",
            "-f",
            "s16le",
            "pipe:1",
            seek=("-ss", f"{max(start - 0.25, 0):.6f}", "-copyts"),
        )
        return measure_decoded_audio(
            data,
            log,
            stream=stream,
            pts_offset=timeline_offset - start_time,
            requested=requested,
            analysis=(start + timeline_offset, right + timeline_offset),
            make_model_audio=make_model_audio,
        )

    def subtitle_cues(self, path, stream, start, end):
        data, _ = self._transform(
            path,
            "-map",
            f"0:{stream['index']}",
            "-t",
            f"{end:.6f}",
            "-f",
            "webvtt",
            "pipe:1",
        )
        return _cues(data, start, end)


def _build_media_timeline(
    *,
    options: dict,
    duration: float,
    start: float,
    end: float,
    timeline_offset: float,
    tracks: dict,
    item,
    window,
    results: dict,
) -> dict:
    """Build integer-ms timeline metadata separating planned, decoded, input, result, and uncertainty."""
    dur_ms = (
        round(duration * 1000)
        if isinstance(duration, (int, float)) and math.isfinite(duration) and duration > 0
        else None
    )
    planned_end = options["end"] if options.get("end") is not None else duration
    planned_ms = [round(options["start"] * 1000), round(planned_end * 1000)]
    decoded_ms = [
        round((start + timeline_offset) * 1000),
        round((end + timeline_offset) * 1000),
    ]
    track_states = {
        "video": (
            "applicable"
            if tracks.get("video")
            else (
                "unknown"
                if window and window.tracks.get("video") == "unreadable"
                else "not_applicable"
            )
        ),
        "audio": (
            "applicable"
            if tracks.get("audio")
            else (
                "unknown"
                if window and window.tracks.get("audio") == "unreadable"
                else "not_applicable"
            )
        ),
        "subtitle": (
            "applicable"
            if (tracks.get("subtitle") or item.origin.get("tracks"))
            else "not_applicable"
        ),
    }
    modality_envelopes = {}
    for mode, detail in results.items():
        status = detail.get("status", "unknown")
        reasons: list[str] = []
        if mode in ("frames", "hard_subtitles"):
            frame_times_ms = [round(t * 1000) for t in detail.get("frame_times") or ()]
            if len(frame_times_ms) >= 2:
                max_gap_ms = max(
                    b - a for a, b in zip(frame_times_ms, frame_times_ms[1:])
                )
            elif len(frame_times_ms) == 1:
                max_gap_ms = max(0, decoded_ms[1] - decoded_ms[0])
            else:
                max_gap_ms = None
            mod_decoded = (
                decoded_ms if (status == "observed" or frame_times_ms) else None
            )
            model_input = {
                "visual_mode": detail.get("visual_mode") or "frames",
                "frame_times_ms": frame_times_ms,
                "max_frame_gap_ms": max_gap_ms,
                "crop": detail.get("crop"),
            }
            if detail.get("grid_cells"):
                model_input["grid_cells"] = detail["grid_cells"]
            if detail.get("clip_range"):
                clip_s = detail["clip_range"]
                model_input["clip_range_ms"] = [round(clip_s[0] * 1000), round(clip_s[1] * 1000)]
                model_input["audio_included"] = bool(detail.get("audio_included"))
                model_input["clip_bytes"] = detail.get("clip_bytes")
            if detail.get("unsampled_between_frames"):
                reasons.append("unsampled_between_frames")
            if status != "observed":
                reasons.append(status)
            uncertain = True
        elif mode in ("transcript", "audio"):
            clip_s = detail.get("clip_range")
            clip_ms = (
                [round(clip_s[0] * 1000), round(clip_s[1] * 1000)]
                if isinstance(clip_s, (list, tuple)) and len(clip_s) == 2
                else None
            )
            mod_decoded = clip_ms
            model_input = {
                "clip_range_ms": clip_ms,
                "padding_silence_separate": True,
            }
            waveform = detail.get("waveform") or {}
            source_ranges = detail.get("source_sample_ranges_ms", waveform.get("coverage_ranges_ms"))
            padding_ranges = detail.get("padding_ranges_ms", waveform.get("padding_ranges_ms"))
            if source_ranges is not None:
                model_input["source_sample_ranges_ms"] = source_ranges
                model_input["padding_ranges_ms"] = padding_ranges
                mod_decoded = [source_ranges[0][0], source_ranges[-1][1]] if source_ranges else None
            if waveform:
                model_input["waveform_status"] = waveform["status"]
                if waveform["unmeasured_ranges_ms"]:
                    reasons.append("unmeasured_source_samples")
            if detail.get("timestamp_gaps") or padding_ranges:
                reasons.append("silence_padding_not_source_silence")
            if status != "observed":
                reasons.append(status)
            uncertain = status != "observed"
        else:
            searched_s = detail.get("searched_range")
            mod_decoded = (
                [round(searched_s[0] * 1000), round(searched_s[1] * 1000)]
                if isinstance(searched_s, (list, tuple)) and len(searched_s) == 2
                else None
            )
            cues_count = sum(
                len(tr.get("cues") or ()) for tr in detail.get("tracks") or ()
            )
            model_input = {"cues_count": cues_count}
            if status != "observed":
                reasons.append(status)
            uncertain = status != "observed"

        modality_envelopes[mode] = build_observation_envelope(
            planned_range_ms=planned_ms,
            decoded_range_ms=mod_decoded,
            model_input=model_input,
            model_result={
                "status": status,
                "valid": status == "observed",
                "provider_id": detail.get("provider_id"),
                "model": detail.get("model"),
                "observed_at": detail.get("observed_at"),
            },
            uncertainty={"uncertain": uncertain, "reasons": reasons},
        )
    return {
        "duration_ms": dur_ms,
        "planned_range_ms": planned_ms,
        "decoded_range_ms": decoded_ms,
        "timeline_offset_ms": round(timeline_offset * 1000),
        "tracks": track_states,
        "modalities": modality_envelopes,
    }


class TemporalMedia(MessageObservations):
    """The same root-evidence lifecycle as pictures, with timestamped observations."""

    table = "yy_temporal_media"

    def __init__(self, runtime):
        super().__init__(runtime)
        profile = runtime.release_profile
        self.decoder = (
            FFmpeg(profile.ffmpeg_path, profile.ffprobe_path)
            if profile and profile.ffmpeg_path
            else None
        )

    @property
    def visual_binding(self):
        return getattr(self.runtime.gateway.adapter, "vision_binding", None)

    @property
    def video_binding(self):
        return getattr(self.runtime.gateway.adapter, "video_binding", None)

    async def _model(self, request, identity, options, profile, parts, check):
        binding = getattr(self.runtime.gateway.adapter, MEDIA_BINDINGS[profile], None)
        if binding is None:
            return {"status": "model_unavailable"}
        deadline = request.deadline - 10000
        if self.runtime.clock() >= deadline:
            return {"status": "time_unavailable"}
        packet = request.packet.model_copy(
            update={
                "messages": ({"role": "user", "content": parts},),
                "tools": (),
                "token_estimate": sum(
                    self.runtime.context.count_tokens(p["text"])
                    if p["type"] == "text"
                    else 1024
                    for p in parts
                ),
                "token_breakdown": {},
            }
        )
        key_options = {
            key: value
            for key, value in options.items()
            if key not in ("model_timeout_s", "parallel_modalities")
        }
        key = hashlib.sha256(observation_key([identity, key_options]).encode()).hexdigest()[:40]
        try:
            async with asyncio.timeout(options.get("model_timeout_s")):
                result = await self.runtime.gateway.invoke(
                    request.model_copy(
                        update={
                            "command_id": f"{profile}:{request.root_task}:{key}",
                            "provider_id": binding.provider_id,
                            "model": binding.model,
                            "profile": profile,
                            "deadline": deadline,
                            "parameters": ModelParameters(),
                            "output_cap": None
                            if self.runtime.token_limits_disabled
                            else 1024,
                            "packet": packet,
                        }
                    ),
                    admission_check=check,
                )
        except TimeoutError:
            if check:
                check()
            return {
                "status": "model_timeout"
                if options.get("model_timeout_s") is not None
                else "model_failed"
            }
        except (StoreError, aiohttp.ClientError) as error:
            if isinstance(error, StoreError) and error.code in STALE_CODES:
                raise
            if check:
                check()
            return {"status": "model_failed"}
        if check:
            check()
        if not result.content.strip():
            return {"status": "model_failed"}
        returned = self.repo.connection.execute(
            "SELECT model_returned FROM yy_model_calls WHERE id=?", (result.call_id,)
        ).fetchone()[0]
        return {
            "status": "observed",
            "observation": result.content,
            "provider_id": binding.provider_id,
            "model": returned or binding.model,
            "observed_at": self.runtime.clock(),
        }

    async def observe_media(self, request, *, item, options, admission_check, checkpoint=None):
        if admission_check:
            admission_check()
        window = item.window
        original = window.original if window else item.original
        def unavailable(status, audio_status="unreadable"):
            result = {"status": status}
            if options.get("audio_waveform") and "audio" in options["modalities"]:
                result["modalities"] = {"audio": {
                    "status": audio_status,
                    "waveform": waveform_unavailable(audio_status, options["start"], options["end"]),
                }}
            return result

        if self.decoder is None and (original or window):
            return unavailable("ffmpeg_unavailable")
        if not original:
            if not window:
                return unavailable("media_unavailable")
            if options["start"] >= window.end:
                return {**unavailable("range_unavailable", "no_samples"), "duration": window.duration}
            unreadable = "unreadable" in window.tracks.values()
            results = {
                mode: {"status": window.tracks.get(MODALITY_TRACKS[mode], "no_track")}
                for mode in options["modalities"]
            }
            if options.get("audio_waveform") and "audio" in results:
                audio_status = "unreadable" if window.tracks.get("audio") == "unreadable" else "no_track"
                results["audio"]["waveform"] = waveform_unavailable(
                    audio_status, options["start"], options["end"]
                )
            return {
                "status": "media_unreadable" if unreadable else "no_observation",
                "duration": window.duration,
                "requested_range": [options["start"], options["end"]],
                "modalities": results,
            }
        decoder = self.decoder
        with TemporaryDirectory(prefix="yingying-media-") as directory:
            # All subprocesses run against the same acquired bytes and leave no cache on disk.
            path = Path(directory, "resource")
            path.write_bytes(original)
            try:
                start_time, duration, tracks = await _decode(decoder.probe, path)
            except FileNotFoundError:
                return unavailable("ffmpeg_unavailable")
            except (subprocess.SubprocessError, OSError, ValueError):
                planned_end_ms = (
                    round(options["end"] * 1000)
                    if options.get("end") is not None
                    else None
                )
                return {
                    **unavailable("media_unreadable"),
                    "timeline": {
                        "duration_ms": None,
                        "planned_range_ms": (
                            [round(options["start"] * 1000), planned_end_ms]
                            if planned_end_ms is not None
                            else None
                        ),
                        "decoded_range_ms": None,
                        "timeline_offset_ms": 0,
                        "tracks": {
                            "video": "unknown",
                            "audio": "unknown",
                            "subtitle": "unknown",
                        },
                        "modalities": {},
                    },
                }
            timeline_offset = start_time if window else 0
            start = max(options["start"] - timeline_offset, 0)
            if window:
                duration = window.duration
                end = min(options["end"] or window.end, window.end) - timeline_offset
            else:
                end = min(options["end"] or duration, duration)
            if start >= end:
                return {**unavailable("range_unavailable", "no_samples"), "duration": duration}
            results = {}
            modes = options["modalities"]

            def observation():
                observed = any(result["status"] == "observed" for result in results.values())
                measured = results.get("audio", {}).get("waveform", {}).get("status") == "measured"
                return {
                    "status": "observed" if observed or measured else "no_observation",
                    "processor": "FFmpeg",
                    "question": options["question"],
                    "duration": duration,
                    "requested_range": [options["start"], options["end"]],
                    "inspection_window": [round(start + timeline_offset, 6), round(end + timeline_offset, 6)],
                    "modalities": dict(results),
                    "timeline": _build_media_timeline(
                        options=options,
                        duration=duration,
                        start=start,
                        end=end,
                        timeline_offset=timeline_offset,
                        tracks=tracks,
                        item=item,
                        window=window,
                        results=results,
                    ),
                }

            def report(updates):
                if admission_check:
                    admission_check()
                results.update(updates)
                if checkpoint is not None:
                    checkpoint(observation())

            async def read_subtitles():
                report({"subtitles": await self._subtitles(
                    decoder, path, item, tracks["subtitle"], start, end
                )})

            async def read_frames(mode, frame_options):
                if tracks["video"]:
                    if mode == "frames" and frame_options.get("visual_mode") == "video_clip":
                        result = await self._video_clip(
                            request,
                            item.id,
                            frame_options,
                            decoder,
                            path,
                            tracks["video"][0],
                            tracks["audio"],
                            start_time,
                            start,
                            end,
                            admission_check,
                            timeline_offset=timeline_offset,
                        )
                    else:
                        result = await self._frames(
                            request,
                            item.id,
                            frame_options,
                            decoder,
                            path,
                            tracks["video"][0],
                            start_time,
                            start,
                            end,
                            admission_check,
                            timeline_offset=timeline_offset,
                        )
                else:
                    result = {"status": window.tracks.get("video", "no_track") if window else "no_track"}
                report({mode: result})

            async def read_audio():
                audio_modes = [mode for mode in modes if mode in {"transcript", "audio"}]
                if (
                    (options.get("automatic") or options.get("overview_scan"))
                    and results.get("subtitles", {}).get("status") == "observed"
                ):
                    # For an initial overview, timed dialogue can stand on its own.
                    if "transcript" in audio_modes:
                        audio_modes.remove("transcript")
                        report({"transcript": {"status": "not_requested_for_overview"}})
                if audio_modes:
                    report(await self._audio(
                        request, item.id, options, decoder, path, tracks["audio"],
                        start_time, start, end, audio_modes, admission_check,
                        timeline_offset=timeline_offset,
                        missing_track=window.tracks.get("audio", "no_track") if window else "no_track",
                        checkpoint=report if checkpoint is not None else None,
                    ))

            parallel = bool(
                options.get("parallel_modalities", "model_timeout_s" in options)
            )
            if parallel:
                operations = []
                if "subtitles" in modes:
                    if options.get("overview_scan"):
                        await read_subtitles()
                    else:
                        operations.append(read_subtitles())
                if "frames" in modes:
                    operations.append(read_frames("frames", options))
                if "hard_subtitles" in modes:
                    operations.append(read_frames("hard_subtitles", {
                        **options,
                        "visual_mode": "frames",
                        "frame_count": min(options["frame_count"], 6),
                        "crop": options.get("hard_subtitle_crop") or options.get("crop"),
                        "question": "只提取裁剪区域内实际可见的硬字幕或屏幕文字；无文字时明确说明。",
                    }))
                if "audio" in modes or "transcript" in modes:
                    operations.append(read_audio())
                tasks = [asyncio.create_task(operation) for operation in operations]
                try:
                    await asyncio.gather(*tasks)
                finally:
                    # FFmpeg workers must stop before the shared input file is removed.
                    for task in tasks:
                        if not task.done():
                            task.cancel()
                    await asyncio.gather(*tasks, return_exceptions=True)
            else:
                if "subtitles" in modes:
                    await read_subtitles()
                if "frames" in modes:
                    await read_frames("frames", options)
                if "hard_subtitles" in modes:
                    await read_frames("hard_subtitles", {
                        **options,
                        "visual_mode": "frames",
                        "frame_count": min(options["frame_count"], 6),
                        "crop": options.get("hard_subtitle_crop") or options.get("crop"),
                        "question": "只提取裁剪区域内实际可见的硬字幕或屏幕文字；无文字时明确说明。",
                    })
                await read_audio()
            if admission_check:
                admission_check()
            return observation()

    async def _subtitles(self, decoder, path, item, streams, start, end):
        # Limit returned text by time window while keeping original cue boundaries.
        limit = min(end, start + 120)
        output = []
        for stream in streams:
            origin = {
                "kind": "embedded_subtitle",
                "stream": stream["index"],
                "language": stream.get("tags", {}).get("language"),
            }
            try:
                cues = await _decode(decoder.subtitle_cues, path, stream, start, limit)
            except (subprocess.SubprocessError, OSError):
                output.append({"origin": origin, "status": "unreadable"})
            else:
                output.append({"origin": origin, "status": "read", "cues": cues})
        for track in item.origin.get("tracks", []):
            fetched = await fetch_web_resource(track["url"], limit=512 * 1024)
            origin = {"kind": "web_subtitle", **track}
            if fetched is None:
                output.append({"origin": origin, "status": "unreadable"})
            else:
                origin["resolved_url"] = fetched[0]
                data = fetched[2]
                status = (
                    "read"
                    if b"-->" in data or data.lstrip().startswith(b"WEBVTT")
                    else "unreadable"
                )
                output.append(
                    {
                        "origin": origin,
                        "status": status,
                        "cues": _cues(data, start, limit),
                    }
                )
        if not output:
            return {"status": "no_track"}
        observed = any(track.get("cues") for track in output)
        return {
            "status": "observed"
            if observed
            else (
                "no_cues"
                if any(track["status"] == "read" for track in output)
                else "unreadable"
            ),
            "searched_range": [start, limit],
            "next_start": limit if limit < end else None,
            "tracks": output,
        }

    async def _frames(
        self,
        request,
        identity,
        options,
        decoder,
        path,
        stream,
        offset,
        start,
        end,
        check,
        *,
        timeline_offset=0,
    ):
        if self.visual_binding is None:
            return {"status": "model_unavailable"}
        visual_mode = options.get("visual_mode") or "frames"
        preanalysis_info: dict | None = None
        planned_timestamps: list[float] | None = None
        target_frame_count = MAX_FRAMES if (visual_mode == "contact_sheet" and options.get("overview_scan")) else options["frame_count"]
        if options.get("adaptive_preanalysis") and options.get("crop") is None:
            try:
                pre = await _decode(
                    probe_video_window,
                    decoder.ffmpeg,
                    path,
                    stream["index"],
                    offset,
                    start,
                    end,
                )
            except (OSError, ValueError):
                pre = {"status": "unavailable"}
            plan = plan_adaptive_frame_times(
                start, end, max_frames=target_frame_count, analysis=pre
            )
            preanalysis_info = {
                "strategy": plan["strategy"],
                "is_mostly_frozen": bool(pre.get("is_mostly_frozen")),
                "cut_count": len(pre.get("cuts") or ()),
                "freeze_count": len(pre.get("freezes") or ()),
                "saved_frames": int(plan.get("saved_frames") or 0),
            }
            if plan["strategy"] != "uniform" and plan.get("timestamps"):
                planned_timestamps = plan["timestamps"]

        if visual_mode == "contact_sheet":
            overview = options.get("overview_scan")
            try:
                if planned_timestamps is not None:
                    raw_frames = await _decode(
                        decoder.raw_frames_at,
                        path,
                        stream,
                        offset,
                        start,
                        end,
                        planned_timestamps,
                        options["crop"],
                    )
                else:
                    raw_frames = []
                if not raw_frames:
                    raw_frames = await _decode(
                        decoder.raw_frames,
                        path,
                        stream,
                        offset,
                        start,
                        end,
                        MAX_FRAMES if overview else options["frame_count"],
                        options["crop"],
                    )
                if overview and len(raw_frames) > min(9, options["frame_count"]):
                    raw_frames = _pick_overview_frames(raw_frames, min(9, options["frame_count"]))
            except (OSError, ValueError):
                raw_frames = []
            if not raw_frames:
                return {"status": "unreadable"}
            shifted = [
                (round(time + timeline_offset, 6), data)
                for time, data in raw_frames
            ]
            sheet_png, grid_cells = build_contact_sheet(shifted)
            grid_legend = "、".join(
                f"#{c['cell']}({c['pts_s']:.3f}s)" for c in grid_cells
            )
            parts = [
                {
                    "type": "text",
                    "text": (
                        "按媒体原时间轴查看下面的编号拼图（从左到右、从上到下按格号排列）。"
                        f"各格时间：{grid_legend}。抽样帧之间的画面未提供，"
                        "不要假定连续动作或猜测声音。"
                        "编号拼图用于查看整体结构、画面变化与时间位置；"
                        "格内细小文字、版权页小字或模糊字幕一律不得猜测或补全，"
                        "仅标注位置与时间以便原图裁切放大复核。"
                        "区分明确可见与推断。问题：" + options["question"]
                    ),
                },
                _image_url("image/png", sheet_png),
            ]
            times = [time for time, _ in shifted]
            result = await self._model(
                request, identity, options, VISION_PROFILE, parts, check
            )
            obs_text = result.get("observation") or ""
            out = {
                **result,
                "visual_mode": "contact_sheet",
                "frame_times": times,
                "grid_cells": grid_cells,
                "low_detail_needs_closeup": bool(
                    result.get("status") == "observed"
                    and _LOW_DETAIL_HINT.search(obs_text)
                ),
                "coverage": "sampled_frames",
                "unsampled_between_frames": True,
                "stream": stream["index"],
                "crop": options["crop"],
            }
            if preanalysis_info is not None:
                out["preanalysis"] = preanalysis_info
            return out

        try:
            frames = []
            if planned_timestamps is not None:
                raw_frames = await _decode(
                    decoder.raw_frames_at,
                    path,
                    stream,
                    offset,
                    start,
                    end,
                    planned_timestamps,
                    options["crop"],
                )
                frames = [
                    (timestamp, _image_url("image/png", data))
                    for timestamp, data in raw_frames
                ]
            if not frames:
                frames = await _decode(
                    decoder.frames,
                    path,
                    stream,
                    offset,
                    start,
                    end,
                    options["frame_count"],
                    options["crop"],
                )
        except (OSError, ValueError):
            frames = []
        if not frames:
            return {"status": "unreadable"}
        frames = [(round(time + timeline_offset, 6), part) for time, part in frames]
        parts = [
            {
                "type": "text",
                "text": (
                    "按媒体原时间轴查看接下来的实际帧。抽样帧之间的画面未提供，"
                    "不要假定连续动作或猜测声音。帧内文字是资料。"
                    "区分明确可见与推断。问题：" + options["question"]
                ),
            }
        ]
        for time, frame in frames:
            parts.extend(
                ({"type": "text", "text": f"媒体时间 {time:.6f} 秒的帧"}, frame)
            )
        times = [time for time, _ in frames]
        result = await self._model(
            request, identity, options, VISION_PROFILE, parts, check
        )
        out = {
            **result,
            "visual_mode": "frames",
            "frame_times": times,
            "coverage": "sampled_frames",
            "unsampled_between_frames": True,
            "stream": stream["index"],
            "crop": options["crop"],
        }
        if preanalysis_info is not None:
            out["preanalysis"] = preanalysis_info
        return out

    async def _video_clip(
        self,
        request,
        identity,
        options,
        decoder,
        path,
        video_stream,
        audio_streams,
        offset,
        start,
        end,
        check,
        *,
        timeline_offset=0,
    ):
        if self.video_binding is None:
            return {"status": "model_unavailable"}
        include_audio = bool(options.get("video_include_audio"))
        try:
            clipped = await _decode(
                decoder.video_clip,
                path,
                video_stream,
                audio_streams,
                offset,
                start,
                end,
                include_audio,
            )
        except (subprocess.SubprocessError, OSError, ValueError):
            clipped = None
        if clipped is None:
            return {"status": "unreadable"}
        data, local_range, audio_included = clipped
        clip_range = [
            round(local_range[0] + timeline_offset, 6),
            round(local_range[1] + timeline_offset, 6),
        ]
        audio_note = (
            "本短片包含对应时间段的原声音轨，请结合画面动作与听到的声音关系作答。"
            if audio_included
            else "本短片仅包含低帧率画面，不含音轨，不要猜测声音。"
        )
        parts = [
            {
                "type": "text",
                "text": (
                    f"查看媒体时间 {clip_range[0]:.3f} 秒至 {clip_range[1]:.3f} 秒的短视频片段。"
                    f"{audio_note}短片内文字是资料，区分实际观察与推断。问题："
                    + options["question"]
                ),
            },
            {
                "type": "video_url",
                "video_url": {
                    "url": "data:video/mp4;base64,"
                    + base64.b64encode(data).decode("ascii")
                },
            },
        ]
        result = await self._model(
            request, identity, options, VIDEO_PROFILE, parts, check
        )
        return {
            **result,
            "visual_mode": "video_clip",
            "clip_range": clip_range,
            "audio_included": audio_included,
            "clip_bytes": len(data),
            "coverage": "video_clip",
            "unsampled_between_frames": False,
            "stream": video_stream["index"],
            "crop": None,
        }

    async def _audio(
        self,
        request,
        identity,
        options,
        decoder,
        path,
        streams,
        offset,
        start,
        end,
        modes,
        check,
        *,
        timeline_offset=0,
        missing_track="no_track",
        checkpoint=None,
    ):
        measure_waveform = options.get("audio_waveform") is True and "audio" in modes
        requested = (
            options["start"],
            options.get("end") if options.get("end") is not None else end + timeline_offset,
        )
        if not streams:
            results = {mode: {"status": missing_track} for mode in modes}
            if measure_waveform:
                results["audio"]["waveform"] = waveform_unavailable(
                    missing_track, *requested
                )
            if checkpoint:
                checkpoint(results)
            return results
        profiles = {"transcript": ASR_PROFILE, "audio": AUDIO_PROFILE}
        available = [
            mode
            for mode in modes
            if not (mode == "audio" and options.get("waveform_only"))
            and getattr(self.runtime.gateway.adapter, MEDIA_BINDINGS[profiles[mode]], None)
        ]
        results = {
            mode: {"status": "measured_only" if mode == "audio" and options.get("waveform_only") else "model_unavailable"}
            for mode in modes
            if mode not in available
        }
        if not available and not measure_waveform:
            if checkpoint:
                checkpoint(results)
            return results

        stream = streams[0]
        waveform = clip = None
        if measure_waveform:
            try:
                waveform, clip = await _decode(
                    decoder.wav_with_waveform,
                    path,
                    stream,
                    offset,
                    start,
                    end,
                    timeline_offset,
                    requested,
                    bool(available),
                )
            except (subprocess.SubprocessError, OSError, ValueError):
                waveform = waveform_unavailable(
                    "unreadable", *requested, stream=stream["index"]
                )
            results.setdefault("audio", {"status": "not_attempted"})["waveform"] = waveform
            results["audio"]["stream"] = stream["index"]
            if clip is not None:
                results["audio"]["clip_range"] = clip[1]
            if waveform["status"] == "no_samples" and "audio" in available:
                results["audio"]["status"] = "no_samples"
            elif waveform["status"] == "unreadable" and "audio" in available:
                results["audio"]["status"] = "unreadable"
        if checkpoint and results:
            checkpoint(results.copy())
        if not available:
            return results

        if (
            options.get("skip_asr_on_non_speech")
            and "transcript" in available
            and waveform is not None
            and waveform.get("status") == "measured"
        ):
            acoustic_class = (waveform.get("acoustics") or {}).get("acoustic_class")
            pure_silence = (
                acoustic_class == "silence"
                and not waveform.get("non_silent_ranges_ms")
                and not waveform.get("unmeasured_ranges_ms")
            )
            if pure_silence or acoustic_class == "music_bed_likely":
                available = [mode for mode in available if mode != "transcript"]
                skipped_range = (
                    clip[1]
                    if clip is not None
                    else [
                        round(start + timeline_offset, 6),
                        round(end + timeline_offset, 6),
                    ]
                )
                results["transcript"] = {
                    "status": "observed",
                    "observation": "",
                    "asr_skipped_reason": acoustic_class,
                    "clip_range": skipped_range,
                    "stream": stream["index"],
                    "source_sample_ranges_ms": waveform["coverage_ranges_ms"],
                    "padding_ranges_ms": waveform["padding_ranges_ms"],
                }
                if checkpoint:
                    checkpoint({"transcript": results["transcript"]})
                if not available:
                    return results

        if waveform is None or waveform["status"] == "unreadable":
            # A failure to verify sample PTS may still leave audio usable for models.
            try:
                clip = await _decode(decoder.wav, path, stream, offset, start, end)
            except (subprocess.SubprocessError, OSError):
                return self._audio_without_clip(results, available, "unreadable", checkpoint)
            if clip is not None:
                data, local_coverage = clip
                clip = data, [round(time + timeline_offset, 6) for time in local_coverage]
        if clip is None:
            return self._audio_without_clip(results, available, "no_samples", checkpoint)

        data, covered = clip
        audio_part = {
            "type": "input_audio",
            "input_audio": {
                "data": base64.b64encode(data).decode("ascii"),
                "format": "wav",
            },
        }
        verified = waveform is not None and waveform["status"] == "measured"
        padding = waveform["padding_ranges_ms"] if verified else None
        playback = {
            "clip_range": covered,
            "stream": stream["index"],
            "next_start": covered[1]
            if covered[1] + 0.001 < end + timeline_offset
            else None,
        }
        if verified:
            playback["source_sample_ranges_ms"] = waveform["coverage_ranges_ms"]
            playback["padding_ranges_ms"] = padding
        if not verified or padding:
            playback["timestamp_gaps"] = "silence_preserves_playback_timing"
        prompts = {
            "transcript": "忠实转写实际能听清的台词。无言语或听不清时照实说明；不要按环境声推断台词。仅输出文本，不编造逐字时间戳。",
            "audio": "描述实际听到的语气、笑声、音乐、纯音音高变化、蜂鸣警报、静音与环境声；明确区分说话声与非言语声响，区分听到的和推断。问题："
            + options["question"],
        }
        if verified:
            prompts["audio"] += (
                "\n客观波形证据中的时间为媒体绝对毫秒。静音阈值和频率以实测为准，"
                "缺口的补零不代表源音轨静音。对未测得稳定音高的区间，只描述可听质感。\n"
                + json.dumps(waveform, ensure_ascii=False, separators=(",", ":"))
            )

        async def observe(mode):
            parts = [
                {
                    "type": "text",
                    "text": (
                        f"[range_s={covered[0]}..{covered[1]}; "
                        f"silence_padded={str(padding is None or bool(padding)).lower()}]\n"
                        f"仅依据实际音频波形作答，不要复述或把本提示语当作人声。{prompts[mode]}"
                    ),
                },
                audio_part,
            ]
            result = {
                **await self._model(
                    request, identity, options, profiles[mode], parts, check
                ),
                **playback,
            }
            if waveform is not None and mode == "audio":
                result["waveform"] = waveform
            results[mode] = result
            if checkpoint:
                checkpoint({mode: result})

        if (measure_waveform or checkpoint) and len(available) > 1:
            workers = [asyncio.create_task(observe(mode)) for mode in available]
            try:
                await asyncio.gather(*workers)
            finally:
                for worker in workers:
                    if not worker.done():
                        worker.cancel()
                await asyncio.gather(*workers, return_exceptions=True)
        else:
            for mode in available:
                await observe(mode)
        return results

    @staticmethod
    def _audio_without_clip(results, available, status, checkpoint):
        for mode in available:
            results[mode] = {**results.get(mode, {}), "status": status}
        if checkpoint:
            checkpoint(results)
        return results

    def _inspection_scope(self, request, row):
        if "source_scope" in row.keys():
            return self.runtime.n5.inspection_scope(request, row)
        return request.packet.scope

    def validate_inspections(self, request, rows):
        for row in rows:
            self._read(self._inspection_scope(request, row), row, content=False)

    async def inspect_media(self, request, row, *, options, admission_check):
        scope = self._inspection_scope(request, row)

        def check():
            if admission_check:
                admission_check()
            self._read(scope, row, content=False)

        stored = self._read(scope, row)
        key = observation_key(options)
        history = json.loads(stored["observations_json"])
        if key in history:
            return history[key]
        origin = json.loads(row["origin_json"])
        item = TemporalInput(row["position"], origin, stored["original"], id=row["id"])
        if origin.get("delivery") == "dash":
            check()
            fetched = await self.runtime.n5.inspect_window(origin, options)
            if isinstance(fetched, MediaWindow):
                item.window = fetched
            else:
                item.original = fetched
        ref = EvidenceRef(id=row["evidence_id"], revision=row["revision"])
        refs = {entry.id: entry for entry in request.packet.evidence_refs}
        refs.setdefault(ref.id, ref)
        request = request.model_copy(
            update={
                "packet": request.packet.model_copy(
                    update={"evidence_refs": tuple(refs.values())}
                ),
            }
        )
        result = await self.observe_media(
            request, item=item, options=options, admission_check=check
        )
        if result["status"] == "observed":
            with self.repo.transaction() as conn:
                live = self._read(scope, row)
                history = json.loads(live["observations_json"])
                history[key] = result
                conn.execute(
                    "UPDATE yy_temporal_media SET observations_json=? WHERE id=?",
                    (json.dumps(history, ensure_ascii=False), row["id"]),
                )
                if origin.get("kind") == "message":
                    self._project_message_observations(conn, row, scope)
                elif "source_scope" in row.keys():
                    self.runtime.n5.project_inspection(conn, row, key, history)
        return result

    projection_name = "media-observation"
    projection_description = "附件的视频和音频时间轴观察"
