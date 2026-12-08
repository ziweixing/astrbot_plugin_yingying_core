"""Bilibili first-page media and one top-level video comment."""

import asyncio
import json
import math
import re
import subprocess
from dataclasses import asdict, dataclass
from ipaddress import ip_network
from struct import error as StructError, unpack_from
from urllib.parse import parse_qs, urlsplit

from .host_subtitles import HostBilibiliAccount
from ..images import PublicImageConnector
from ..store import StoreError
from ..temporal_media import (
    MAX_AUDIO_SECONDS,
    MAX_MEDIA_BYTES,
    MediaWindow,
    fetch_web_resource,
)


DASH_METADATA_BYTES = 1024 * 1024
DASH_TRACK_BYTES = MAX_MEDIA_BYTES // 2
DASH_FETCH_SECONDS = 60
FAKE_IP_POOL = ip_network("198.18.0.0/15")


class BilibiliDashConnector(PublicImageConnector):
    """Allow the local proxy's synthetic DNS addresses for the HTTPS Bilibili CDN."""

    def _allow_address(self, host, port, address):
        return super()._allow_address(host, port, address) or (
            port == 443
            and host.lower().rstrip(".").endswith(".bilivideo.com")
            and address in FAKE_IP_POOL
        )


@dataclass(frozen=True)
class VideoPage:
    bvid: str
    aid: int
    cid: int
    title: str
    description: str
    author_uid: int
    author_name: str
    published_at: int
    part_title: str
    duration: float = 0.0
    page: int = 1

    @property
    def url(self):
        return f"https://www.bilibili.com/video/{self.bvid}/?p={self.page}"

    def source(self):
        return {
            **asdict(self),
            "platform": "bilibili",
            "resource_type": "video_part",
            "parent_type": "video",
            "author_id": f"bilibili/{self.author_uid}",
            "url": self.url,
            "page": self.page,
        }


def parse_bilibili_page_param(url: str) -> int:
    """Extract 1-based page (?p=N) from a Bilibili video URL, defaulting to 1."""
    if not isinstance(url, str) or not url.strip():
        return 1
    query = parse_qs(urlsplit(url.strip()).query)
    raw = (query.get("p") or ["1"])[0]
    if isinstance(raw, str) and raw.isdigit():
        num = int(raw)
        if num >= 1:
            return num
    return 1


def video_page(expected_bvid, data, *, page_num: int = 1, cid: int | None = None):
    """Take the targeted page (by CID or page number) from the actual view response."""
    try:
        pages = data["pages"]
        if cid is not None:
            part = next(page for page in pages if page["cid"] == cid)
        else:
            part = next(page for page in pages if page["page"] == page_num)
        page = VideoPage(
            data["bvid"],
            data["aid"],
            part["cid"],
            data["title"],
            data["desc"],
            data["owner"]["mid"],
            data["owner"]["name"],
            data["pubdate"],
            part["part"],
            float(part.get("duration") or data.get("duration") or 0),
            page=int(part["page"]),
        )
    except (KeyError, TypeError, StopIteration, ValueError):
        raise StoreError("BILIBILI_VIDEO_UNAVAILABLE") from None
    if (
        page.bvid != expected_bvid
        or not all(
            type(value) is int and value > 0
            for value in (
                page.aid,
                page.cid,
                page.author_uid,
                page.published_at,
                page.page,
            )
        )
        or not all(
            isinstance(value, str)
            for value in (
                page.title,
                page.description,
                page.author_name,
                page.part_title,
            )
        )
        or not page.title.strip()
        or not math.isfinite(page.duration)
        or page.duration < 0
    ):
        raise StoreError("BILIBILI_VIDEO_UNAVAILABLE")
    return page


def _rpid(data):
    if not isinstance(data, dict):
        return None
    ids = [
        str(data[key])
        for key in ("rpid", "rpid_str")
        if key in data and data[key] is not None
    ]
    if ids and len(set(ids)) == 1 and re.fullmatch(r"[1-9][0-9]{0,23}", ids[0]):
        return ids[0]
    return None


def comment_reply(envelope):
    """Only a successful response with a real ID establishes submission."""
    if not isinstance(envelope, dict) or type(envelope.get("code")) is not int:
        return "unknown", None
    data = envelope.get("data")
    if isinstance(data, dict) and any(
        data.get(key) for key in ("need_captcha", "captcha", "challenge")
    ):
        return "unknown", None
    if envelope["code"] in {-101, -111, 12009}:
        return "not_applied", None
    if envelope["code"] == 0:
        identity = _rpid(data)
        if identity:
            return "submitted", identity
    return "unknown", None


def _byte_span(value):
    match = re.fullmatch(r"(\d{1,16})-(\d{1,16})", value or "")
    if not match:
        raise ValueError("Missing DASH byte range")
    return int(match[1]), int(match[2])


def _segments(data, offset):
    """Read flat SIDX references as (time start, time end, byte start, byte end, SAP)."""
    cursor = 0
    while cursor + 8 <= len(data):
        size, kind = unpack_from(">I4s", data, cursor)
        if size < 8 or cursor + size > len(data):
            break
        if kind == b"sidx":
            box = data[cursor + 8 : cursor + size]
            version, timescale = unpack_from(">B7xI", box)
            if version not in (0, 1) or not timescale:
                break
            earliest, first_offset, count = unpack_from(
                ">II2xH" if version == 0 else ">QQ2xH", box, 12
            )
            next_byte = offset + cursor + size + first_offset
            next_time = earliest
            rows = []
            for entry in range(24 + 8 * version, 24 + 8 * version + 12 * count, 12):
                length, duration, sap = unpack_from(">III", box, entry)
                if not 0 < length < 1 << 31 or not duration:
                    raise ValueError("Unsupported DASH segment reference")
                rows.append(
                    (
                        next_time / timescale,
                        (next_time + duration) / timescale,
                        next_byte,
                        next_byte + length - 1,
                        bool(sap >> 31),
                    )
                )
                next_byte += length
                next_time += duration
            return rows
        cursor += size
    raise ValueError("Missing supported SIDX")


async def _dash_track(track, headers, start, end, *, header_cache=None):
    url = track.get("base_url") or track.get("baseUrl")
    base = track.get("segment_base") or track.get("SegmentBase") or {}
    try:
        if not isinstance(url, str) or urlsplit(url).scheme != "https":
            return None
        init_start, init_end = _byte_span(
            base.get("initialization") or base.get("Initialization")
        )
        index_start, index_end = _byte_span(
            base.get("index_range") or base.get("indexRange")
        )
        if not init_start <= init_end < index_start <= index_end:
            return None
        cache_key = (url, init_start, index_end)
        cached = header_cache.get(cache_key) if header_cache is not None else None
        if cached is not None:
            init, rows = cached
        else:
            header = await fetch_web_resource(
                url,
                limit=DASH_METADATA_BYTES,
                headers=headers,
                byte_range=(init_start, index_end),
                connector_type=BilibiliDashConnector,
            )
            if not header:
                return None
            rows = _segments(header[2][index_start - init_start :], index_start)
            init = header[2][: init_end - init_start + 1]
            if header_cache is not None:
                header_cache[cache_key] = (init, rows)
        matches = [
            num for num, row in enumerate(rows) if row[0] < end and row[1] > start
        ]
        if not matches:
            return None
        first, last = matches[0], matches[-1]
        while first and not rows[first][4]:
            first -= 1
        if rows[last][1] - rows[first][0] > DASH_FETCH_SECONDS:
            return None
        fragment = await fetch_web_resource(
            url,
            limit=DASH_TRACK_BYTES - len(init),
            headers=headers,
            byte_range=(rows[first][2], rows[last][3]),
            connector_type=BilibiliDashConnector,
        )
        return init + fragment[2] if fragment else None
    except (ValueError, TypeError, StructError):
        return None


async def _dash_window(result, headers, options, decoder, *, header_cache=None):
    dash = result["dash"]
    milliseconds = result.get("timelength")
    duration = (
        milliseconds / 1000
        if type(milliseconds) in (int, float)
        else dash.get("duration")
    )
    if (
        type(duration) not in (int, float)
        or not math.isfinite(duration)
        or duration <= 0
    ):
        return None
    start = options["start"]
    end = min(options["end"] or duration, start + MAX_AUDIO_SECONDS, duration)
    tracks, statuses = {}, {}
    if decoder is not None and start < end:
        for kind, codec, modes in (
            ("video", "avc1", {"frames"}),
            ("audio", "mp4a", {"transcript", "audio"}),
        ):
            if not modes.intersection(options["modalities"]):
                continue
            available = dash.get(kind) or ()
            track = min(
                (
                    row
                    for row in available
                    if str(row.get("codecs", "")).startswith(codec)
                ),
                key=lambda row: row["bandwidth"],
                default=None,
            )
            if track is None:
                statuses[kind] = "unreadable" if available else "no_track"
                continue
            tracks[kind] = track
    fragments = {}
    if tracks:

        async def acquire(track):
            try:
                async with asyncio.timeout(20):
                    return await _dash_track(
                        track, headers, start, end, header_cache=header_cache
                    )
            except TimeoutError:
                return None

        acquired = await asyncio.gather(*(acquire(track) for track in tracks.values()))
        for kind, fragment in zip(tracks, acquired, strict=True):
            if fragment:
                fragments[kind] = fragment
            else:
                statuses[kind] = "unreadable"
    packed = None
    if fragments:
        try:
            packed = await decoder.mux_fragments(fragments)
        except (subprocess.SubprocessError, OSError, ValueError):
            statuses.update(dict.fromkeys(fragments, "unreadable"))
    return MediaWindow(duration, end, packed, statuses)


class BilibiliVideo(HostBilibiliAccount):
    async def resolve_bvid(self, url):
        """Resolve a share URL to its video ID; only b23.tv links hit the network."""
        bvid, _ = await self.resolve_target(url)
        return bvid

    async def resolve_target(self, url) -> tuple[str | None, int]:
        """Resolve a share URL to (bvid, page_num); only b23.tv links hit the network."""
        url = (url or "").strip()
        host = re.match(r"^https?://([^/?#]+)", url, re.I)
        hostname = host[1].lower() if host else ""
        if hostname == "www.bilibili.com" or hostname.endswith(".bilibili.com"):
            match = re.search(r"/(BV[0-9A-Za-z]{10})(?:[/?#]|$)", url)
            return (match[1] if match else None), parse_bilibili_page_param(url)
        if hostname != "b23.tv":
            return None, 1
        try:
            import httpx

            async with httpx.AsyncClient(
                follow_redirects=True, timeout=10.0, trust_env=False
            ) as client:
                response = await client.get(url)
                final = str(response.url)
        except Exception:
            return None, 1
        match = re.search(r"(BV[0-9A-Za-z]{10})", final)
        return (match[1] if match else None), parse_bilibili_page_param(final)

    async def read_page(self, bvid, *, page: int = 1, cid: int | None = None):
        try:
            resource = self.video(bvid)
            page_obj = video_page(
                bvid, await resource.get_info(), page_num=page, cid=cid
            )
            if resource.get_aid() != page_obj.aid:
                raise StoreError("BILIBILI_VIDEO_UNAVAILABLE")
            return page_obj
        except StoreError:
            raise
        except Exception:
            # SDK-level failures can include response bodies/credentials.
            raise StoreError("BILIBILI_VIDEO_UNAVAILABLE") from None

    async def _fetch_chinese_subtitle_track(self, bvid, cid):
        try:
            metadata = await self.video(bvid).get_subtitle(cid)
        except StoreError:
            raise
        except Exception:
            raise StoreError("SUBTITLES_UNAVAILABLE") from None
        tracks = metadata.get("subtitles") if isinstance(metadata, dict) else None
        if not isinstance(tracks, list) or len(tracks) > 64:
            raise StoreError("SUBTITLES_UNAVAILABLE")
        track = next(
            (
                item
                for item in tracks
                if isinstance(item, dict)
                and isinstance(item.get("lan"), str)
                and (item["lan"].endswith("-zh") or item["lan"].startswith("zh"))
            ),
            None,
        )
        if track is None:
            return None
        url = track.get("subtitle_url")
        if not isinstance(url, str) or not url:
            return None
        if url.startswith("//"):
            url = "https:" + url
        parsed = urlsplit(url)
        if (
            parsed.scheme != "https"
            or parsed.username is not None
            or parsed.password is not None
            or parsed.port not in {None, 443}
            or not parsed.hostname
            or not any(
                parsed.hostname == host or parsed.hostname.endswith("." + host)
                for host in ("hdslb.com", "bilibili.com")
            )
        ):
            raise StoreError("SUBTITLE_URL_DENIED")
        fetched = await fetch_web_resource(url, limit=1048576)
        if not fetched:
            return None
        try:
            body = json.loads(fetched[2])
        except ValueError:
            raise StoreError("INVALID_SUBTITLE_BODY") from None
        cues = body.get("body") if isinstance(body, dict) else None
        if (
            not isinstance(cues, list)
            or not cues
            or len(cues) > 10000
            or any(
                not isinstance(item, dict) or not isinstance(item.get("content"), str)
                for item in cues
            )
        ):
            raise StoreError("INVALID_SUBTITLE_BODY")
        return track, cues

    async def read_transcript(self, bvid, cid):
        """Read one full Chinese subtitle track as complete video text.

        Returns None when the video has no usable track; the caller then
        falls back to per-window audio sampling.
        """
        fetched = await self._fetch_chinese_subtitle_track(bvid, cid)
        if fetched is None:
            return None
        track, cues = fetched
        full = "\n".join(item["content"] for item in cues)
        return {
            "status": "observed",
            "language": track["lan"],
            "cues": len(cues),
            "covers_seconds": [cues[0].get("from"), cues[-1].get("to")],
            "text": full[:8000],
            "truncated": len(full) > 8000,
        }

    async def read_timed_subtitles(self, bvid, cid):
        """Read timestamped integer-millisecond cues from a Chinese subtitle track."""
        fetched = await self._fetch_chinese_subtitle_track(bvid, cid)
        if fetched is None:
            return None
        track, cues = fetched
        timed_cues = [
            {
                "index": idx,
                "start_ms": round(float(item.get("from", 0.0)) * 1000),
                "end_ms": round(float(item.get("to", 0.0)) * 1000),
                "text": item["content"],
                "language": track["lan"],
            }
            for idx, item in enumerate(cues)
        ]
        return {
            "status": "observed",
            "language": track["lan"],
            "cues": timed_cues,
            "covers_ms": [
                timed_cues[0]["start_ms"],
                timed_cues[-1]["end_ms"],
            ],
        }

    async def read_media(self, page, *, options, decoder, header_cache=None):
        """Fetch a progressive MP4 or an indexed DASH window without CDN cookies."""
        from bilibili_api.utils.network import HEADERS

        try:
            result = await self.video(page.bvid).get_download_url(
                cid=page.cid, html5=True
            )
            if result.get("is_preview"):
                return None
            headers = {**HEADERS, "Referer": page.url}
            streams = result.get("durl")
            if not streams and isinstance(result.get("dash"), dict):
                return await _dash_window(
                    result, headers, options, decoder, header_cache=header_cache
                )
            if (
                not isinstance(streams, list)
                or len(streams) != 1
                or not isinstance(streams[0], dict)
            ):
                return None
            url = streams[0].get("url")
            if not isinstance(url, str) or urlsplit(url).scheme != "https":
                return None
            size = streams[0].get("size")
            if isinstance(size, int) and size > MAX_MEDIA_BYTES:
                return None
            received = await fetch_web_resource(
                url, limit=MAX_MEDIA_BYTES, headers=headers
            )
            return received[2] if received else None
        except StoreError:
            raise
        except Exception:
            return None

    async def comment(self, aid, text, before_post):
        # 17.4.2's public send_comment wraps Api.result, which can redo a POST
        # after -403. Prepare the same request, then give it to the client once.
        from bilibili_api import Api, comment, get_client

        if self.account() != self.uid or not self.credential.bili_jct:
            raise StoreError("BILIBILI_ACCOUNT_UNVERIFIED")
        api = Api(
            **comment.API["comment"]["send"], credential=self.credential
        ).update_data(
            oid=aid,
            type=comment.CommentResourceType.VIDEO.value,
            message=text,
            plat=1,
            statistics={"appId": 100, "platform": 5},
            gaia_source="main_web",
        )
        try:
            request = await api._prepare_request()
        except Exception:
            raise StoreError("BILIBILI_COMMENT_PREFLIGHT_FAILED") from None
        if self.account() != self.uid:
            raise StoreError("ACCOUNT_BINDING_CHANGED")
        before_post()
        try:
            response = await get_client().request(**request, allow_redirects=False)
            if response.code != 200:
                return "unknown", None
            return comment_reply(json.loads(response.utf8_text()))
        except Exception:
            return "unknown", None

    async def visible(self, aid, rpid):
        """An unauthenticated independent read of the first chronological page."""
        from bilibili_api import comment

        try:
            result = await comment.get_comments(
                aid, comment.CommentResourceType.VIDEO, order=comment.OrderType.TIME
            )
            return any(
                _rpid(reply) == rpid
                and reply.get("oid") == aid
                and str(reply.get("mid")) == self.uid
                and reply.get("type") == comment.CommentResourceType.VIDEO.value
                and reply.get("root") == 0
                and reply.get("parent") == 0
                and type(reply.get("state")) is int
                and reply.get("state") == 0
                and not reply.get("invisible")
                for reply in result.get("replies") or ()
            )
        except Exception:
            return False
