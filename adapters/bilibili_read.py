"""Bounded metadata/subtitle reads without invoking legacy summarization models."""

import asyncio
import hashlib
from typing import Literal
from urllib.parse import urlsplit

from pydantic import Field, StrictBool, StrictInt, StrictStr

from ..contracts import StrictContract
from ..store import StoreError


class VideoTarget(StrictContract):
    site: Literal["bilibili"] = "bilibili"
    resource_type: Literal["video"] = "video"
    resource_id: StrictStr = Field(pattern=r"^BV[0-9A-Za-z]{10}$")
    page: Literal[0] = 0


class VideoObservation(StrictContract):
    bvid: StrictStr
    cid: StrictInt = Field(ge=1)
    title: StrictStr = Field(max_length=256)
    sources: tuple[Literal["video_metadata", "subtitles"], ...]
    text: StrictStr = Field(max_length=8000)
    text_digest: StrictStr = Field(pattern=r"^[0-9a-f]{64}$")
    truncated: StrictBool
    coverage: Literal["metadata_only", "selected_subtitle_track", "partial_subtitles"]
    subtitle_language: StrictStr | None = None


class BilibiliRead:
    """Use explicit SDK/read callbacks; no chat, tools, provider or send methods.

    Args:
        video_factory: Reviewed SDK Video factory bound to protected credentials.
        fetch_json: Bounded HTTPS reader enforcing no redirects and the byte limit.
        account_reader: Trusted synchronous current logged-account snapshot reader.
        expected_uid: Explicit owner account ID, never inferred from a nickname.
        max_characters: Authorized transcript bound, including explicit truncation.
    """

    uses_model = False

    def __init__(
        self,
        *,
        video_factory,
        fetch_json,
        account_reader,
        expected_uid,
        max_characters=4000,
    ):
        if (
            not isinstance(expected_uid, str)
            or not expected_uid.isdecimal()
            or type(max_characters) is not int
            or not 1 <= max_characters <= 8000
        ):
            raise StoreError("INVALID_READ_BINDING")
        self.video_factory, self.fetch_json, self.account_reader = (
            video_factory,
            fetch_json,
            account_reader,
        )
        self.expected_uid, self.max_characters = expected_uid, max_characters

    def _account(self):
        """Fail closed on stale or absent actual login identity.

        Raises:
            StoreError: Current account differs or cannot be verified.
        """
        if self.account_reader() != self.expected_uid:
            raise StoreError("ACCOUNT_BINDING_CHANGED")

    async def read(
        self,
        target: VideoTarget,
        *,
        mode: Literal["metadata", "subtitles"] = "subtitles",
    ) -> VideoObservation:
        """Read at most the selected first-part subtitle track within 20 seconds.

        Args:
            target: Strict BV identity; no arbitrary webpage or local path.
            mode: Metadata only or explicitly labelled subtitles.

        Returns:
            Actual observed sources. Subtitles never imply video/audio observation.
        """
        if mode not in {"metadata", "subtitles"}:
            raise StoreError("UNSUPPORTED_READ_MODE")

        async def run():
            self._account()
            video = self.video_factory(target.resource_id)
            info = await video.get_info()
            self._account()
            if (
                not isinstance(info, dict)
                or info.get("bvid") != target.resource_id
                or type(info.get("cid")) is not int
                or info["cid"] < 1
                or not isinstance(info.get("title"), str)
                or len(info["title"]) > 256
            ):
                raise StoreError("VIDEO_TARGET_MISMATCH")
            cid, title = info["cid"], info["title"]
            if mode == "metadata":
                return VideoObservation(
                    bvid=target.resource_id,
                    cid=cid,
                    title=title,
                    sources=("video_metadata",),
                    text=title,
                    text_digest=hashlib.sha256(title.encode()).hexdigest(),
                    truncated=False,
                    coverage="metadata_only",
                )
            metadata = await video.get_subtitle(cid)
            self._account()
            tracks = metadata.get("subtitles") if isinstance(metadata, dict) else None
            if not isinstance(tracks, list) or len(tracks) > 64:
                raise StoreError("SUBTITLES_UNAVAILABLE")
            if not tracks:
                # Preserve verified metadata while explicitly reporting that no
                # subtitle or video content was observed.
                return VideoObservation(
                    bvid=target.resource_id,
                    cid=cid,
                    title=title,
                    sources=("video_metadata",),
                    text=title,
                    text_digest=hashlib.sha256(title.encode()).hexdigest(),
                    truncated=False,
                    coverage="metadata_only",
                )
            track = next(
                (
                    item
                    for item in tracks
                    if isinstance(item, dict)
                    and isinstance(item.get("lan"), str)
                    and item["lan"].startswith("zh")
                ),
                tracks[0],
            )
            if (
                not isinstance(track, dict)
                or not isinstance(track.get("subtitle_url"), str)
                or not isinstance(track.get("lan"), str)
                or len(track["lan"]) > 32
            ):
                raise StoreError("INVALID_SUBTITLE_METADATA")
            url = track["subtitle_url"]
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
            body = await self.fetch_json(url, allow_redirects=False, max_bytes=1048576)
            self._account()
            segments = body.get("body") if isinstance(body, dict) else None
            if (
                not isinstance(segments, list)
                or len(segments) > 10000
                or any(
                    not isinstance(item, dict)
                    or not isinstance(item.get("content"), str)
                    for item in segments
                )
            ):
                raise StoreError("INVALID_SUBTITLE_BODY")
            full = "\n".join(item["content"] for item in segments)
            truncated = len(full) > self.max_characters
            return VideoObservation(
                bvid=target.resource_id,
                cid=cid,
                title=title,
                sources=("video_metadata", "subtitles"),
                text=full[: self.max_characters],
                text_digest=hashlib.sha256(full.encode()).hexdigest(),
                truncated=truncated,
                coverage="partial_subtitles"
                if truncated
                else "selected_subtitle_track",
                subtitle_language=track["lan"],
            )

        return await asyncio.wait_for(run(), timeout=20)
