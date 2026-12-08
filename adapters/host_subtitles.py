"""Bind the installed Bilibili SDK to an administrator-owned cookie file.

No credentials are loaded or network traffic performed at construction.
"""

import hashlib
import json
from pathlib import Path

from .bilibili_read import BilibiliRead
from .subtitle_executor import SubtitleExecutor
from ..store import StoreError


class HostBilibiliAccount:
    def __init__(self, cookie_path, expected_uid):
        self.path = Path(cookie_path)
        self.uid = expected_uid
        self.snapshot = None
        self.credential = None

    def available(self):
        return self.path.is_file()

    def _cookies(self):
        try:
            raw = self.path.read_bytes()
            if len(raw) > 65536:
                raise ValueError()
            obj = json.loads(raw)
            obj = obj.get("bilibili_cookie", obj)
            sessdata = obj.get("sessdata")
            bili_jct = obj.get("bili_jct", obj.get("id", ""))
            if (
                not isinstance(sessdata, str)
                or not sessdata
                or not isinstance(bili_jct, str)
            ):
                raise ValueError()
            return sessdata, bili_jct, hashlib.sha256(raw).digest()
        except (OSError, ValueError, TypeError, AttributeError):
            raise StoreError("BILIBILI_CREDENTIAL_UNAVAILABLE") from None

    async def verify(self):
        try:
            from bilibili_api import Credential, user
        except ImportError:
            raise StoreError("ACCOUNT_UNVERIFIED") from None

        sessdata, bili_jct, digest = self._cookies()
        credential = Credential(sessdata=sessdata, bili_jct=bili_jct)
        try:
            info = await user.get_self_info(credential)
            mid = info.get("mid") if isinstance(info, dict) else None
            if (
                type(mid) is not int
                or str(mid) != self.uid
                or info.get("isLogin") is False
            ):
                raise StoreError("ACCOUNT_BINDING_CHANGED")
        except StoreError:
            raise
        except Exception:
            raise StoreError("ACCOUNT_UNVERIFIED") from None
        self.credential, self.snapshot = credential, digest
        return self.uid

    def account(self):
        try:
            return (
                self.uid
                if self.snapshot is not None and self._cookies()[2] == self.snapshot
                else None
            )
        except StoreError:
            return None

    def video(self, bvid):
        from bilibili_api import video

        if self.account() != self.uid or self.credential is None:
            raise StoreError("ACCOUNT_BINDING_CHANGED")
        return video.Video(bvid, credential=self.credential)


class HostSubtitleBinding(HostBilibiliAccount):
    def __init__(self, cookie_path, expected_uid):
        super().__init__(cookie_path, expected_uid)
        self.reader = BilibiliRead(
            video_factory=self.video,
            fetch_json=self.fetch_json,
            account_reader=self.account,
            expected_uid=expected_uid,
            max_characters=4000,
        )
        self.executor = SubtitleExecutor(self.reader, self.verify, expected_uid)

    @staticmethod
    async def fetch_json(url, *, allow_redirects, max_bytes):
        import aiohttp

        if allow_redirects is not False or max_bytes != 1048576:
            raise StoreError("INVALID_READ_BINDING")
        async with aiohttp.ClientSession(
            timeout=aiohttp.ClientTimeout(total=15)
        ) as session:
            async with session.get(url, allow_redirects=False) as response:
                if response.status != 200:
                    raise StoreError("SUBTITLE_FETCH_FAILED")
                body = bytearray()
                async for chunk in response.content.iter_chunked(65536):
                    body.extend(chunk)
                    if len(body) > max_bytes:
                        raise StoreError("SUBTITLE_TOO_LARGE")
                try:
                    return json.loads(body)
                except (ValueError, UnicodeDecodeError):
                    raise StoreError("INVALID_SUBTITLE_BODY") from None
