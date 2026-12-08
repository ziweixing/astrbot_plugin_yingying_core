"""Validate read provenance and URL/account boundaries with SDK/HTTP fixtures."""

import asyncio

import pytest
from astrbot_plugin_yingying_core.adapters.bilibili_read import (
    BilibiliRead,
    VideoTarget,
)
from astrbot_plugin_yingying_core.store import StoreError


@pytest.mark.parametrize(
    "url",
    [
        "file:///C:/private",
        "http://127.0.0.1/x",
        "https://evil.invalid/x",
        "https://hdslb.com.evil.invalid/x",
        "https://name:secret@hdslb.com/x",
    ],
)
def test_subtitle_url_cannot_address_local_files_or_untrusted_hosts(url):
    async def run():
        class Video:
            async def get_info(self):
                return {"bvid": "BV1xx411c7mD", "cid": 1, "title": "fixture"}

            async def get_subtitle(self, cid):
                return {"subtitles": [{"lan": "zh-CN", "subtitle_url": url}]}

        async def forbidden(*args, **kwargs):
            raise AssertionError("Rejected URL must never reach a transport")

        adapter = BilibiliRead(
            video_factory=lambda bvid: Video(),
            fetch_json=forbidden,
            account_reader=lambda: "123",
            expected_uid="123",
        )
        with pytest.raises(StoreError, match="SUBTITLE_URL_DENIED"):
            await adapter.read(VideoTarget(resource_id="BV1xx411c7mD"))

    asyncio.run(run())


def test_read_subtitles_does_not_claim_frames_audio_or_complete_coverage():
    async def run():
        calls = []

        class Video:
            async def get_info(self):
                return {"bvid": "BV1xx411c7mD", "cid": 1, "title": "fixture"}

            async def get_subtitle(self, cid):
                assert cid == 1
                return {
                    "subtitles": [
                        {
                            "lan": "zh-CN",
                            "subtitle_url": "//aisubtitle.hdslb.com/x?opaque=fixture",
                        }
                    ]
                }

        async def fetch(url, *, allow_redirects, max_bytes):
            calls.append((allow_redirects, max_bytes))
            return {"body": [{"content": "字幕文字不等于观看画面"}]}

        adapter = BilibiliRead(
            video_factory=lambda bvid: Video(),
            fetch_json=fetch,
            account_reader=lambda: "123",
            expected_uid="123",
            max_characters=5,
        )
        result = await adapter.read(VideoTarget(resource_id="BV1xx411c7mD"))
        assert result.sources == ("video_metadata", "subtitles")
        assert result.truncated and result.coverage == "partial_subtitles"
        assert result.text == "字幕文字不" and "opaque" not in result.model_dump_json()
        assert calls == [(False, 1048576)]

    asyncio.run(run())


@pytest.mark.parametrize("wrong", ["account", "resource"])
def test_account_switch_or_different_video_cannot_become_read_evidence(wrong):
    async def run():
        account = ["123"]

        class Video:
            async def get_info(self):
                if wrong == "account":
                    account[0] = "other"
                return {
                    "bvid": "BV1xx411c7mD" if wrong == "account" else "BV1yy411c7mD",
                    "cid": 1,
                    "title": "fixture",
                }

        adapter = BilibiliRead(
            video_factory=lambda bvid: Video(),
            fetch_json=None,
            account_reader=lambda: account[0],
            expected_uid="123",
        )
        with pytest.raises(
            StoreError, match="ACCOUNT_BINDING_CHANGED|VIDEO_TARGET_MISMATCH"
        ):
            await adapter.read(VideoTarget(resource_id="BV1xx411c7mD"))

    asyncio.run(run())


def test_no_subtitle_returns_only_verified_metadata():
    async def run():
        class Video:
            async def get_info(self):
                return {"bvid": "BV1xx411c7mD", "cid": 1, "title": "fixture"}

            async def get_subtitle(self, cid):
                return {"subtitles": []}

        async def forbidden(*args, **kwargs):
            raise AssertionError("No subtitle should be fetched")

        adapter = BilibiliRead(
            video_factory=lambda bvid: Video(),
            fetch_json=forbidden,
            account_reader=lambda: "123",
            expected_uid="123",
        )
        result = await adapter.read(VideoTarget(resource_id="BV1xx411c7mD"))
        assert result.coverage == "metadata_only"
        assert result.sources == ("video_metadata",)
        assert result.subtitle_language is None

    asyncio.run(run())
