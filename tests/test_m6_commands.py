"""M6 command parsing and source-labelled result formatting are offline-only."""

import hashlib

import pytest
from astrbot_plugin_yingying_core.adapters.bilibili_read import VideoObservation
from astrbot_plugin_yingying_core.m6_commands import format_observation, parse_command


def test_explicit_first_part_read_and_task_commands():
    assert parse_command("读取B站字幕 BV1GJ411x7h7").value == "BV1GJ411x7h7"
    assert (
        parse_command(
            "读取B站字幕 https://www.bilibili.com/video/BV1GJ411x7h7?p=1"
        ).action
        == "read"
    )
    assert parse_command("我的任务 第2页").page == 2
    assert parse_command("查询任务 abcd").value == "abcd"
    assert parse_command("取消任务 abcd").action == "cancel"
    assert parse_command("讲讲视频") is None


@pytest.mark.parametrize(
    "target",
    [
        "BV1bad",
        "https://b23.tv/abc",
        "https://evil.test/video/BV1GJ411x7h7",
        "https://bilibili.com/video/BV1GJ411x7h7?p=2",
        "https://bilibili.com/video/BV1GJ411x7h7?p=1&p=2",
        "https://bilibili.com.evil.test/video/BV1GJ411x7h7",
    ],
)
def test_rejects_non_first_part_or_untrusted_targets(target):
    assert parse_command("读取B站字幕 " + target).action == "invalid_read"


def test_result_identifies_source_and_truncation():
    content = "字" * 4000
    obs = VideoObservation(
        bvid="BV1GJ411x7h7",
        cid=1,
        title="标题",
        sources=("video_metadata", "subtitles"),
        text=content,
        text_digest=hashlib.sha256(content.encode()).hexdigest(),
        truncated=False,
        coverage="selected_subtitle_track",
        subtitle_language="zh-CN",
    )
    result = format_observation("1234", obs)
    assert (
        len(result) <= 1500
        and "首P" in result
        and "zh-CN" in result
        and "已截断" in result
    )


def test_metadata_only_text_does_not_claim_subtitle_read():
    obs = VideoObservation(
        bvid="BV1GJ411x7h7",
        cid=1,
        title="标题",
        sources=("video_metadata",),
        text="标题",
        text_digest=hashlib.sha256("标题".encode()).hexdigest(),
        truncated=False,
        coverage="metadata_only",
    )
    result = format_observation("1234", obs)
    assert "仅取得视频元数据" in result and "未读取字幕" in result
