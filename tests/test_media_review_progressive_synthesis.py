"""Offline contracts for independent chapter synthesis and checkpoint reuse."""

import asyncio
import json
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from astrbot_plugin_yingying_core.contracts import ContextPacket, ModelRequest
from astrbot_plugin_yingying_core.media_review_synthesis import (
    synthesize_media_chapter,
    synthesize_media_review,
)


@pytest.fixture
def synth():
    calls = []
    responses = []

    async def invoke(request, *, admission_check):
        calls.append((request, admission_check))
        return SimpleNamespace(content=json.dumps(responses.pop(0), ensure_ascii=False))

    runtime = SimpleNamespace(
        clock=lambda: 10, context=SimpleNamespace(count_tokens=len),
        gateway=SimpleNamespace(invoke=invoke), token_limits_disabled=False,
    )
    request = ModelRequest(
        command_id="base", purpose="explore", profile="fixture", provider_id="provider",
        model="fixture", output_cap=80, deadline=1000, root_task="review",
        packet=ContextPacket(
            scope="internal/yingying", actor_id="self:yingying", persona_version="persona",
            state_revision=0, kb_revision="kb", token_estimate=10,
            messages=({"role": "user", "content": "base"},),
        ),
    )
    return runtime, request, calls, responses


def _segment(index, *, status="observed", result=None):
    return {
        "segment_index": index,
        "start_ms": index * 1000,
        "end_ms": (index + 1) * 1000,
        "status": status,
        "result": result if result is not None else {
            "visual": {"status": "observed", "observation": f"RAW-OBS-{index:03}"},
        },
    }


def _payload(calls, delimiter):
    return json.loads(calls[-1][0].packet.messages[0]["content"].rsplit(delimiter, 1)[-1])


def test_chapter_uses_retained_modalities_and_real_segment_windows(synth):
    runtime, request, calls, responses = synth
    admission_check = Mock()
    segments = [
        _segment(9, status="failed", result={"sound": {"status": "model_failed", "waveform": {
            "status": "measured", "coverage_ranges_ms": [[8900, 9600]],
            "non_silent_ranges_ms": [[8900, 9600]],
            "tones": [{"start_ms": 8900, "end_ms": 9500, "frequency_hz": 440}],
        }}}),
        _segment(7, status="timeout", result={
            "decoded_range_ms": [6900, 7750],
            "visual": {"status": "observed", "observation": "衣服内侧露出蓝色标志"},
            "dialogue": {"status": "model_timeout", "text": "FAILED-DIALOGUE"},
            "hard_subtitles": {"status": "observed", "text": "OUTSIDE-FRAME", "frame_times_ms": [6900]},
        }),
        _segment(8, result={"visual": {"status": "model_failed", "observation": "FAILED-VISUAL"}}),
    ]
    followup = {"segment_index": 7, "question": "衣服上的蓝色标志具体是什么？", "focus": "visual_detail"}
    responses.append({"summary": "衣服露出标志，后段有实测声音。", "followup": followup})
    chapter = asyncio.run(synthesize_media_chapter(
        runtime, request, review_id="review", chapter_index=3, segments=segments, admission_check=admission_check,
    ))

    assert chapter["range_ms"] == [7000, 9600]
    assert chapter["segment_indices"] == [7, 9]
    assert chapter["followup"] == followup
    assert calls[0][0].command_id.startswith("media-synth:review:chapter-3:")
    assert calls[0][1] is admission_check
    assert admission_check.call_count == 2
    first, second = _payload(calls, "分段观察：")
    assert first["modalities"] == ["visual"]
    assert first["range_ms"] == [7000, 7750]
    assert second["modalities"] == ["sound"]
    assert second["measured_audio"]["non_silent_ranges_ms"] == [[9000, 9600]]
    assert second["measured_audio"]["tones"][0]["start_ms"] == 9000
    prompt = calls[0][0].packet.messages[0]["content"]
    assert "FAILED" not in prompt and "OUTSIDE" not in prompt


@pytest.mark.parametrize("followup", [
    {"segment_index": True, "question": "标志是什么？", "focus": "visual_detail"},
    {"segment_index": 42, "question": "标志是什么？", "focus": "visual_detail"},
    {"segment_index": 1, "question": "标志是什么？", "focus": "unknown"},
    {"segment_index": 1, "question": {"text": "标志是什么？"}, "focus": "visual_detail"},
    {"segment_index": 1, "question": "有没有音乐？", "focus": "sound_detail"},
    {"segment_index": 1, "question": "标志是什么？", "focus": "visual_detail", "range_ms": [900, 1500]},
    {"segment_index": 1, "question": "标志是什么？", "focus": "visual_detail", "range_ms": [1500, 2100]},
    {"segment_index": 1, "question": "标志是什么？", "focus": "visual_detail", "range_ms": [1600, 1500]},
])
def test_chapter_rejects_invalid_followups(synth, followup):
    runtime, request, _, responses = synth
    responses.append({"summary": "镜头出现标志。", "followup": followup})
    segment = _segment(1)
    segment["tracks"] = {"audio": "not_applicable"}
    chapter = asyncio.run(synthesize_media_chapter(
        runtime, request, review_id="review", chapter_index=0, segments=[segment],
    ))
    assert "followup" not in chapter


@pytest.mark.parametrize("video_track", ["applicable", "not_applicable"])
def test_chapter_action_sequence_uses_only_eligible_video_and_in_window_ranges(synth, video_track):
    runtime, request, calls, responses = synth
    segment = _segment(1, status="timeout", result={
        "decoded_range_ms": [1000, 1300],
        "visual": {"status": "observed", "observation": "人物开始举手"},
        "dialogue": {"status": "observed", "text": "等等再走。", "clip_range_ms": [1000, 1300]},
    })
    segment["tracks"] = {"video": video_track}
    if video_track == "not_applicable":
        segment["result"].pop("visual")
    followup = {
        "segment_index": 1, "question": "听到‘等等再走’后，人物是先举手还是先走？",
        "focus": "action_sequence", "range_ms": [1200, 1800],
    }
    responses.append({"summary": "人物之间有对话。", "followup": followup})
    chapter = asyncio.run(synthesize_media_chapter(
        runtime, request, review_id="review", chapter_index=0, segments=[segment],
    ))

    evidence = _payload(calls, "分段观察：")[0]
    assert evidence["range_ms"] == [1000, 1300]
    assert evidence["window_ms"] == [1000, 2000]
    assert ("action_sequence" in evidence["followup_focus"]) == (video_track == "applicable")
    assert chapter.get("followup") == (followup if video_track == "applicable" else None)


def test_chapter_without_evidence_skips_model(synth):
    runtime, request, calls, _ = synth
    chapter = asyncio.run(synthesize_media_chapter(
        runtime, request, review_id="review", chapter_index=0,
        segments=[_segment(5, status="failed", result={"visual": {"status": "model_timeout"}})],
    ))
    assert chapter is None
    assert not calls


def test_whole_review_reuses_checkpoints_and_keeps_final_payload_bounded(synth):
    runtime, request, calls, responses = synth
    segments = [_segment(index) for index in range(188)]
    checkpoints = []
    for start in range(0, len(segments), 6):
        end = min(start + 6, len(segments))
        checkpoints.append({
            "chapter_index": start // 6, "range_ms": [start * 1000, end * 1000],
            "segment_indices": list(range(start, end)), "summary": f"检查点章-{start // 6}",
        } if start != 48 else None)
    checkpoints[1]["followup"] = {"segment_index": 8, "question": "看清标志？", "focus": "visual_detail"}
    review = {
        "id": "review", "supplemental_observations": [
            {"segment_index": 8, "range_ms": [8400, 8900], "question": "看清标志？", "result": {
                "visual": {"status": "observed", "observation": "补看识别出标志"},
            }},
            *[
                {"segment_index": index, "range_ms": [index * 1000, (index + 1) * 1000], "result": {
                    "visual": {"status": "observed", "observation": f"独立手动补看-{index}"},
                }} for index in range(10, 20)
            ],
        ],
    }
    responses.append({"overall_summary": "串联全片。", "events": [
        {"segment_index": 8, "range_ms": [7900, 9000], "modalities": ["visual"], "summary": "可引用事件"},
        {"segment_index": 999, "range_ms": [0, 800], "modalities": ["visual"], "summary": "虚构段落"},
        {"segment_index": 50, "range_ms": [0, 800], "modalities": ["visual"], "summary": "错配时间"},
        {"segment_index": 52, "range_ms": [52000, 52500], "modalities": ["sound"], "summary": "虚构轨道"},
    ]})
    synthesis = asyncio.run(synthesize_media_review(
        runtime, request, review=review, segments=segments, coverage={"status": "partial"},
        chapter_checkpoints=tuple(checkpoints),
        media_identity={"platform": "bilibili", "title": "当前原片"},
    ))

    assert len(calls) == 1
    assert calls[0][0].command_id.startswith("media-synth:review:overall:")
    payload = _payload(calls, "资料：")
    assert len(payload["chapters"]) == len(synthesis["chapters"]) == 31
    assert payload["chapters"][1]["segment_ranges_ms"][2] == [8000, 9000]
    assert {d["segment_index"] for d in payload["sampled_segment_details"]} == {0, 1, *range(48, 54), 186, 187}
    assert payload["media_identity"]["title"] == "当前原片"
    assert payload["segment_count"] == payload["segments_with_evidence"] == 188
    assert payload["supplemental_observations"][0]["visual"] == "补看识别出标志"
    assert synthesis["coverage_status"] == "partial"
    assert len(synthesis["events"]) == 188
    event_by_index = {event["segment_index"]: event for event in synthesis["events"]}
    assert event_by_index[8]["range_ms"] == [8000, 9000]
    assert event_by_index[8]["summary"] == "可引用事件"
    assert 999 not in event_by_index
    assert event_by_index[50]["summary"] != "错配时间"
    assert event_by_index[52]["summary"] != "虚构轨道"


def test_empty_checkpoints_use_bounded_evidence_and_keep_range(synth):
    runtime, request, calls, responses = synth
    segments = [_segment(index) for index in range(188)]
    responses.append({"overall_summary": "所请求区间已有材料。"})
    synthesis = asyncio.run(synthesize_media_review(
        runtime, request, review={"id": "range", "mode": "range"}, segments=segments,
        coverage={"target_range_ms": [1500, 186300]}, chapter_checkpoints=[],
    ))

    assert len(calls) == 1
    assert calls[0][0].command_id.startswith("media-synth:range:overall:")
    payload = _payload(calls, "资料：")
    assert len(payload["sampled_segment_details"]) == 16
    assert payload["sampled_segment_details"][0]["range_ms"] == [1500, 2000]
    assert payload["sampled_segment_details"][-1]["range_ms"] == [186000, 186300]
    assert synthesis["chapters"] == []
    assert synthesis["events"][0]["range_ms"] == [1500, 2000]
    assert synthesis["events"][-1]["range_ms"] == [186000, 186300]


@pytest.mark.parametrize("remaining", [0, 1])
def test_progressive_overall_retries_timeout_only_with_available_budget(synth, remaining):
    runtime, request, calls, responses = synth
    original_invoke = runtime.gateway.invoke

    async def invoke(model_request, *, admission_check):
        if not calls:
            calls.append((model_request, admission_check))
            raise TimeoutError
        return await original_invoke(model_request, admission_check=admission_check)

    runtime.gateway.invoke = invoke
    runtime.gateway.remaining_http_attempts = lambda: remaining
    responses.append({"overall_summary": "复用章节证据完成。"})
    call = synthesize_media_review(
        runtime, request, review={"id": "review"}, segments=[_segment(0)],
        coverage={"status": "partial"}, chapter_checkpoints=[],
    )
    if remaining == 0:
        with pytest.raises(TimeoutError):
            asyncio.run(call)
        assert len(calls) == 1
    else:
        assert asyncio.run(call)["overall_summary"] == "复用章节证据完成。"
        assert len(calls) == 2
        assert calls[1][0].command_id.startswith("media-synth:review:overall-retry:")
        assert "正文最多 350 个字" in calls[1][0].packet.messages[0]["content"]
        assert _payload(calls, "资料：")["segments_with_evidence"] == 1
