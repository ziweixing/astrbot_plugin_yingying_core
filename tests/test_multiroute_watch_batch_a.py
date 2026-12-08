"""Offline & real-FFmpeg regression tests for Multi-Route Watch Batch A."""

from __future__ import annotations

import asyncio
import json
import subprocess
from pathlib import Path
from types import SimpleNamespace

import pytest

from astrbot_plugin_yingying_core.adapters.bilibili_video import VideoPage
from astrbot_plugin_yingying_core.media_review import (
    observe_media_full_baseline,
    sound_coverage_ranges_ms,
)
from astrbot_plugin_yingying_core.media_review_synthesis import (
    format_review_status_text,
    search_review_timeline,
)
from astrbot_plugin_yingying_core.media_timeline import TimeRangeMs
from astrbot_plugin_yingying_core.platform_visit import MessageShareQueue
from astrbot_plugin_yingying_core.store import StoreError
from astrbot_plugin_yingying_core.temporal_media import TemporalInput
from test_autonomous_interest_stage_a import _seed_evidence
from test_f1_accounts import onebot
from test_f2_memory_tool import scripted_http
from test_images_m1 import assistant, setup
from test_media_full_review_batch_b import _budgeted_request
from test_temporal_media_m2 import clips as m2_clips

clips = m2_clips


def _make_dir(base: Path, name: str) -> Path:
    d = base / name
    d.mkdir(parents=True, exist_ok=True)
    return d


def _make_av_clip(
    ffmpeg_path: str,
    out_path: Path,
    *,
    duration_s: int,
    color: str = "red",
    freq: int = 440,
) -> bytes:
    subprocess.run(
        [
            ffmpeg_path,
            "-v",
            "error",
            "-y",
            "-f",
            "lavfi",
            "-i",
            f"color={color}:s=64x48:r=4:d={duration_s}",
            "-f",
            "lavfi",
            "-i",
            f"sine=frequency={freq}:duration={duration_s}",
            "-c:v",
            "mpeg4",
            "-c:a",
            "pcm_s16le",
            str(out_path),
        ],
        capture_output=True,
        check=True,
    )
    return out_path.read_bytes()


def _make_audio_wav(ffmpeg_path: str, out_path: Path, *, duration_s: int, freq: int = 520) -> bytes:
    subprocess.run(
        [
            ffmpeg_path,
            "-v",
            "error",
            "-y",
            "-f",
            "lavfi",
            "-i",
            f"sine=frequency={freq}:duration={duration_s}",
            "-c:a",
            "pcm_s16le",
            str(out_path),
        ],
        capture_output=True,
        check=True,
    )
    return out_path.read_bytes()


def _make_multiscene_control_mkv(ffmpeg_path: str, workdir: Path) -> Path:
    """Create a deterministic 12s real A/V clip: 0-4s red+440Hz, 4-8s blue+silence, 8-12s green+880Hz."""
    p1 = workdir / "scene1.mkv"
    p2 = workdir / "scene2.mkv"
    p3 = workdir / "scene3.mkv"
    for path, expr, color in (
        (p1, "0.6*sin(2*PI*440*t)", "red"),
        (p2, "0", "blue"),
        (p3, "0.6*sin(2*PI*880*t)", "green"),
    ):
        subprocess.run(
            [
                ffmpeg_path,
                "-v",
                "error",
                "-y",
                "-f",
                "lavfi",
                "-i",
                f"color={color}:s=96x64:r=4:d=4",
                "-f",
                "lavfi",
                "-i",
                f"aevalsrc=exprs='{expr}':s=16000:d=4",
                "-c:v",
                "mpeg4",
                "-c:a",
                "pcm_s16le",
                str(path),
            ],
            capture_output=True,
            check=True,
        )
    lst = workdir / "scenes.txt"
    lst.write_text(
        "".join(f"file '{p.as_posix()}'\n" for p in (p1, p2, p3)),
        encoding="utf-8",
    )
    out = workdir / "multiscene_12s.mkv"
    subprocess.run(
        [
            ffmpeg_path,
            "-v",
            "error",
            "-y",
            "-f",
            "concat",
            "-safe",
            "0",
            "-i",
            str(lst),
            "-c",
            "copy",
            str(out),
        ],
        capture_output=True,
        check=True,
    )
    return out


def _ev_row(rt, ev_id: str):
    return rt.repository.connection.execute(
        "SELECT * FROM yy_evidence WHERE id=?", (ev_id,)
    ).fetchone()


def _tool_call(call_id: str, name: str, arguments: dict) -> dict:
    return {
        "role": "assistant",
        "content": "",
        "tool_calls": [
            {
                "id": call_id,
                "type": "function",
                "function": {
                    "name": name,
                    "arguments": json.dumps(arguments, ensure_ascii=False),
                },
            }
        ],
    }


def test_batch_a_range_and_unknown_duration_status_wording():
    range_video = format_review_status_text(
        {
            "status": "complete",
            "mode": "range",
            "target_start_ms": 0,
            "target_end_ms": 20_000,
            "duration_ms": 120_000,
            "observed_segments": 1,
            "total_segments": 1,
            "coverage": {"tracks": {"video": {"status": "applicable"}}},
        }
    )
    assert "0.0s-20.0s" in range_video
    assert "整条" not in range_video and "片尾" not in range_video and "结尾" not in range_video

    range_audio = format_review_status_text(
        {
            "status": "complete",
            "mode": "range",
            "target_start_ms": 20_000,
            "target_end_ms": 40_000,
            "duration_ms": 80_000,
            "observed_segments": 1,
            "total_segments": 1,
            "coverage": {"tracks": {"video": {"status": "not_applicable"}}},
        }
    )
    assert "20.0s-40.0s" in range_audio
    assert "整段" not in range_audio and "结尾" not in range_audio

    unknown_full = format_review_status_text(
        {
            "status": "complete",
            "mode": "full",
            "target_start_ms": 0,
            "target_end_ms": None,
            "duration_ms": None,
            "observed_segments": 1,
            "total_segments": 1,
            "coverage": {"tracks": {"video": {"status": "applicable"}}},
        }
    )
    assert "总时长未知" in unknown_full
    assert "看完了" not in unknown_full and "听完了" not in unknown_full

    range_partial = format_review_status_text(
        {
            "status": "partial",
            "mode": "range",
            "target_start_ms": 10_000,
            "target_end_ms": 30_000,
            "duration_ms": 60_000,
            "observed_segments": 1,
            "total_segments": 2,
            "coverage": {
                "tracks": {"video": {"status": "applicable", "gaps_ms": [[20_000, 30_000]]}}
            },
        }
    )
    assert "10.0s-30.0s" in range_partial and "只完成了所请求区间" in range_partial
    assert "整条" not in range_partial and "整段" not in range_partial


def test_batch_a_timeline_search_head_tail_and_empty_match_contract(tmp_path, monkeypatch, clips):
    # Direct search contract: only segment 0 observed out of 60s video -> tail query must NOT cite segment 0
    partial_review = {
        "id": "rev-head-only",
        "media_platform": "bilibili",
        "media_key": "BV1HEADONLY#cid:1",
        "mode": "full",
        "target_start_ms": 0,
        "target_end_ms": 60_000,
        "duration_ms": 60_000,
        "status": "partial",
        "observed_segments": 1,
        "total_segments": 3,
        "coverage": {
            "status": "partial",
            "duration_ms": 60_000,
            "target_range_ms": [0, 60_000],
            "tracks": {
                "video": {"status": "applicable", "gaps_ms": [[20_000, 60_000]]},
                "audio": {"status": "applicable", "gaps_ms": [[20_000, 60_000]]},
            },
        },
        "synthesis": {
            "overall_summary": "目前仅看了开头红衣人进场。",
            "events": [
                {"segment_index": 0, "range_ms": [0, 20_000], "summary": "片头红衣人进场"}
            ],
            "causal_links": [],
            "ending_twist": "",
        },
        "segments": [
            {
                "segment_index": 0,
                "start_ms": 0,
                "end_ms": 20_000,
                "status": "observed",
                "result": {
                    "status": "observed",
                    "visual": {"status": "observed", "observation": "红衣人从左侧走进大厅"},
                    "dialogue": {"status": "observed", "source": "asr", "text": "欢迎光临"},
                    "sound": {"status": "observed", "observation": "轻微脚步声"},
                    "facts": [{"modality": "frames", "range_ms": [0, 20_000], "text": "红衣人进场"}],
                },
            }
        ],
    }

    tail_res = search_review_timeline(partial_review, question="片尾最后是谁出场了？")
    assert tail_res["match_status"] == "no_match"
    assert tail_res["unmatched_reason"] == "tail_not_observed"
    assert tail_res["matched_segments"] == []
    assert tail_res["matched_events"] == []
    assert tail_res["citations"] == []

    empty_res = search_review_timeline(partial_review, question="紫色直升机是什么时候起飞的？")
    assert empty_res["match_status"] == "no_match"
    assert empty_res["unmatched_reason"] == "no_clue_match"
    assert empty_res["matched_segments"] == []
    assert empty_res["matched_events"] == []
    assert empty_res["citations"] == []

    head_res = search_review_timeline(partial_review, question="开头发生了什么？")
    assert head_res["match_status"] == "matched"
    assert [c["segment_index"] for c in head_res["citations"]] == [0]

    # Legacy review without duration_ms/target_end_ms: tail query must report duration_unknown
    unknown_review = {
        **partial_review,
        "target_end_ms": None,
        "duration_ms": None,
        "coverage": {
            "status": "partial",
            "duration_ms": None,
            "target_range_ms": None,
            "tracks": {"video": {"status": "applicable", "gaps_ms": []}},
        },
    }
    unk_tail = search_review_timeline(unknown_review, question="最后是什么？")
    assert unk_tail["match_status"] == "no_match"
    assert unk_tail["unmatched_reason"] == "duration_unknown"
    assert unk_tail["citations"] == []

    # query_review(..., reinspect=True) without matched segment or range_ms must NOT fall back to seg_rows[0]
    async def run():
        db_dir = _make_dir(tmp_path, "no_fallback")
        rt, pl = await setup(
            db_dir,
            monkeypatch,
            profile_extra={**clips.profile, "media_full_review_enabled": True},
        )
        scope = rt.release_profile.owned_scope
        try:
            clip_bytes = _make_av_clip(clips.profile["ffmpeg_path"], db_dir / "four.mkv", duration_s=4)
            ev = _seed_evidence(rt, evidence_id="ev-nf-1", scope=scope, text="无匹配不兜底测试")
            rev = rt.media_reviews.submit_review(
                scope=scope,
                account_id="official/app-123",
                source_evidence_id=ev["id"],
                media_platform="qq",
                media_key="qq-nf-1",
                duration_ms=4_000,
                window_ms=2_000,
            )
            scripted_http(
                monkeypatch,
                [
                    assistant("第0段红底画面"),
                    assistant("无对白"),
                    assistant("持续音"),
                    assistant("第1段蓝底画面"),
                    assistant("无对白"),
                    assistant("持续音"),
                    assistant(
                        json.dumps(
                            {
                                "overall_summary": "红底变蓝底。",
                                "events": [
                                    {"segment_index": 0, "range_ms": [0, 2000], "summary": "红底"},
                                    {"segment_index": 1, "range_ms": [2000, 4000], "summary": "蓝底"},
                                ],
                                "causal_links": [],
                                "ending_twist": "",
                                "uncertainties": [],
                            },
                            ensure_ascii=False,
                        )
                    ),
                ],
            )
            resolver = lambda _r, s: TemporalInput(
                position=int(s["segment_index"]),
                origin={"kind": "local", "media_type": "video"},
                original=clip_bytes,
                id=f"nf-{s['segment_index']}",
            )
            assert await rt.media_reviews.run_next(segment_source_resolver=resolver) is True
            assert await rt.media_reviews.run_next(segment_source_resolver=resolver) is True

            # Reset HTTP spy so any accidental model call during reinspect fails immediately
            re_calls = scripted_http(monkeypatch, [])
            qa = await rt.media_reviews.query_review(
                rev["id"],
                scope=scope,
                question="白色猫咪去哪了？",
                reinspect=True,
                segment_source_resolver=resolver,
            )
            assert qa["match_status"] == "no_match"
            assert qa["citations"] == []
            assert qa["reinspection"]["status"] == "target_unresolved"
            assert len(re_calls) == 0
        finally:
            await pl.terminate()

    asyncio.run(run())


def test_batch_a_unknown_duration_dynamic_expansion_video_audio_short_and_unresolvable(
    tmp_path, monkeypatch, clips
):
    async def run():
        db_dir = _make_dir(tmp_path, "unk_dur")
        rt, pl = await setup(
            db_dir,
            monkeypatch,
            profile_extra={
                **clips.profile,
                "media_full_review_enabled": True,
                "max_http_attempts": 100,
            },
        )
        scope = rt.release_profile.owned_scope
        try:
            # 1. Unknown duration 6s video with 2s window -> initially 1 seg, expands to 3 segs -> complete!
            vid_6s = _make_av_clip(clips.profile["ffmpeg_path"], db_dir / "v6.mkv", duration_s=6)
            ev1 = _seed_evidence(rt, evidence_id="ev-unk-6s", scope=scope, text="未知时长6秒视频")
            rev1 = rt.media_reviews.submit_review(
                scope=scope,
                account_id="official/app-123",
                source_evidence_id=ev1["id"],
                media_platform="qq",
                media_key="qq-unk-6s",
                duration_ms=None,
                window_ms=2_000,
            )
            assert rev1["total_segments"] == 1

            scripted_http(
                monkeypatch,
                [
                    assistant("第0段红底"),
                    assistant("无对白"),
                    assistant("440Hz纯音"),
                    assistant("第1段红底"),
                    assistant("无对白"),
                    assistant("440Hz纯音"),
                    assistant("第2段红底"),
                    assistant("无对白"),
                    assistant("440Hz纯音"),
                    assistant(
                        json.dumps(
                            {
                                "overall_summary": "全长6秒分段看完。",
                                "events": [{"segment_index": 2, "range_ms": [4000, 6000], "summary": "片尾"}],
                                "causal_links": [],
                                "ending_twist": "",
                                "uncertainties": [],
                            },
                            ensure_ascii=False,
                        )
                    ),
                ],
            )
            res1 = lambda _r, s: TemporalInput(
                position=int(s["segment_index"]),
                origin={"kind": "local", "media_type": "video"},
                original=vid_6s,
                id=f"u6-{s['segment_index']}",
            )
            assert await rt.media_reviews.run_next(segment_source_resolver=res1) is True
            mid1 = rt.media_reviews.get_review(rev1["id"], scope=scope)
            assert mid1["duration_ms"] == 6_000
            assert mid1["total_segments"] == 3
            assert mid1["status"] == "running"

            assert await rt.media_reviews.run_next(segment_source_resolver=res1) is True
            assert await rt.media_reviews.run_next(segment_source_resolver=res1) is True
            done1 = rt.media_reviews.get_review(rev1["id"], scope=scope)
            assert done1["status"] == "complete"
            assert done1["observed_segments"] == 3
            assert done1["coverage"]["tracks"]["video"]["gaps_ms"] == []
            assert "按分段看完了" in done1["status_text"]

            # 2. Unknown duration pure audio 4s with 2s window -> expands to 2 segs -> complete!
            aud_4s = _make_audio_wav(clips.profile["ffmpeg_path"], db_dir / "a4.wav", duration_s=4)
            ev2 = _seed_evidence(rt, evidence_id="ev-unk-a4", scope=scope, text="未知时长4秒音频")
            rev2 = rt.media_reviews.submit_review(
                scope=scope,
                account_id="official/app-123",
                source_evidence_id=ev2["id"],
                media_platform="qq",
                media_key="qq-unk-a4",
                duration_ms=None,
                window_ms=2_000,
            )
            scripted_http(
                monkeypatch,
                [
                    assistant("前半台词"),
                    assistant("前半声音"),
                    assistant("后半台词"),
                    assistant("后半声音"),
                    assistant(
                        json.dumps(
                            {
                                "overall_summary": "4秒纯音频听完。",
                                "events": [{"segment_index": 1, "range_ms": [2000, 4000], "summary": "尾段"}],
                                "causal_links": [],
                                "ending_twist": "",
                                "uncertainties": [],
                            },
                            ensure_ascii=False,
                        )
                    ),
                ],
            )
            res2 = lambda _r, s: TemporalInput(
                position=int(s["segment_index"]),
                origin={"kind": "local", "media_type": "audio"},
                original=aud_4s,
                id=f"ua4-{s['segment_index']}",
            )
            assert await rt.media_reviews.run_next(segment_source_resolver=res2) is True
            assert await rt.media_reviews.run_next(segment_source_resolver=res2) is True
            done2 = rt.media_reviews.get_review(rev2["id"], scope=scope)
            assert done2["status"] == "complete"
            assert done2["total_segments"] == 2
            assert "听完了" in done2["status_text"]

            # 3. Unknown duration shorter than initial window (2s < 10s window) -> narrows seg 0 to 2s -> complete!
            vid_2s = _make_av_clip(clips.profile["ffmpeg_path"], db_dir / "v2.mkv", duration_s=2)
            ev3 = _seed_evidence(rt, evidence_id="ev-unk-2s", scope=scope, text="短于首窗")
            rev3 = rt.media_reviews.submit_review(
                scope=scope,
                account_id="official/app-123",
                source_evidence_id=ev3["id"],
                media_platform="qq",
                media_key="qq-unk-2s",
                duration_ms=None,
                window_ms=10_000,
            )
            scripted_http(
                monkeypatch,
                [
                    assistant("2秒红底"),
                    assistant("无对白"),
                    assistant("440Hz"),
                    assistant(
                        json.dumps(
                            {
                                "overall_summary": "2秒短片。",
                                "events": [{"segment_index": 0, "range_ms": [0, 2000], "summary": "全片"}],
                                "causal_links": [],
                                "ending_twist": "",
                                "uncertainties": [],
                            },
                            ensure_ascii=False,
                        )
                    ),
                ],
            )
            res3 = lambda _r, s: TemporalInput(
                position=0,
                origin={"kind": "local", "media_type": "video"},
                original=vid_2s,
                id="u2-0",
            )
            assert await rt.media_reviews.run_next(segment_source_resolver=res3) is True
            done3 = rt.media_reviews.get_review(rev3["id"], scope=scope)
            assert done3["status"] == "complete"
            assert done3["duration_ms"] == 2_000
            assert done3["segments"][0]["end_ms"] == 2_000

            # 4. Unresolvable duration stays partial with unknown-duration status
            ev4 = _seed_evidence(rt, evidence_id="ev-unk-fail", scope=scope, text="无法探明时长")
            rev4 = rt.media_reviews.submit_review(
                scope=scope,
                account_id="official/app-123",
                source_evidence_id=ev4["id"],
                media_platform="qq",
                media_key="qq-unk-fail",
                duration_ms=None,
                window_ms=2_000,
            )
            assert await rt.media_reviews.run_next(
                segment_source_resolver=lambda _r, _s: TemporalInput(
                    position=0,
                    origin={"kind": "local", "media_type": "video"},
                    original=b"not-a-valid-media-container",
                    id="bad-0",
                )
            ) is True
            part4 = rt.media_reviews.get_review(rev4["id"], scope=scope)
            assert part4["duration_ms"] is None
            assert part4["status"] in ("partial", "failed")
            assert "看完了" not in part4["status_text"]
        finally:
            await pl.terminate()

    asyncio.run(run())


def test_batch_a_unified_waveform_coverage_consistency(tmp_path, monkeypatch, clips):
    assert sound_coverage_ranges_ms(
        {
            "status": "observed",
            "clip_range_ms": [0, 20_000],
            "waveform": {"status": "measured", "coverage_ranges_ms": [[0, 12_000]]},
        }
    ) == [[0, 12_000]]
    assert sound_coverage_ranges_ms(
        {
            "status": "observed",
            "clip_range_ms": [0, 20_000],
            "waveform": {"status": "no_samples", "coverage_ranges_ms": []},
        }
    ) == []
    assert sound_coverage_ranges_ms(
        {
            "status": "observed",
            "clip_range_ms": [0, 20_000],
            "waveform": {"status": "unreadable", "coverage_ranges_ms": []},
        }
    ) == []

    # Verify observe_media_full_baseline and MediaReviewManager produce identical audio gaps
    async def run():
        import astrbot_plugin_yingying_core.media_review as mr

        db_dir = _make_dir(tmp_path, "cov_parity")
        rt, pl = await setup(
            db_dir,
            monkeypatch,
            profile_extra={**clips.profile, "media_full_review_enabled": True},
        )
        scope = rt.release_profile.owned_scope
        try:
            async def fake_observe(runtime, request, *, item, window_plan, admission_check, **kwargs):
                return {
                    "index": 0,
                    "pending_modalities": [],
                    "planned_range_ms": [0, 20_000],
                    "decoded_range_ms": [0, 20_000],
                    "duration_ms": 20_000,
                    "status": "observed",
                    "tracks": {"video": "applicable", "audio": "applicable", "subtitle": "not_applicable"},
                    "visual": {"status": "observed", "observation": "ok", "frame_times_ms": [0, 2000]},
                    "dialogue": {"source": "asr", "status": "observed", "cues": [], "text": "ok", "clip_range_ms": [0, 20_000]},
                    "sound": {
                        "status": "observed",
                        "observation": "有声",
                        "clip_range_ms": [0, 20_000],
                        "waveform": {
                            "status": "measured",
                            "coverage_ranges_ms": [[0, 15_000]],
                            "unmeasured_ranges_ms": [[15_000, 20_000]],
                            "padding_ranges_ms": [],
                            "silence_ranges_ms": [],
                            "non_silent_ranges_ms": [[0, 15_000]],
                            "tones": [],
                        },
                    },
                    "hard_subtitles": None,
                    "facts": [],
                }

            req = _budgeted_request(rt, command_id="parity-1", root_task="task-parity")
            monkeypatch.setattr(mr, "observe_media_segment", fake_observe)
            base_res = await observe_media_full_baseline(
                rt,
                req,
                item_factory=lambda _w: TemporalInput(
                    position=0, origin={"kind": "local", "media_type": "video"}, original=b"x", id="p0"
                ),
                duration_ms=20_000,
                admission_check=lambda: None,
                synthesis_done=True,
            )
            assert base_res["coverage"]["status"] == "partial"
            assert base_res["coverage"]["tracks"]["audio"]["gaps_ms"] == [[15_000, 20_000]]

            import astrbot_plugin_yingying_core.media_review_jobs as mrj

            monkeypatch.setattr(mrj, "observe_media_segment", fake_observe)
            ev = _seed_evidence(rt, evidence_id="ev-par-1", scope=scope, text="覆盖口径一致性")
            rev = rt.media_reviews.submit_review(
                scope=scope,
                account_id="official/app-123",
                source_evidence_id=ev["id"],
                media_platform="qq",
                media_key="qq-par-1",
                duration_ms=20_000,
                window_ms=20_000,
            )
            assert await rt.media_reviews.run_next(
                segment_source_resolver=lambda _r, _s: TemporalInput(
                    position=0, origin={"kind": "local", "media_type": "video"}, original=b"x", id="p0"
                )
            ) is True
            done = rt.media_reviews.get_review(rev["id"], scope=scope)
            assert done["coverage"]["status"] == "partial"
            assert done["coverage"]["tracks"]["audio"]["gaps_ms"] == base_res["coverage"]["tracks"]["audio"]["gaps_ms"]
        finally:
            await pl.terminate()

    asyncio.run(run())


def test_batch_a_foreground_reinspect_deadline_splitting_and_tool_stall(tmp_path, monkeypatch, clips):
    async def run():
        db_dir = _make_dir(tmp_path, "reinspect_budget")
        rt, pl = await setup(
            db_dir,
            monkeypatch,
            profile_extra={
                **clips.profile,
                "media_full_review_enabled": True,
                "max_http_attempts": 100,
            },
        )
        scope = rt.release_profile.owned_scope
        try:
            clip_bytes = _make_av_clip(clips.profile["ffmpeg_path"], db_dir / "fifty.mkv", duration_s=50)
            ev = _seed_evidence(rt, evidence_id="ev-fg-1", scope=scope, text="前台补看预算与拆窗")
            rev = rt.media_reviews.submit_review(
                scope=scope,
                account_id="official/app-123",
                source_evidence_id=ev["id"],
                media_platform="qq",
                media_key="qq-fg-50s",
                duration_ms=50_000,
                window_ms=20_000,
            )
            # Populate seg 0..2 directly as observed so we can test query_review cleanly
            with rt.repository.transaction() as conn:
                for idx, (s_ms, e_ms) in enumerate([(0, 20_000), (20_000, 40_000), (40_000, 50_000)]):
                    res_obj = {
                        "status": "observed",
                        "visual": {"status": "observed", "observation": f"第{idx}段画面"},
                        "dialogue": {"status": "observed", "source": "asr", "text": f"第{idx}段台词"},
                        "sound": {"status": "observed", "observation": f"第{idx}段声音"},
                        "facts": [{"modality": "frames", "range_ms": [s_ms, e_ms], "text": f"段{idx}"}],
                    }
                    conn.execute(
                        "UPDATE yy_media_review_segments SET status='observed',tracks_json=?,result_json=? WHERE review_id=? AND segment_index=?",
                        (
                            json.dumps({"video": "applicable", "audio": "applicable", "subtitle": "not_applicable"}),
                            json.dumps(res_obj, ensure_ascii=False),
                            rev["id"],
                            idx,
                        ),
                    )
                conn.execute(
                    "UPDATE yy_media_review_jobs SET status='complete' WHERE id=?",
                    (rev["id"],),
                )

            resolver = lambda _r, s: TemporalInput(
                position=int(s["segment_index"]),
                origin={"kind": "local", "media_type": "video"},
                original=clip_bytes,
                id=f"fg-{s['segment_index']}",
            )

            # 1. > 40s foreground reinspect rejected immediately with 0 model calls
            calls_big = scripted_http(monkeypatch, [])
            big_res = await rt.media_reviews.query_review(
                rev["id"],
                scope=scope,
                question="重看0到45秒",
                range_ms=(0, 45_000),
                reinspect=True,
                segment_source_resolver=resolver,
            )
            assert big_res["reinspection"]["status"] == "range_too_large_for_foreground"
            assert big_res["reinspection"]["suggested_action"] == "start_range_review"
            assert len(calls_big) == 0

            # 2. Insufficient remaining conversation deadline (< 15s reserve + 5s work = 20s) rejected with 0 calls
            calls_tight = scripted_http(monkeypatch, [])
            tight_res = await rt.media_reviews.query_review(
                rev["id"],
                scope=scope,
                question="重看10到20秒",
                range_ms=(10_000, 20_000),
                reinspect=True,
                segment_source_resolver=resolver,
                deadline_ms=rt.clock() + 18_000,
            )
            assert tight_res["reinspection"]["status"] == "time_unavailable"
            assert tight_res["reinspection"]["reason"] == "CONVERSATION_DEADLINE_INSUFFICIENT"
            assert len(calls_tight) == 0

            # 3. 25s cross-segment range (10_000..35_000) splits into 2 windows, intersects frames & waveforms
            calls_split = scripted_http(
                monkeypatch,
                [
                    assistant("窗1画面"),
                    assistant("窗1台词"),
                    assistant("窗1声音"),
                    assistant("窗2画面"),
                    assistant("窗2台词"),
                    assistant("窗2声音"),
                ],
            )
            split_res = await rt.media_reviews.query_review(
                rev["id"],
                scope=scope,
                question="看看10到35秒",
                range_ms=(10_000, 35_000),
                reinspect=True,
                frame_count=3,
                segment_source_resolver=resolver,
                deadline_ms=rt.clock() + 60_000,
            )
            assert len(calls_split) == 6
            re_info = split_res["reinspection"]
            assert re_info["status"] == "observed"
            assert re_info["planned_range_ms"] == [10_000, 35_000]
            assert len(re_info["windows"]) == 2
            assert re_info["windows"][0]["planned_range_ms"] == [10_000, 30_000]
            assert re_info["windows"][1]["planned_range_ms"] == [30_000, 35_000]
            assert all(10_000 <= t < 35_000 for t in re_info["visual"]["frame_times_ms"])
            for wf_rng in re_info["sound"]["waveform"]["coverage_ranges_ms"]:
                assert wf_rng[0] >= 10_000 and wf_rng[1] <= 35_000

            # 4. _handle_media_review_tool returns progress=False when match_status == "no_match"
            payload, progress = await rt._handle_media_review_tool(
                {"action": "query", "review_id": rev["id"], "question": "不存在的太空船"},
                job={"scope": scope},
                source=_ev_row(rt, ev["id"]),
                identity_snapshot=None,
                media_rows={},
                deadline_ms=rt.clock() + 60_000,
            )
            assert payload["match_status"] == "no_match"
            assert progress is False
        finally:
            await pl.terminate()

    asyncio.run(run())


def test_batch_a_explicit_p3_unpreviewed_status_and_scope_isolation(tmp_path, monkeypatch, clips):
    class FakeBilibiliP3:
        uid = "999"

        async def verify(self):
            return self.uid

        async def resolve_target(self, url: str):
            return "BV1P3TEST001", 3

    async def run():
        # 1. platform_unavailable when share_visits is None
        db_dir1 = _make_dir(tmp_path, "p3_no_platform")
        rt1, pl1 = await setup(
            db_dir1,
            monkeypatch,
            profile_extra={**clips.profile, "media_full_review_enabled": True},
        )
        scope1 = rt1.release_profile.owned_scope
        try:
            rt1.share_visits = None
            ev_p3 = _seed_evidence(
                rt1,
                evidence_id="ev-p3-noplat",
                scope=scope1,
                text="帮我完整看这集 https://www.bilibili.com/video/BV1P3TEST001?p=3",
            )
            payload, prog = await rt1._handle_media_review_tool(
                {"action": "start"},
                job={"scope": scope1},
                source=_ev_row(rt1, ev_p3["id"]),
                identity_snapshot=None,
                media_rows={},
            )
            assert payload["status"] == "platform_unavailable"
            assert prog is False
        finally:
            await pl1.terminate()

        # 2. preread_not_allowed (scope not in allowlist), waiting_preview (ready/running), and daily budget exceeded
        db_dir2 = _make_dir(tmp_path, "p3_gated")
        rt2, pl2 = await setup(
            db_dir2,
            monkeypatch,
            profile_extra={
                **clips.profile,
                "media_full_review_enabled": True,
                "link_preread_enabled": True,
                "link_preread_allowed_scopes": ("napcat/bot-2/group/group-456",),
                "link_preread_daily_limit": 1,
            },
        )
        scope2 = rt2.release_profile.owned_scope
        allowed_scope = "napcat/bot-2/group/group-456"
        try:
            rt2.share_visits = MessageShareQueue(rt2, FakeBilibiliP3())
            # 2a. Scope not allowed -> preread_not_allowed
            ev_deny = _seed_evidence(
                rt2,
                evidence_id="ev-p3-deny",
                scope=scope2,
                text="看看 P3 https://www.bilibili.com/video/BV1P3TEST001?p=3",
            )
            deny_payload, _ = await rt2._handle_media_review_tool(
                {"action": "start"},
                job={"scope": scope2},
                source=_ev_row(rt2, ev_deny["id"]),
                identity_snapshot=None,
                media_rows={},
            )
            assert deny_payload["status"] == "preread_not_allowed"
            assert deny_payload["reason"] == "PREREAD_SCOPE_NOT_ALLOWED"

            # 2b. Seed an active P1 review in allowed_scope and verify P3 never receives P1!
            ev_p1 = _seed_evidence(
                rt2,
                evidence_id="ev-p1-other",
                scope=allowed_scope,
                text="P1 https://www.bilibili.com/video/BV1P3TEST001?p=1",
            )
            p1_rev = rt2.media_reviews.submit_review(
                scope=allowed_scope,
                account_id="",
                source_evidence_id=ev_p1["id"],
                media_platform="bilibili",
                media_key="BV1P3TEST001#cid:1001",
                duration_ms=20_000,
            )
            ev_p3_allow = _seed_evidence(
                rt2,
                evidence_id="ev-p3-wait",
                scope=allowed_scope,
                text="只看第三集 https://www.bilibili.com/video/BV1P3TEST001?p=3",
            )
            selection, _ = rt2.share_visits.request_observation(
                _ev_row(rt2, ev_p3_allow["id"]), "只看第三集",
            )
            assert selection["status"] == "pending"
            wait_payload, _ = await rt2._handle_media_review_tool(
                {"action": "start"},
                job={"scope": allowed_scope},
                source=_ev_row(rt2, ev_p3_allow["id"]),
                identity_snapshot=None,
                media_rows={},
            )
            assert wait_payload["status"] == "waiting_preview"
            # status with P1's review_id while message asks explicit P3 remains isolated
            stat_payload, _ = await rt2._handle_media_review_tool(
                {"action": "status", "review_id": p1_rev["id"]},
                job={"scope": allowed_scope},
                source=_ev_row(rt2, ev_p3_allow["id"]),
                identity_snapshot=None,
                media_rows={},
            )
            assert stat_payload == {"status": "review_not_found"}

            # 2c. Once task finishes/is absent and daily limit (1) is exhausted -> PREREAD_BUDGET_EXCEEDED
            with rt2.repository.transaction() as conn:
                conn.execute("UPDATE yy_tasks SET state='failed' WHERE scope=?", (allowed_scope,))
                conn.execute("UPDATE yy_jobs SET state='failed' WHERE kind='bilibili_share_visit'")
            ev_p4 = _seed_evidence(
                rt2,
                evidence_id="ev-p4-budget",
                scope=allowed_scope,
                text="看看 P4 https://www.bilibili.com/video/BV1P3TEST001?p=4",
            )
            budget_payload, _ = await rt2._handle_media_review_tool(
                {"action": "start"},
                job={"scope": allowed_scope},
                source=_ev_row(rt2, ev_p4["id"]),
                identity_snapshot=None,
                media_rows={},
            )
            assert budget_payload["status"] == "preread_not_allowed"
            assert budget_payload["reason"] == "PREREAD_BUDGET_EXCEEDED"
        finally:
            await pl2.terminate()

    asyncio.run(run())


def test_batch_a_fixed_source_multiframe_baseline_control_fixture(tmp_path, monkeypatch, clips):
    """Fixed real-FFmpeg 12s multi-scene baseline: verify real PTS frames, silence, and tone truth."""
    async def run():
        db_dir = _make_dir(tmp_path, "baseline_ctrl")
        rt, pl = await setup(
            db_dir,
            monkeypatch,
            profile_extra={
                **clips.profile,
                "media_full_review_enabled": True,
                "max_http_attempts": 100,
            },
        )
        try:
            mkv_path = _make_multiscene_control_mkv(clips.profile["ffmpeg_path"], db_dir)
            mkv_bytes = mkv_path.read_bytes()
            req = _budgeted_request(rt, command_id="ctrl-base-1", root_task="task-ctrl")

            calls = scripted_http(
                monkeypatch,
                [
                    assistant("0-4s红底、4-8s蓝底、8-12s绿底"),
                    assistant("全片无对白"),
                    assistant("前段稳定440Hz、中段静音、后段稳定880Hz"),
                ],
            )
            res = await observe_media_full_baseline(
                rt,
                req,
                item_factory=lambda w: TemporalInput(
                    position=w["index"],
                    origin={"kind": "local", "media_type": "video"},
                    original=mkv_bytes,
                    id="ctrl-12s",
                ),
                duration_ms=12_000,
                window_ms=12_000,
                admission_check=lambda: None,
                synthesis_done=True,
            )
            assert len(calls) == 3
            seg = res["segments"][0]
            ft = seg["visual"]["frame_times_ms"]
            assert len(ft) >= 3
            assert all(0 <= t < 12_000 for t in ft)
            assert seg["visual"]["max_frame_gap_ms"] is not None and seg["visual"]["max_frame_gap_ms"] > 0

            wf = seg["sound"]["waveform"]
            assert wf["status"] == "measured"
            assert any(abs(t["frequency_hz"] - 440.0) <= 2.0 for t in wf["tones"])
            assert any(abs(t["frequency_hz"] - 880.0) <= 2.0 for t in wf["tones"])
            assert any(s[0] <= 4_500 and s[1] >= 7_500 for s in wf["silence_ranges_ms"])
            assert res["coverage"]["status"] == "complete"
        finally:
            await pl.terminate()

    asyncio.run(run())
