"""Offline & real-FFmpeg regression tests for Batch A: preview endpoints and integer-ms timeline."""

import asyncio
from datetime import datetime
import json
import math
import shutil
import subprocess
from types import SimpleNamespace

import pytest

from astrbot_plugin_yingying_core.adapters.bilibili_video import MediaWindow
from astrbot_plugin_yingying_core.audience_sharing import build_reading_coverage_summary
from astrbot_plugin_yingying_core.contracts import ContextPacket, ModelRequest
from astrbot_plugin_yingying_core.media_timeline import (
    MAX_ROUNDING_TOLERANCE_MS,
    TimeRangeMs,
    compute_gaps_ms,
    evaluate_coverage,
    merge_intervals_ms,
)
from astrbot_plugin_yingying_core.platform_visit import (
    observe_full_video,
    observe_video_preview,
    sampling_windows,
    window_observation_material,
)
from astrbot_plugin_yingying_core.temporal_media import TemporalInput
from test_f2_memory_tool import scripted_http
from test_images_m1 import assistant, setup
from test_temporal_media_m2 import RGB_frames, assert_sound, clips as clips_fixture

clips = clips_fixture


def test_batch_a_sampling_windows_absolute_endpoints_and_unknown_duration():
    for unknown in (None, 0, -5, "bad", float("nan"), float("inf")):
        wins = sampling_windows(unknown)
        assert len(wins) == 1
        assert (wins[0]["start"], wins[0]["end"]) == (0.0, 20.0)
        assert wins[0]["frame_count"] == 4

    short = sampling_windows(8.5)
    assert [(w["start"], w["end"]) for w in short] == [(0.0, 8.5)]

    exact = sampling_windows(20.0)
    assert [(w["start"], w["end"]) for w in exact] == [(0.0, 20.0)]

    w3744 = sampling_windows(3744.64)
    assert [(w["start"], w["end"]) for w in w3744] == [
        (0.0, 20.0),
        (1238.213, 1258.213),
        (2486.427, 2506.427),
    ]
    assert all(w["end"] > w["start"] and w["frame_count"] == 4 for w in w3744)
    assert observe_full_video is observe_video_preview


def test_batch_a_media_timeline_intervals_tolerance_and_coverage_evaluation():
    r1 = TimeRangeMs.from_seconds(0.0, 20.0)
    assert r1.to_list() == [0, 20000]
    assert r1.to_seconds() == [0.0, 20.0]
    assert r1.duration_ms == 20000
    assert TimeRangeMs(0, 25000).clamp(18500) == TimeRangeMs(0, 18500)
    assert TimeRangeMs(1000, 2000).clamp(500) is None

    with pytest.raises(ValueError):
        TimeRangeMs(100, 100)
    with pytest.raises(ValueError):
        TimeRangeMs(True, 100)  # type: ignore[arg-type]

    merged = merge_intervals_ms(
        [(20050, 40000), (0, 20000), (39500, 50000)],
        tolerance_ms=50,
    )
    assert merged == [TimeRangeMs(0, 50000)]

    # Broken segments separated beyond rounding tolerance cannot be passed off as complete.
    with pytest.raises(ValueError, match="ROUNDING_TOLERANCE_EXCEEDED"):
        merge_intervals_ms([(0, 20000), (25000, 40000)], tolerance_ms=MAX_ROUNDING_TOLERANCE_MS + 1)

    gaps = compute_gaps_ms(TimeRangeMs(0, 60000), [(0, 20000), (40000, 59950)], tolerance_ms=50)
    assert gaps == [TimeRangeMs(20000, 40000)]

    # 1. Preview mode never marks full-review complete.
    preview_eval = evaluate_coverage(
        duration_ms=20000,
        target_range_ms=TimeRangeMs(0, 20000),
        tracks={
            "video": {"status": "applicable", "covered_ms": [(0, 20000)], "valid_observations": 1},
            "audio": {"status": "applicable", "covered_ms": [(0, 20000)], "valid_observations": 1},
        },
        mode="preview",
        synthesis_done=True,
    )
    assert preview_eval["status"] == "preview"

    # 2. Unknown track blocks complete.
    unknown_eval = evaluate_coverage(
        duration_ms=20000,
        target_range_ms=TimeRangeMs(0, 20000),
        tracks={
            "video": {"status": "applicable", "covered_ms": [(0, 20000)], "valid_observations": 1},
            "audio": {"status": "unknown", "reason": "stream_probe_failed"},
        },
        mode="full",
        synthesis_done=True,
    )
    assert unknown_eval["status"] == "partial"

    # 3. Missing gap makes it partial.
    gap_eval = evaluate_coverage(
        duration_ms=60000,
        target_range_ms=TimeRangeMs(0, 60000),
        tracks={
            "video": {
                "status": "applicable",
                "covered_ms": [(0, 20000), (40000, 60000)],
                "valid_observations": 2,
            },
            "subtitle": {"status": "not_applicable", "reason": "no_subtitle_track"},
        },
        mode="full",
        synthesis_done=True,
    )
    assert gap_eval["status"] == "partial"
    assert gap_eval["tracks"]["video"]["gaps_ms"] == [[20000, 40000]]

    # 4. Audio-only full coverage + synthesis_done -> complete.
    audio_complete = evaluate_coverage(
        duration_ms=20000,
        target_range_ms=TimeRangeMs(0, 20000),
        tracks={
            "video": {"status": "not_applicable", "reason": "audio_only"},
            "audio": {"status": "applicable", "covered_ms": [(0, 20000)], "valid_observations": 1},
            "subtitle": {"status": "not_applicable", "reason": "no_subtitle_track"},
        },
        mode="full",
        synthesis_done=True,
    )
    assert audio_complete["status"] == "complete"


def test_batch_a_preview_coverage_summary_excludes_failed_windows():
    mat = window_observation_material(
        [({"start": 0.0, "end": 20.0}, None, {"status": "observed"})],
        None,
    )
    assert mat["coverage_mode"] == "preview"

    cov = build_reading_coverage_summary(
        duration=3744.64,
        transcript=None,
        windows=[
            (
                {"start": 0.0, "end": 20.0},
                None,
                {"status": "observed", "inspection_window": [0.0, 20.0]},
            ),
            (
                {"start": 1238.213, "end": 1258.213},
                None,
                {"status": "range_unavailable", "duration": 3744.64},
            ),
            (
                {"start": 2486.427, "end": 2506.427},
                None,
                {"status": "observed", "inspection_window": [2486.427, 2506.427]},
            ),
        ],
    )
    assert cov["coverage_mode"] == "preview"
    assert cov["observed_segments"] == [[0.0, 20.0], [2486.43, 2506.43]]
    assert cov["uncovered_ranges"] == [[20.0, 2486.43], [2506.43, 3744.64]]


def test_batch_a_long_video_later_windows_real_ffmpeg_pts_decode(tmp_path, monkeypatch, clips):
    ffmpeg = shutil.which("ffmpeg")
    if not ffmpeg:
        pytest.skip("Test requires ffmpeg on PATH")

    def build_shifted_mkv(name: str, color: str, freq: int, offset_s: float) -> bytes:
        out = tmp_path / f"{name}.mkv"
        subprocess.run(
            [
                ffmpeg,
                "-v",
                "error",
                "-y",
                "-f",
                "lavfi",
                "-i",
                f"color={color}:s=64x48:r=4:d=20",
                "-f",
                "lavfi",
                "-i",
                f"sine=frequency={freq}:duration=20",
                "-output_ts_offset",
                f"{offset_s:.6f}",
                "-c:v",
                "mpeg4",
                "-c:a",
                "pcm_s16le",
                "-f",
                "matroska",
                str(out),
            ],
            capture_output=True,
            check=True,
        )
        return out.read_bytes()

    async def run():
        runtime, plugin = await setup(tmp_path, monkeypatch, profile_extra=clips.profile)
        try:
            windows = sampling_windows(3744.64)
            w1_opts, w2_opts = windows[1], windows[2]
            w1_bytes = build_shifted_mkv("w1", "green", 520, w1_opts["start"])
            w2_bytes = build_shifted_mkv("w2", "red", 880, w2_opts["start"])

            calls = scripted_http(
                monkeypatch,
                [
                    assistant("中段画面绿色"),
                    assistant("中段无台词"),
                    assistant("中段有持续音"),
                    assistant("后段画面红色"),
                    assistant("后段无台词"),
                    assistant("后段高音调"),
                ],
            )
            scope = runtime.release_profile.owned_scope
            day = datetime.fromtimestamp(
                runtime.clock() / 1000, runtime.gateway.timezone
            ).date().isoformat()
            runtime.gateway.configure_bucket(period=day, category="total", limit=None)
            runtime.gateway.configure_bucket(
                period=day, category="purpose:chat", limit=None
            )
            runtime.gateway.configure_bucket(
                period="batch-a-long-task", category="task", limit=None
            )
            req = ModelRequest(
                command_id="batch-a-long-windows",
                purpose="chat",
                profile="m2-chat-v1",
                provider_id=runtime.provider_id,
                model=runtime.model,
                packet=ContextPacket(
                    scope=scope,
                    actor_id="self:yingying",
                    persona_version=runtime.current_persona().version,
                    state_revision=0,
                    kb_revision="not_verified",
                    evidence_refs=(),
                    messages=({"role": "user", "content": "查看长视频后两段"},),
                    token_estimate=64,
                ),
                output_cap=None,
                deadline=runtime.clock() + 120_000,
                root_task="batch-a-long-task",
            )

            obs1 = await runtime.media.observe_media(
                req,
                item=TemporalInput(
                    position=1,
                    origin={"kind": "bilibili", "media_type": "video", "delivery": "dash"},
                    original=None,
                    id="batch-a-w1",
                    window=MediaWindow(
                        duration=3744.64,
                        end=w1_opts["end"],
                        original=w1_bytes,
                        tracks={"video": "applicable", "audio": "applicable"},
                    ),
                ),
                options=w1_opts,
                admission_check=lambda: None,
            )
            obs2 = await runtime.media.observe_media(
                req,
                item=TemporalInput(
                    position=2,
                    origin={"kind": "bilibili", "media_type": "video", "delivery": "dash"},
                    original=None,
                    id="batch-a-w2",
                    window=MediaWindow(
                        duration=3744.64,
                        end=w2_opts["end"],
                        original=w2_bytes,
                        tracks={"video": "applicable", "audio": "applicable"},
                    ),
                ),
                options=w2_opts,
                admission_check=lambda: None,
            )

            assert obs1["status"] == "observed"
            assert obs2["status"] == "observed"
            assert 1238.0 <= obs1["inspection_window"][0] <= 1239.0
            assert 1258.0 <= obs1["inspection_window"][1] <= 1259.0
            assert 2486.0 <= obs2["inspection_window"][0] <= 2487.0
            assert 2506.0 <= obs2["inspection_window"][1] <= 2507.0

            ft1 = obs1["modalities"]["frames"]["frame_times"]
            ft2 = obs2["modalities"]["frames"]["frame_times"]
            assert len(ft1) == 4 and all(1238.2 <= t < 1258.3 for t in ft1)
            assert len(ft2) == 4 and all(2486.4 <= t < 2506.5 for t in ft2)
            assert all(
                1238.0 <= t <= 1258.5
                for t in obs1["modalities"]["audio"]["clip_range"]
            )
            assert all(
                2486.0 <= t <= 2506.5
                for t in obs2["modalities"]["audio"]["clip_range"]
            )

            # Check actual wire frames & audio
            green_px = RGB_frames(calls[0])
            red_px = RGB_frames(calls[3])
            assert green_px[0][1][1] > green_px[0][1][0] + 60
            assert red_px[0][1][0] > red_px[0][1][1] + 100
            assert_sound(calls[2], "audio-fixture")
            assert_sound(calls[5], "audio-fixture")

            # Structured integer-ms timeline envelope
            tl1 = obs1["timeline"]
            assert tl1["duration_ms"] == 3744640
            assert tl1["planned_range_ms"] == [1238213, 1258213]
            assert tl1["tracks"]["video"] == "applicable"
            assert tl1["tracks"]["audio"] == "applicable"
            assert tl1["tracks"]["subtitle"] == "not_applicable"
            frames_env = tl1["modalities"]["frames"]
            assert frames_env["model_input"]["frame_times_ms"] == [round(t * 1000) for t in ft1]
            assert frames_env["model_input"]["max_frame_gap_ms"] > 0
            assert frames_env["uncertainty"]["uncertain"] is True
            assert "unsampled_between_frames" in frames_env["uncertainty"]["reasons"]

            cov = build_reading_coverage_summary(
                duration=3744.64,
                transcript=None,
                windows=[(w1_opts, None, obs1), (w2_opts, None, obs2)],
            )
            assert cov["coverage_mode"] == "preview"
            assert len(cov["observed_segments"]) == 2
        finally:
            await plugin.terminate()

    asyncio.run(run())
