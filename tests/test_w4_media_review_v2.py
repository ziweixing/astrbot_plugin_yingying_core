"""Offline contract & real-FFmpeg tests for W4: Media Understanding 2.0."""

from __future__ import annotations

import asyncio
import hashlib
import json
import math
import shutil
import subprocess
from array import array
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from aiohttp import ClientError

from astrbot_plugin_yingying_core.activity_view import read_activity
from astrbot_plugin_yingying_core.audio_waveform import _measure_spans
from astrbot_plugin_yingying_core.contracts import Actor, ContextPacket, InputEvent, ModelRequest
from astrbot_plugin_yingying_core.media_preanalysis import (
    classify_pcm_acoustics,
    detect_asr_hallucinations,
    parse_ffmpeg_preanalysis_log,
    plan_adaptive_frame_times,
    probe_video_window,
)
from astrbot_plugin_yingying_core.media_review import observe_media_segment
from astrbot_plugin_yingying_core.media_review_jobs import (
    MediaReviewManager,
    is_media_chapter_entities_enabled,
    is_media_segment_parallel_tracks_enabled,
)
from astrbot_plugin_yingying_core.media_review_synthesis import (
    CHAPTER_SEGMENT_SIZE,
    merge_entity_glossary,
    synthesize_media_chapter,
    synthesize_media_review,
)
from astrbot_plugin_yingying_core.temporal_media import (
    ASR_PROFILE,
    AUDIO_PROFILE,
    VISION_PROFILE,
    FFmpeg,
    TemporalInput,
    TemporalMedia,
)
from test_m2_plugin_memory import profile as make_m2_profile
from test_m3x_qq_native import FAKE_CLIENT, SCOPE, construct
from test_settings_view import setup_view


def _require_ffmpeg() -> tuple[str, str]:
    ffmpeg, ffprobe = shutil.which("ffmpeg"), shutil.which("ffprobe")
    if not ffmpeg or not ffprobe:
        pytest.fail("Test requires ffmpeg and ffprobe on PATH (yingying-ffmpeg-9.0.2)")
    return ffmpeg, ffprobe


def _synth_mp4(ffmpeg: str, out_path: Path, filter_complex: str, maps: list[str], extra: list[str] | None = None) -> None:
    cmd = [
        ffmpeg,
        "-y",
        "-hide_banner",
        "-loglevel",
        "error",
        "-filter_complex",
        filter_complex,
        *maps,
        "-c:v",
        "libx264",
        "-pix_fmt",
        "yuv420p",
        *(extra or []),
        str(out_path),
    ]
    proc = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, check=False)
    assert proc.returncode == 0, proc.stderr.decode("utf-8", "replace")


def _base_request() -> ModelRequest:
    return ModelRequest(
        command_id="w4-base",
        purpose="explore",
        profile="fixture",
        provider_id="provider",
        model="fixture",
        output_cap=256,
        deadline=9_999_999_999_999,
        root_task="review-w4",
        packet=ContextPacket(
            scope=SCOPE,
            actor_id="self:yingying",
            persona_version="persona",
            state_revision=0,
            kb_revision="kb",
            token_estimate=10,
            messages=({"role": "user", "content": "base"},),
        ),
    )


def test_w4_profile_settings_cascade_and_migration_059(tmp_path: Path):
    with pytest.raises(Exception, match="MEDIA_FULL_REVIEW_QQ_ONLY"):
        make_m2_profile(
            tmp_path,
            version="mvp0-plugin-m3-v1",
            media_chapter_entities_enabled=True,
        )

    with pytest.raises(Exception, match="MEDIA_W4_REQUIRES_FULL_REVIEW"):
        make_m2_profile(
            tmp_path,
            version="mvp0-plugin-qq-v1",
            qq_group_allowlist=("group-456",),
            media_full_review_enabled=False,
            media_segment_parallel_tracks_enabled=True,
        )

    base = make_m2_profile(
        tmp_path,
        version="mvp0-plugin-qq-v1",
        qq_group_allowlist=("group-456",),
        media_full_review_enabled=False,
    )
    prof_path = tmp_path / "profile.json"
    prof_path.write_text(base.model_dump_json(), encoding="utf-8")
    _, load, save = setup_view(prof_path, enabled=True)
    snap = load()
    assert snap["settings"]["media_chapter_entities_enabled"] is False
    assert snap["settings"]["media_segment_parallel_tracks_enabled"] is False
    assert "media_chapter_entities_enabled" in snap["media_w4_schema"]
    assert "media_segment_parallel_tracks_enabled" in snap["media_w4_schema"]
    assert snap["media_w4_status"]["saved"] == {
        "media_chapter_entities_enabled": False,
        "media_segment_parallel_tracks_enabled": False,
    }

    r1 = save(
        {
            "revision": snap["revision"],
            "media_full_review_enabled": True,
            "media_chapter_entities_enabled": True,
            "media_segment_parallel_tracks_enabled": True,
        }
    )
    assert r1["status"] == "success"
    assert r1["data"]["settings"]["media_chapter_entities_enabled"] is True
    assert r1["data"]["settings"]["media_segment_parallel_tracks_enabled"] is True

    # Turning off media_full_review_enabled cascades both W4 flags off
    r2 = save({"revision": r1["data"]["revision"], "media_full_review_enabled": False})
    assert r2["status"] == "success"
    assert r2["data"]["settings"]["media_chapter_entities_enabled"] is False
    assert r2["data"]["settings"]["media_segment_parallel_tracks_enabled"] is False

    # Migration 059 adds columns to yy_media_review_chapters
    from astrbot_plugin_yingying_core.store import Repository

    repo = Repository(tmp_path / "m059.sqlite3")
    repo.migrate(now_ms=1_764_554_400_000)
    cols = {
        r["name"]: r
        for r in repo.connection.execute("PRAGMA table_info(yy_media_review_chapters)").fetchall()
    }
    assert "entities_json" in cols
    assert "preserve_priority" in cols


def test_w4_ffmpeg_real_probe_freeze_cuts_and_adaptive_frames(tmp_path: Path):
    ffmpeg, ffprobe = _require_ffmpeg()

    # 1) Frozen static clip (4 seconds constant frame + silent audio)
    frozen_mp4 = tmp_path / "frozen.mp4"
    _synth_mp4(
        ffmpeg,
        frozen_mp4,
        "color=c=0x1e3a8a:s=320x240:d=4:r=10[v];anullsrc=r=16000:cl=mono:d=4[a]",
        ["-map", "[v]", "-map", "[a]"],
        ["-c:a", "aac"],
    )
    decoder = FFmpeg(ffmpeg, ffprobe)
    start_time, duration, tracks = decoder.probe(frozen_mp4)
    assert duration >= 3.8
    pre_frozen = probe_video_window(
        ffmpeg,
        frozen_mp4,
        stream_index=tracks["video"][0]["index"],
        start_time=start_time,
        start=0.0,
        end=min(4.0, duration),
    )
    assert pre_frozen["status"] == "measured"
    assert pre_frozen["is_mostly_frozen"] is True
    plan_frozen = plan_adaptive_frame_times(
        0.0, min(4.0, duration), max_frames=8, analysis=pre_frozen
    )
    assert plan_frozen["strategy"] == "frozen_reduced"
    assert len(plan_frozen["timestamps"]) == 2
    assert plan_frozen["saved_frames"] == 6
    raw_frozen = decoder.raw_frames_at(
        frozen_mp4,
        tracks["video"][0],
        start_time,
        0.0,
        min(4.0, duration),
        plan_frozen["timestamps"],
        None,
    )
    assert len(raw_frozen) >= 1

    # 2) Multi-cut dynamic clip: 2s red + 2s animated testsrc + 2s bright yellow
    cuts_mp4 = tmp_path / "cuts.mp4"
    _synth_mp4(
        ffmpeg,
        cuts_mp4,
        (
            "color=c=red:s=320x240:d=2:r=10[c0];"
            "testsrc=s=320x240:d=2:r=10[c1];"
            "color=c=yellow:s=320x240:d=2:r=10[c2];"
            "[c0][c1][c2]concat=n=3:v=1:a=0[v];"
            "sine=f=440:d=6:r=16000[a]"
        ),
        ["-map", "[v]", "-map", "[a]"],
        ["-c:a", "aac"],
    )
    st2, dur2, tr2 = decoder.probe(cuts_mp4)
    pre_cuts = probe_video_window(
        ffmpeg,
        cuts_mp4,
        stream_index=tr2["video"][0]["index"],
        start_time=st2,
        start=0.0,
        end=min(6.0, dur2),
    )
    assert pre_cuts["status"] == "measured"
    assert pre_cuts["is_mostly_frozen"] is False
    assert any(1.5 <= c <= 2.5 for c in pre_cuts["cuts"])
    assert any(3.5 <= c <= 4.5 for c in pre_cuts["cuts"])

    plan_cuts = plan_adaptive_frame_times(
        0.0, min(6.0, dur2), max_frames=8, analysis=pre_cuts
    )
    assert plan_cuts["strategy"] == "adaptive_events"
    assert len(plan_cuts["timestamps"]) == 8
    assert plan_cuts["max_gap_ms"] <= 2000
    assert any(abs(t - 2.0) <= 0.45 for t in plan_cuts["timestamps"])
    assert any(abs(t - 4.0) <= 0.45 for t in plan_cuts["timestamps"])


def test_w4_pcm_acoustic_classification_and_asr_short_circuit(tmp_path: Path):
    ffmpeg, ffprobe = _require_ffmpeg()
    sr = 16000
    dur_s = 4
    n_samples = sr * dur_s

    # Silence
    sil = classify_pcm_acoustics(
        [0] * n_samples,
        sample_rate=sr,
        silence_ranges_ms=[[0, 4000]],
        non_silent_ranges_ms=[],
        tones=[],
    )
    assert sil["acoustic_class"] == "silence"
    assert sil["speech_likely"] is False

    # Pure tone
    pure = classify_pcm_acoustics(
        [int(12000 * math.sin(math.tau * 440 * i / sr)) for i in range(n_samples)],
        sample_rate=sr,
        non_silent_ranges_ms=[[0, 4000]],
        tones=[{"start_ms": 0, "end_ms": 4000, "frequency_hz": 440.0}],
    )
    assert pure["acoustic_class"] == "pure_tone"
    assert pure["speech_likely"] is False

    # Continuous BGM / steady harmonic bed with rhythmic 120 BPM pulse (no silent gaps)
    bgm_samples: list[int] = []
    for i in range(n_samples):
        t = i / sr
        pulse = 0.25 if (i % 8000) < 1200 else 0.0
        amp = 7000.0 * (0.75 + pulse)
        val = amp * (0.6 * math.sin(math.tau * 220 * t) + 0.4 * math.sin(math.tau * 330 * t))
        bgm_samples.append(int(val))
    bgm_spans = [(0, array("h", bgm_samples))]
    bgm_wf = _measure_spans(bgm_spans, 1)
    assert bgm_wf["acoustics"]["acoustic_class"] == "music_bed_likely"
    assert bgm_wf["acoustics"]["speech_likely"] is False

    # Speech-like signal: distinct syllabic bursts separated by short speech pauses
    speech_samples: list[int] = []
    for i in range(n_samples):
        slot = (i // 4000) % 4  # 0.25s blocks: burst, quiet, burst+highfreq, silence
        t = i / sr
        if slot == 0:
            val = 14000.0 * math.sin(math.tau * 310 * t) + 6000.0 * math.sin(math.tau * 1850 * t)
        elif slot == 1:
            val = 180.0 * math.sin(math.tau * 220 * t)
        elif slot == 2:
            val = 11000.0 * math.sin(math.tau * 680 * t) + 5000.0 * math.sin(math.tau * 2400 * t)
        else:
            val = 0.0
        speech_samples.append(int(val))
    speech_spans = [(0, array("h", speech_samples))]
    speech_wf = _measure_spans(speech_spans, 1)
    assert speech_wf["acoustics"]["acoustic_class"] == "speech_likely"
    assert speech_wf["acoustics"]["speech_likely"] is True

    # End-to-end TemporalMedia._audio short-circuit on real dual-tone continuous BGM mkv
    bgm_mkv = tmp_path / "bgm.mkv"
    _synth_mp4(
        ffmpeg,
        bgm_mkv,
        (
            "color=c=navy:s=160x120:d=4:r=5[v];"
            "sine=f=220:d=4:r=16000[s1];sine=f=330:d=4:r=16000[s2];"
            "[s1][s2]amix=inputs=2:duration=shortest:normalize=0,volume=0.5[a]"
        ),
        ["-map", "[v]", "-map", "[a]"],
        ["-c:a", "pcm_s16le"],
    )
    called_profiles: list[str] = []

    class RecordingMedia(TemporalMedia):
        async def _model(self, request, identity, options, profile, parts, check):
            called_profiles.append(profile)
            return {"status": "observed", "observation": f"obs:{profile}"}

    fake_adapter = SimpleNamespace(asr_binding=object(), audio_binding=object())
    fake_rt = SimpleNamespace(
        clock=lambda: 1000,
        release_profile=SimpleNamespace(ffmpeg_path=ffmpeg, ffprobe_path=ffprobe),
        repository=SimpleNamespace(connection=None),
        gateway=SimpleNamespace(adapter=fake_adapter),
    )
    media = RecordingMedia(fake_rt)
    dec = FFmpeg(ffmpeg, ffprobe)
    _, _, trk = dec.probe(bgm_mkv)
    audio_res = asyncio.run(
        media._audio(
            _base_request(),
            "id-bgm",
            {"start": 0.0, "end": 4.0, "audio_waveform": True, "skip_asr_on_non_speech": True, "question": "听下有什么声音"},
            dec,
            bgm_mkv,
            trk["audio"],
            0.0,
            0.0,
            4.0,
            ["transcript", "audio"],
            None,
        )
    )
    assert ASR_PROFILE not in called_profiles
    assert AUDIO_PROFILE in called_profiles
    assert audio_res["transcript"]["status"] == "observed"
    assert audio_res["transcript"]["observation"] == ""
    assert audio_res["transcript"]["asr_skipped_reason"] == "music_bed_likely"


def test_w4_detect_asr_hallucinations_disjoint_windows_only():
    digests = [
        {
            "segment_index": 0,
            "range_ms": [0, 20_000],
            "dialogue_source": "asr",
            "dialogue": "感谢观看，请不吝点赞关注！",
            "visual": "纯粹风景画面",
            "sound": "",
            "hard_subtitles": "",
            "modalities": ["visual", "dialogue"],
            "track_ranges": {"visual": [0, 20_000], "dialogue": [0, 20_000]},
            "waveform": {"acoustics": {"acoustic_class": "music_bed_likely"}},
            "summary": "[画面] 纯粹风景画面；[台词] 感谢观看，请不吝点赞关注！",
        },
        {
            "segment_index": 1,
            "range_ms": [20_000, 40_000],
            "dialogue_source": "asr",
            "dialogue": "感谢观看，请不吝点赞关注",
            "visual": "城市夜景航拍",
            "sound": "",
            "hard_subtitles": "",
            "modalities": ["visual", "dialogue"],
            "track_ranges": {"visual": [20_000, 40_000], "dialogue": [20_000, 40_000]},
            "waveform": {"acoustics": {"acoustic_class": "music_bed_likely"}},
            "summary": "[画面] 城市夜景航拍；[台词] 感谢观看，请不吝点赞关注",
        },
        {
            "segment_index": 2,
            "range_ms": [40_000, 60_000],
            "dialogue_source": "timed_subtitles",
            "dialogue": "感谢观看，请不吝点赞关注！",
            "visual": "主持人出现说结束语",
            "sound": "",
            "hard_subtitles": "",
            "modalities": ["visual", "dialogue"],
            "track_ranges": {"visual": [40_000, 60_000], "dialogue": [40_000, 60_000]},
            "waveform": {"acoustics": {"acoustic_class": "speech_likely"}},
            "summary": "[画面] 主持人出现说结束语；[台词] 感谢观看，请不吝点赞关注！",
        },
    ]
    sanitized, filtered = detect_asr_hallucinations(digests)
    assert len(filtered) == 1
    assert filtered[0]["segment_indices"] == [0, 1]
    assert sanitized[0]["dialogue"] == ""
    assert sanitized[0]["asr_hallucination_suspected"] is True
    assert "dialogue" not in sanitized[0]["modalities"]
    assert sanitized[1]["dialogue"] == ""
    # timed_subtitles must never be stripped
    assert sanitized[2]["dialogue"] == "感谢观看，请不吝点赞关注！"
    assert "dialogue" in sanitized[2]["modalities"]


def test_w4_contact_sheet_iron_rule_and_parallel_tracks(tmp_path: Path):
    ffmpeg, ffprobe = _require_ffmpeg()
    clip = tmp_path / "parallel.mp4"
    _synth_mp4(
        ffmpeg,
        clip,
        "color=c=0x0f172a:s=320x240:d=3:r=8[v];anullsrc=r=16000:cl=mono:d=3[a]",
        ["-map", "[v]", "-map", "[a]"],
        ["-c:a", "aac"],
    )

    prompts: dict[str, str] = {}
    inflight = 0
    max_inflight = 0

    async def run():
        nonlocal inflight, max_inflight
        both_inflight = asyncio.Event()

        class BarrierMedia(TemporalMedia):
            async def _model(self, request, identity, options, profile, parts, check):
                nonlocal inflight, max_inflight
                inflight += 1
                max_inflight = max(max_inflight, inflight)
                prompts[profile] = parts[0]["text"]
                if inflight >= 2:
                    both_inflight.set()
                else:
                    await asyncio.wait_for(both_inflight.wait(), timeout=2.0)
                inflight -= 1
                return {"status": "observed", "observation": f"ok:{profile}"}

        fake_rt = SimpleNamespace(
            clock=lambda: 1000,
            release_profile=SimpleNamespace(ffmpeg_path=ffmpeg, ffprobe_path=ffprobe),
            repository=SimpleNamespace(connection=None),
            gateway=SimpleNamespace(
                adapter=SimpleNamespace(
                    vision_binding=object(),
                    asr_binding=object(),
                    audio_binding=object(),
                )
            ),
        )
        media = BarrierMedia(fake_rt)
        rt = SimpleNamespace(media=media)
        return await observe_media_segment(
            rt,
            _base_request(),
            item=TemporalInput(0, {"media_type": "video"}, clip.read_bytes()),
            window_plan={"index": 0, "fetch_start_ms": 0, "fetch_end_ms": 3000, "frame_count": 6},
            admission_check=None,
            parallel_modalities=True,
            visual_mode="contact_sheet",
            adaptive_preanalysis=True,
            skip_asr_on_non_speech=True,
        )

    res = asyncio.run(run())
    assert max_inflight >= 2
    assert VISION_PROFILE in prompts
    assert "格内细小文字、版权页小字或模糊字幕一律不得猜测或补全" in prompts[VISION_PROFILE]
    assert res["visual"]["preanalysis"]["strategy"] == "frozen_reduced"
    assert res["dialogue"]["asr_skipped_reason"] == "silence"


def test_w4_cross_chapter_entities_protected_head_tail_reinspect_retry_and_activity(
    tmp_path: Path, monkeypatch
):
    # Test cross-chapter entity merge + protected compact retry directly + DB activity summary
    merged = merge_entity_glossary(
        [{"name": "红衣女孩", "appearance": "红色外套", "aliases": ["小敏"], "first_seen_ms": 0, "last_seen_ms": 6000, "chapters": [0]}],
        [{"name": "小敏", "appearance": "红色连帽外套，拿蓝色背包", "aliases": ["敏敏"], "first_seen_ms": 6000, "last_seen_ms": 12000, "chapters": [1]}],
    )
    assert len(merged) == 1
    assert merged[0]["name"] == "红衣女孩"
    assert set(merged[0]["aliases"]) >= {"小敏", "敏敏"}
    assert merged[0]["chapters"] == [0, 1]
    assert merged[0]["last_seen_ms"] == 12000

    # 24 segments across 4 chapters: ch0 (head), ch1 (ordinary mid), ch2 (reinspect), ch3 (tail 20s + silence)
    segments = [
        {
            "segment_index": i,
            "start_ms": i * 20_000,
            "end_ms": (i + 1) * 20_000,
            "status": "observed",
            "result": {
                "visual": {"status": "observed", "observation": f"第{i}段清晰画面描述"},
                "sound": {
                    "status": "observed",
                    "observation": "末尾安静" if i == 23 else "平稳声景",
                    "waveform": {
                        "status": "measured",
                        "coverage_ranges_ms": [[i * 20_000, (i + 1) * 20_000]],
                        "silence_ranges_ms": [[i * 20_000, (i + 1) * 20_000]] if i == 23 else [],
                        "non_silent_ranges_ms": [] if i == 23 else [[i * 20_000, (i + 1) * 20_000]],
                    },
                },
            },
        }
        for i in range(CHAPTER_SEGMENT_SIZE * 4)
    ]
    chapters = [
        {
            "chapter_index": ch_idx,
            "range_ms": [ch_idx * 120_000, (ch_idx + 1) * 120_000],
            "segment_indices": list(range(ch_idx * CHAPTER_SEGMENT_SIZE, (ch_idx + 1) * CHAPTER_SEGMENT_SIZE)),
            "title": f"第{ch_idx}章",
            "summary": f"CH{ch_idx}_HEADER_" + ("核心剧情与片尾反转细节_" * 20),  # > 200 chars
            "causal_links": [f"因果A-{ch_idx}", f"因果B-{ch_idx}", f"因果C-{ch_idx}"],
            "uncertainties": [f"疑点-{ch_idx}"],
            "entities": [{"name": f"角色{ch_idx}", "appearance": "特征A", "aliases": [], "first_seen_ms": 0, "last_seen_ms": 1000, "chapters": [ch_idx]}],
        }
        for ch_idx in range(4)
    ]

    prompts_seen: list[str] = []

    async def retry_invoke(request, *, admission_check):
        content = request.packet.messages[0]["content"]
        prompts_seen.append(content)
        if len(prompts_seen) == 1:
            raise TimeoutError("overall synthesis timeout")
        return SimpleNamespace(
            content=json.dumps(
                {
                    "overall_summary": "完整主线及片尾反转总结",
                    "characters": [{"name": "角色0", "arc": "全程登场"}],
                    "causal_links": ["首尾呼应"],
                    "ending_twist": "片尾静默反转",
                    "uncertainties": [],
                },
                ensure_ascii=False,
            )
        )

    fake_rt = SimpleNamespace(
        clock=lambda: 12345,
        context=SimpleNamespace(count_tokens=len),
        gateway=SimpleNamespace(invoke=retry_invoke, remaining_http_attempts=lambda: 2),
        token_limits_disabled=False,
    )
    review_obj = {
        "id": "rev-w4",
        "plan_version": "v1",
        "request_text": "看片尾和人物变化",
        "target_start_ms": 0,
        "target_end_ms": 480_000,
        "supplemental_observations": [
            {
                "segment_index": 14,  # Inside chapter 2!
                "range_ms": [280_000, 300_000],
                "question": "第14段发生了什么细节",
                "result": {"visual": {"status": "observed", "observation": "角色拿起红色信封"}},
            }
        ],
    }
    cov_obj = {
        "status": "complete",
        "target_range_ms": [0, 480_000],
        "tracks": {
            "video": {"status": "applicable", "gaps_ms": []},
            "audio": {"status": "applicable", "gaps_ms": []},
            "dialogue": {"status": "applicable", "gaps_ms": []},
        },
    }
    synth_res = asyncio.run(
        synthesize_media_review(
            fake_rt,
            _base_request(),
            review=review_obj,
            segments=segments,
            coverage=cov_obj,
            chapter_checkpoints=chapters,
            enable_entities=True,
            reinspected_indices={14},
        )
    )
    assert len(prompts_seen) == 2
    assert "时间线与先后顺序只信毫秒时间轴" in prompts_seen[0]
    retry_payload = json.loads(prompts_seen[1].rsplit("资料：", 1)[-1])
    ch_by_idx = {c["chapter_index"]: c for c in retry_payload["chapters"]}

    # ch0 (head), ch2 (reinspect seg 14), ch3 (tail) are protected with full summary & entities!
    for p_idx in (0, 2, 3):
        assert ch_by_idx[p_idx].get("protected") is True
        assert len(ch_by_idx[p_idx]["summary"]) > 200
        assert len(ch_by_idx[p_idx]["causal_links"]) == 3
        assert ch_by_idx[p_idx].get("entities")

    # Ordinary middle chapter 1 is compacted cleanly!
    assert ch_by_idx[1].get("protected") is None
    assert len(ch_by_idx[1]["summary"]) <= 100
    assert len(ch_by_idx[1]["causal_links"]) == 1
    assert "entities" not in ch_by_idx[1]
    assert len(synth_res["entity_glossary"]) == 4

    # Real runtime progressive step + activity_view W4 summary
    runtime, _, deletions, _, _ = construct(
        tmp_path,
        monkeypatch,
        groups=("group-456",),
        unlimited=True,
    )
    asyncio.run(runtime.start(deletion_manifest=deletions, legacy_writers_stopped=True))
    runtime.release_profile = runtime.release_profile.model_copy(
        update={
            "media_full_review_enabled": True,
            "media_chapter_entities_enabled": True,
            "media_segment_parallel_tracks_enabled": True,
        }
    )
    assert is_media_chapter_entities_enabled(runtime) is True
    assert is_media_segment_parallel_tracks_enabled(runtime) is True
    now = runtime.clock()
    ref = runtime.payloads.stage(scope=SCOPE, text="看下结构")
    ing = asyncio.run(
        runtime.ingress.accept(
            InputEvent(
                command_id="cmd-ev-w4",
                scope=SCOPE,
                kind="message",
                occurred_at=now,
                actor=Actor(platform_instance="official", account_id="user-w4", kind="member"),
                payload_ref=ref,
                digest=hashlib.sha256("看下结构".encode("utf-8")).hexdigest(),
                external_message_id="msg-w4",
            )
        )
    )
    with runtime.repository.transaction() as conn:
        conn.execute(
            "INSERT INTO yy_media_review_jobs("
            "id,revision,scope,account_id,source_evidence_id,source_evidence_revision,"
            "media_platform,media_key,media_version,request_text,mode,"
            "target_start_ms,target_end_ms,duration_ms,window_ms,detect_hard_subtitles,"
            "status,reason_code,dedup_key,plan_version,coverage_json,synthesis_json,"
            "notify_on_complete,notified_speech_id,created_at,updated_at"
            ") VALUES('rev-db-1',1,?,'',?,1,'mp4','k1','','看下结构','full',0,20000,20000,20000,0,'running','','dedup-w4','v1','{}','',0,NULL,?,?)",
            (SCOPE, ing.evidence_id, now, now),
        )
        conn.execute(
            "INSERT INTO yy_media_review_chapters(review_id,chapter_index,result_json,followup_done,entities_json,preserve_priority) "
            "VALUES('rev-db-1',0,'{\"chapter_index\":0,\"summary\":\"ok\"}',0,?,1)",
            (json.dumps([{"name": "主角A"}], ensure_ascii=False),),
        )
    act = read_activity(runtime)
    w4_act = act["media_full_review"]["w4"]
    assert w4_act["chapter_entities_enabled"] is True
    assert w4_act["segment_parallel_tracks_enabled"] is True
    assert w4_act["chapter_entity_count"] == 1
    assert w4_act["protected_chapter_count"] == 1
    asyncio.run(runtime.close())
