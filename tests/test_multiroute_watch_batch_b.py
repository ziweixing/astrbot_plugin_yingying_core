"""Offline & real-FFmpeg regression tests for Multi-Route Watch Batch B."""

from __future__ import annotations

import asyncio
import base64
from io import BytesIO
import json
import subprocess
from pathlib import Path
from types import SimpleNamespace

from PIL import Image
from pydantic import ValidationError
import pytest

from astrbot_plugin_yingying_core.adapters.bilibili_video import VideoPage
from astrbot_plugin_yingying_core.adapters.host_models import configured_models
from astrbot_plugin_yingying_core.contracts import ContextPacket, ModelRequest
from astrbot_plugin_yingying_core.media_review import observe_media_segment
from astrbot_plugin_yingying_core.media_timeline import TimeRangeMs
from astrbot_plugin_yingying_core.model_gateway import MAX_VIDEO_CLIP_BASE64_CHARS
from astrbot_plugin_yingying_core.mvp0 import MVP0Profile
from astrbot_plugin_yingying_core.platform_visit import MessageShareQueue
from astrbot_plugin_yingying_core.store import StoreError
from astrbot_plugin_yingying_core.temporal_media import (
    TemporalInput,
    VIDEO_PROFILE,
    build_contact_sheet,
)
from test_autonomous_interest_stage_a import _seed_evidence
from test_f2_memory_tool import scripted_http
from test_images_m1 import assistant, setup
from test_m2_plugin_memory import profile as m2_profile
from test_media_full_review_batch_b import _budgeted_request
from test_settings_view import setup_view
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
            f"color={color}:s=96x64:r=4:d={duration_s}",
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


def test_batch_b_bilibili_timed_subtitles_injected_once_skips_asr_and_clears_cache(
    tmp_path, monkeypatch, clips
):
    async def run():
        db_dir = _make_dir(tmp_path, "bili_sub_inject")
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
            clip_bytes = _make_av_clip(
                clips.profile["ffmpeg_path"], db_dir / "bili_6s.mkv", duration_s=6
            )
            sub_calls = []

            class FakeBiliTimed:
                uid = "999"

                async def verify(self):
                    return self.uid

                async def read_page(self, bvid, *, page=1, cid=None):
                    return VideoPage(
                        bvid=bvid,
                        aid=7001,
                        cid=7002,
                        page=page,
                        title="定时字幕跳过ASR测试",
                        description="",
                        author_uid=1,
                        author_name="up",
                        published_at=0,
                        part_title="P1",
                        duration=6.0,
                    )

                async def read_timed_subtitles(self, bvid, cid):
                    sub_calls.append((bvid, cid))
                    return {
                        "status": "observed",
                        "language": "ai-zh",
                        "cues": [
                            {"index": 0, "start_ms": 0, "end_ms": 2_000, "text": "开头台词一"},
                            {"index": 1, "start_ms": 2_000, "end_ms": 4_000, "text": "中段台词二"},
                        ],
                        "covers_ms": [0, 4_000],
                    }

                async def read_media(self, page, *, options, decoder):
                    return clip_bytes

            rt.share_visits = MessageShareQueue(rt, FakeBiliTimed())
            ev = _seed_evidence(
                rt,
                evidence_id="ev-bsub-1",
                scope=scope,
                text="https://www.bilibili.com/video/BV1SUBTEST01",
            )
            rev = rt.media_reviews.submit_review(
                scope=scope,
                account_id="",
                source_evidence_id=ev["id"],
                media_platform="bilibili",
                media_key="BV1SUBTEST01#cid:7002",
                duration_ms=6_000,
                window_ms=2_000,
            )
            assert rev["total_segments"] == 3

            # Seg 0 (0-2s) & Seg 1 (2-4s) covered by timed subtitles -> NO ASR calls!
            # Seg 2 (4-6s) outside subtitle covers_ms -> runs ASR + frames + audio!
            def sub_handler(payload):
                model = payload["model"]
                if model == "vision-fixture":
                    return assistant("分段红底画面")
                if model == "asr-fixture":
                    return assistant("第2段ASR补跑：片尾旁白")
                if model == "audio-fixture":
                    return assistant("分段440Hz声音")
                return assistant(
                    json.dumps(
                        {
                            "overall_summary": "前4秒用定时字幕，后2秒用ASR补齐。",
                            "events": [
                                {"segment_index": 0, "range_ms": [0, 2000], "summary": "开头台词一"},
                                {"segment_index": 2, "range_ms": [4000, 6000], "summary": "片尾旁白"},
                            ],
                            "causal_links": [],
                            "ending_twist": "",
                            "uncertainties": [],
                        },
                        ensure_ascii=False,
                    )
                )

            calls = scripted_http(monkeypatch, sub_handler)
            for _ in range(3):
                assert await rt.media_reviews.run_next() is True

            # read_timed_subtitles was fetched ONCE across all 3 segments
            assert sub_calls == [("BV1SUBTEST01", 7002)]
            # Only 1 ASR call (seg 2), not 3! (2*2 + 3 + 1 synthesis = 8)
            assert len(calls) == 8
            asr_calls = [c for c in calls if c["model"] == "asr-fixture"]
            assert len(asr_calls) == 1

            done = rt.media_reviews.get_review(rev["id"], scope=scope)
            assert done["status"] == "complete"
            assert done["segments"][0]["result"]["dialogue"]["source"] == "timed_subtitles"
            assert done["segments"][1]["result"]["dialogue"]["source"] == "timed_subtitles"
            assert done["segments"][2]["result"]["dialogue"]["source"] == "asr"

            # Cache is cleared on tombstone/invalidation and never reused across revisions
            assert len(rt.share_visits._review_subtitles_cache) == 1
            await rt.evidence.tombstone(
                command_id="tomb-bsub",
                evidence_id=ev["id"],
                scope=scope,
                expected_revision=1,
            )
            assert rt.media_reviews.get_review(rev["id"], scope=scope)["status"] == "source_invalidated"
            assert rt.share_visits._review_subtitles_cache == {}

            # Cancel review also clears any cached subtitle entry for that review
            ev2 = _seed_evidence(
                rt,
                evidence_id="ev-bsub-2",
                scope=scope,
                text="https://www.bilibili.com/video/BV1SUBTEST02",
            )
            rev2 = rt.media_reviews.submit_review(
                scope=scope,
                account_id="",
                source_evidence_id=ev2["id"],
                media_platform="bilibili",
                media_key="BV1SUBTEST02#cid:7002",
                duration_ms=6_000,
                window_ms=2_000,
            )
            await rt.media_reviews.run_next()
            assert len(rt.share_visits._review_subtitles_cache) == 1
            rt.media_reviews.cancel_review(rev2["id"], scope=scope)
            assert rt.share_visits._review_subtitles_cache == {}
        finally:
            await pl.terminate()

    asyncio.run(run())


def test_batch_b_pillow_contact_sheet_pts_mapping_and_crop_reinspect(
    tmp_path, monkeypatch, clips
):
    async def run():
        db_dir = _make_dir(tmp_path, "contact_sheet")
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
            clip_bytes = _make_av_clip(
                clips.profile["ffmpeg_path"], db_dir / "sheet_4s.mkv", duration_s=4, color="blue"
            )
            # Direct unit check of Pillow contact sheet
            sample_png = BytesIO()
            Image.new("RGB", (64, 48), (200, 30, 30)).save(sample_png, format="PNG")
            sheet_bytes, cells = build_contact_sheet(
                [(0.0, sample_png.getvalue()), (1.25, sample_png.getvalue()), (2.5, sample_png.getvalue())]
            )
            with Image.open(BytesIO(sheet_bytes)) as im:
                assert im.format == "PNG"
                assert im.width == 640 and im.height == 400
            assert [c["cell"] for c in cells] == [1, 2, 3]
            assert [c["pts_ms"] for c in cells] == [0, 1250, 2500]

            # End-to-end contact_sheet observation -> low_detail flag -> crop frames reinspect
            req = _budgeted_request(rt, command_id="cs-1", root_task="task-cs")

            def cs_handler(payload):
                model = payload["model"]
                if model == "vision-fixture":
                    return assistant("第1格到第4格均为蓝底场景，但右下角小字看不清。")
                if model == "asr-fixture":
                    return assistant("无对白")
                return assistant("持续纯音")

            calls = scripted_http(monkeypatch, cs_handler)
            seg_res = await observe_media_segment(
                rt,
                req,
                item=TemporalInput(
                    position=0,
                    origin={"kind": "local", "media_type": "video"},
                    original=clip_bytes,
                    id="cs-seg-0",
                ),
                window_plan={
                    "index": 0,
                    "start_ms": 0,
                    "end_ms": 4_000,
                    "fetch_start_ms": 0,
                    "fetch_end_ms": 4_000,
                    "frame_count": 4,
                },
                admission_check=lambda: None,
                model_timeout_s=30.0,
                parallel_modalities=True,
                visual_mode="contact_sheet",
            )
            vision_call = next(c for c in calls if c["model"] == "vision-fixture")
            img_parts = [
                p for p in vision_call["messages"][0]["content"] if p.get("type") == "image_url"
            ]
            # Contact sheet sends ONE numbered grid image instead of 4 separate images
            assert len(img_parts) == 1
            assert seg_res["visual"]["visual_mode"] == "contact_sheet"
            assert seg_res["visual"]["low_detail_needs_closeup"] is True
            assert len(seg_res["visual"]["grid_cells"]) == len(seg_res["visual"]["frame_times_ms"])
            for cell, pts_ms in zip(seg_res["visual"]["grid_cells"], seg_res["visual"]["frame_times_ms"]):
                assert cell["pts_ms"] == pts_ms

            # Now store as a review and verify query_review(reinspect=True, crop=...) returns to original frames
            ev = _seed_evidence(rt, evidence_id="ev-cs-rev", scope=scope, text="拼图复核测试")
            rev = rt.media_reviews.submit_review(
                scope=scope,
                account_id="official/app-123",
                source_evidence_id=ev["id"],
                media_platform="qq",
                media_key="qq-cs-1",
                duration_ms=4_000,
                window_ms=4_000,
            )
            with rt.repository.transaction() as conn:
                conn.execute(
                    "UPDATE yy_media_review_segments SET status='observed',tracks_json=?,result_json=? WHERE review_id=?",
                    (
                        json.dumps(seg_res["tracks"]),
                        json.dumps(seg_res, ensure_ascii=False),
                        rev["id"],
                    ),
                )
                conn.execute("UPDATE yy_media_review_jobs SET status='complete' WHERE id=?", (rev["id"],))

            def re_handler(payload):
                model = payload["model"]
                if model == "vision-fixture":
                    prompt = payload["messages"][0]["content"][0]["text"]
                    if "裁剪区域" in prompt:
                        return assistant("原帧硬字幕：CODE-B9")
                    return assistant("原帧复核：蓝底画面")
                if model == "asr-fixture":
                    return assistant("无对白")
                return assistant("持续音")

            calls_re = scripted_http(monkeypatch, re_handler)
            re_qa = await rt.media_reviews.query_review(
                rev["id"],
                scope=scope,
                question="放大看看小字写了什么",
                range_ms=(0, 4_000),
                reinspect=True,
                frame_count=3,
                crop=(100, 750, 900, 980),
                segment_source_resolver=lambda _r, _s: TemporalInput(
                    position=0,
                    origin={"kind": "local", "media_type": "video"},
                    original=clip_bytes,
                    id="cs-re-0",
                ),
            )
            assert re_qa["reinspection"]["visual"]["visual_mode"] == "frames"
            assert re_qa["reinspection"]["hard_subtitles"]["status"] == "observed"
            assert "CODE-B9" in re_qa["reinspection"]["hard_subtitles"]["text"]
            assert any(c["model"] == "vision-fixture" for c in calls_re)
        finally:
            await pl.terminate()

    asyncio.run(run())


def test_batch_b_video_role_settings_gateway_stripping_and_ffmpeg_video_clip(
    tmp_path, monkeypatch, clips
):
    # 1. MVP0Profile validation + SettingsView video role, media_review_route_mode, cascade & media_capabilities
    with pytest.raises(ValidationError, match="MEDIA_REVIEW_ROUTE_REQUIRES_ENABLED"):
        m2_profile(
            tmp_path,
            version="mvp0-plugin-qq-v1",
            media_full_review_enabled=False,
            media_review_route_mode="adaptive",
        )

    video_conn = tmp_path / "video_conn.json"
    video_conn.write_text(
        json.dumps(
            {
                "provider_id": "video-provider",
                "model": "video-fixture",
                "endpoint": "https://fixture.example/v1/chat/completions",
                "api_key": "test-key",
                "timeout_seconds": 10,
            }
        ),
        encoding="utf-8",
    )
    prof_path = tmp_path / "profile.json"
    prof = m2_profile(
        tmp_path,
        version="mvp0-plugin-qq-v1",
        ffmpeg_path=clips.profile["ffmpeg_path"],
        ffprobe_path=clips.profile["ffprobe_path"],
        video={
            "provider_id": "video-provider",
            "model": "video-fixture",
            "connection_path": str(video_conn),
        },
        media_full_review_enabled=True,
        media_review_route_mode="adaptive",
    )
    prof_path.write_text(prof.model_dump_json(), encoding="utf-8")
    _, load, save = setup_view(prof_path, enabled=True)
    snap = load()
    assert snap["models"]["video"]["model"] == "video-fixture"
    assert snap["media_route_status"]["saved"]["media_review_route_mode"] == "adaptive"
    assert snap["media_capabilities"]["saved"]["native_video"] is True
    assert snap["media_capabilities"]["saved"]["video"] is True
    assert set(snap["media_full_review_schema"]) == {
        "media_full_review_enabled",
        "media_full_review_on_share",
    }
    # Disabling media_full_review_enabled cascades media_review_route_mode back to legacy
    cascaded = save({"revision": snap["revision"], "media_full_review_enabled": False})
    assert cascaded["status"] == "success"
    assert cascaded["data"]["settings"]["media_review_route_mode"] == "legacy"

    # host_models discovers video modality
    hm = configured_models(
        {
            "provider": [
                {
                    "id": "omni",
                    "type": "openai_chat_completion",
                    "enable": True,
                    "model": "qwen-omni",
                    "key": ["k"],
                    "modalities": ["text", "image", "audio", "video"],
                    "timeout": 90,
                }
            ]
        }
    )
    assert "video" in hm["omni"][1]
    assert hm["omni"][0].timeout_seconds == 90

    # 2. ModelGateway.reserve strips video_url bytes from token estimate, rejects invalid profile/MIME/size
    #    and real FFmpeg video_clip produces bounded MP4 (both video-only and audio+video)
    async def run():
        db_dir = _make_dir(tmp_path, "video_clip_gw")
        rt, pl = await setup(
            db_dir,
            monkeypatch,
            profile_extra={
                **clips.profile,
                "video": {
                    "provider_id": "video-provider",
                    "model": "video-fixture",
                    "connection_path": str(video_conn),
                },
                "media_full_review_enabled": True,
                "media_review_route_mode": "adaptive",
                "token_limits_disabled": False,
                "max_http_attempts": 100,
            },
        )
        scope = rt.release_profile.owned_scope
        try:
            # 2a. Large valid data:video/mp4;base64,... (~200KB) MUST NOT blow PROFILE_LIMITS (4500)
            _budgeted_request(rt, command_id="gw-budget-init", root_task="t-gw-vid")
            big_b64 = base64.b64encode(b"\x00\x00\x00\x18ftypmp42" + b"A" * 150_000).decode("ascii")
            call_ok = rt.gateway.open_call(
                command_id="gw-vid-ok",
                root_task="t-gw-vid",
                purpose="chat",
                profile=VIDEO_PROFILE,
                provider_id="video-provider",
                model="video-fixture",
                scope=scope,
            )
            att = rt.gateway.reserve(
                call_id=call_ok,
                provider_id="video-provider",
                payload={
                    "model": "video-fixture",
                    "max_tokens": 1024,
                    "messages": [
                        {
                            "role": "user",
                            "content": [
                                {"type": "text", "text": "看动作顺序"},
                                {"type": "video_url", "video_url": {"url": f"data:video/mp4;base64,{big_b64}"}},
                            ],
                        }
                    ],
                },
                input_est=128,
                output_cap=1024,
                max_attempts=1,
                deadline=rt.clock() + 30_000,
            )
            assert att

            # Wrong profile / bad MIME / oversized rejected with CAPABILITY_UNAVAILABLE
            for bad_id, prof_name, prov, mod, url in (
                ("bad-prof", "m1-vision-v1", "vision-provider", "vision-fixture", f"data:video/mp4;base64,{big_b64}"),
                ("bad-mime", VIDEO_PROFILE, "video-provider", "video-fixture", "https://example.com/v.mp4"),
                ("bad-size", VIDEO_PROFILE, "video-provider", "video-fixture", "data:video/mp4;base64," + ("A" * (MAX_VIDEO_CLIP_BASE64_CHARS + 1))),
            ):
                cid = rt.gateway.open_call(
                    command_id=bad_id,
                    root_task="t-gw-vid",
                    purpose="chat",
                    profile=prof_name,
                    provider_id=prov,
                    model=mod,
                    scope=scope,
                )
                with pytest.raises(StoreError, match="CAPABILITY_UNAVAILABLE"):
                    rt.gateway.reserve(
                        call_id=cid,
                        provider_id=prov,
                        payload={
                            "model": mod,
                            "max_tokens": 1024,
                            "messages": [
                                {
                                    "role": "user",
                                    "content": [
                                        {"type": "video_url", "video_url": {"url": url}}
                                    ],
                                }
                            ],
                        },
                        input_est=64,
                        output_cap=1024,
                        max_attempts=1,
                        deadline=rt.clock() + 30_000,
                    )

            # 2b. End-to-end real FFmpeg video_clip transcoding (both video-only & audio+video)
            clip_bytes = _make_av_clip(
                clips.profile["ffmpeg_path"], db_dir / "action_4s.mkv", duration_s=4, color="green", freq=660
            )
            def vclip_handler(payload):
                model = payload["model"]
                if model == "video-fixture":
                    return assistant("短片动作：人物先举手后放下道具（含音画同步660Hz提示音）")
                if model == "asr-fixture":
                    return assistant("无对白")
                return assistant("660Hz提示音与放下道具同时发生")

            calls = scripted_http(monkeypatch, vclip_handler)
            req = _budgeted_request(rt, command_id="vclip-e2e", root_task="task-vclip")
            seg_res = await observe_media_segment(
                rt,
                req,
                item=TemporalInput(
                    position=0,
                    origin={"kind": "local", "media_type": "video"},
                    original=clip_bytes,
                    id="vc-0",
                ),
                window_plan={
                    "index": 0,
                    "start_ms": 0,
                    "end_ms": 4_000,
                    "fetch_start_ms": 0,
                    "fetch_end_ms": 4_000,
                    "frame_count": 4,
                },
                admission_check=lambda: None,
                model_timeout_s=30.0,
                parallel_modalities=True,
                visual_mode="video_clip",
                video_include_audio=True,
                question="谁先放下道具？声音和动作什么关系？",
            )
            vcall = next(c for c in calls if c["model"] == "video-fixture")
            vparts = vcall["messages"][0]["content"]
            assert any(
                p.get("type") == "video_url"
                and p["video_url"]["url"].startswith("data:video/mp4;base64,")
                for p in vparts
            )
            assert seg_res["visual"]["status"] == "observed"
            assert seg_res["visual"]["visual_mode"] == "video_clip"
            assert seg_res["visual"]["audio_included"] is True
            assert seg_res["visual"]["clip_range_ms"] == [0, 4000]
            assert "放下道具" in seg_res["visual"]["observation"]
        finally:
            await pl.terminate()

    asyncio.run(run())


def test_batch_b_adaptive_cross_attempt_fallback_keeps_audio_and_avoids_idempotency_conflict(
    tmp_path, monkeypatch, clips
):
    async def run():
        db_dir = _make_dir(tmp_path, "adaptive_fallback")
        rt, pl = await setup(
            db_dir,
            monkeypatch,
            profile_extra={
                **clips.profile,
                "media_full_review_enabled": True,
                "media_review_route_mode": "adaptive",
                "max_http_attempts": 100,
            },
        )
        scope = rt.release_profile.owned_scope
        try:
            clip_bytes = _make_av_clip(
                clips.profile["ffmpeg_path"], db_dir / "fb_2s.mkv", duration_s=2, color="red"
            )
            ev = _seed_evidence(rt, evidence_id="ev-fb-1", scope=scope, text="超时切拼图测试")
            rev = rt.media_reviews.submit_review(
                scope=scope,
                account_id="official/app-123",
                source_evidence_id=ev["id"],
                media_platform="qq",
                media_key="qq-fb-1",
                duration_ms=2_000,
                mode="range",
                target_range_ms=TimeRangeMs(0, 2_000),
                window_ms=2_000,
            )

            # Attempt 1: frames returns empty (simulating model_failed/timeout), while ASR + audio SUCCEED
            # Attempt 2: adaptive mode switches to contact_sheet and ONLY re-runs vision (NOT asr/audio)
            def handler(payload):
                model = payload["model"]
                if model == "asr-fixture":
                    return assistant("台词：第一句")
                if model == "audio-fixture":
                    return assistant("声音：平稳环境音")
                if model == "vision-fixture":
                    img_count = sum(
                        1 for p in payload["messages"][0]["content"] if p.get("type") == "image_url"
                    )
                    if img_count > 1:
                        return assistant("")  # Empty content -> TemporalMedia._model returns model_failed
                    return assistant("拼图看到红底场景")
                return assistant(
                    json.dumps(
                        {
                            "overall_summary": "降级拼图补齐后全片完成。",
                            "events": [{"segment_index": 0, "range_ms": [0, 2000], "summary": "红底"}],
                            "causal_links": [],
                            "ending_twist": "",
                            "uncertainties": [],
                        },
                        ensure_ascii=False,
                    )
                )

            calls = scripted_http(monkeypatch, handler)
            resolver = lambda _r, _s: TemporalInput(
                position=0,
                origin={"kind": "local", "media_type": "video"},
                original=clip_bytes,
                id="fb-seg-0",
            )

            assert await rt.media_reviews.run_next(segment_source_resolver=resolver) is True
            mid = rt.media_reviews.get_review(rev["id"], scope=scope)
            assert mid["segments"][0]["status"] == "timeout"
            assert mid["segments"][0]["result"]["dialogue"]["status"] == "observed"
            assert mid["segments"][0]["result"]["sound"]["status"] == "observed"
            assert mid["segments"][0]["result"]["visual"]["visual_mode"] == "frames"
            assert len([c for c in calls if c["model"] == "asr-fixture"]) == 1
            assert len([c for c in calls if c["model"] == "audio-fixture"]) == 1

            # Advance retry due_at
            rt.repository.connection.execute(
                "UPDATE yy_media_review_segments SET next_retry_at=0 WHERE review_id=?", (rev["id"],)
            )
            rt.repository.connection.execute(
                "UPDATE yy_jobs SET due_at=0 WHERE kind='media_review_step' AND payload_ref=?", (rev["id"],)
            )
            rt.repository.connection.commit()

            assert await rt.media_reviews.run_next(segment_source_resolver=resolver) is True
            done = rt.media_reviews.get_review(rev["id"], scope=scope)
            assert done["status"] == "complete"
            seg0_res = done["segments"][0]["result"]
            assert seg0_res["visual"]["visual_mode"] == "contact_sheet"
            assert seg0_res["attempted_routes"] == ["frames", "contact_sheet"]
            # ASR & audio were NOT re-run on attempt 2!
            assert len([c for c in calls if c["model"] == "asr-fixture"]) == 1
            assert len([c for c in calls if c["model"] == "audio-fixture"]) == 1

            # Explicit parallel_modalities=False + model_timeout_s=30.0 runs sequentially and preserves timeout semantics
            async def slow_invoke(*a, **kw):
                raise TimeoutError("simulated timeout")

            monkeypatch.setattr(rt.gateway, "invoke", slow_invoke)
            req_seq = _budgeted_request(rt, command_id="seq-timeout", root_task="task-seq")
            seq_res = await observe_media_segment(
                rt,
                req_seq,
                item=TemporalInput(
                    position=0,
                    origin={"kind": "local", "media_type": "video"},
                    original=clip_bytes,
                    id="seq-0",
                ),
                window_plan={
                    "index": 0,
                    "start_ms": 0,
                    "end_ms": 2_000,
                    "fetch_start_ms": 0,
                    "fetch_end_ms": 2_000,
                    "frame_count": 2,
                },
                admission_check=lambda: None,
                model_timeout_s=30.0,
                parallel_modalities=False,
            )
            assert seq_res["visual"]["visual_mode"] == "frames"
            assert seq_res["visual"]["status"] == "model_timeout"
        finally:
            await pl.terminate()

    asyncio.run(run())
