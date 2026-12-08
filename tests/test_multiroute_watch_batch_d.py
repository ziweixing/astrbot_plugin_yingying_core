"""Pre-flight offline & real-FFmpeg regression tests for Multi-Route Watch Batch D scenarios."""

from __future__ import annotations

import asyncio
import json
import subprocess
from pathlib import Path

from astrbot_plugin_yingying_core.media_review import observe_media_segment
from astrbot_plugin_yingying_core.temporal_media import TemporalInput
from test_autonomous_interest_stage_a import _seed_evidence
from test_f1_accounts import onebot
from test_f2_memory_tool import scripted_http
from test_images_m1 import assistant, setup
from test_media_full_review_batch_b import _budgeted_request
from test_temporal_media_m2 import clips as m2_clips, component

clips = m2_clips


def _make_dir(base: Path, name: str) -> Path:
    d = base / name
    d.mkdir(parents=True, exist_ok=True)
    return d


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


def _make_action_state_mkv(ffmpeg_path: str, workdir: Path) -> bytes:
    """Create a 6s unsubtitled, no-speech clip with 3 spatial/color state transitions."""
    parts = []
    specs = (
        ("p0.mkv", "color=black:s=96x64:r=4:d=2,drawbox=x=8:y=20:w=20:h=24:color=red:t=fill,drawbox=x=40:y=20:w=20:h=24:color=blue:t=fill"),
        ("p1.mkv", "color=black:s=96x64:r=4:d=2,drawbox=x=38:y=20:w=20:h=24:color=yellow:t=fill"),
        ("p2.mkv", "color=black:s=96x64:r=4:d=2,drawbox=x=40:y=20:w=20:h=24:color=yellow:t=fill,drawbox=x=70:y=20:w=20:h=24:color=green:t=fill"),
    )
    for fname, vfilter in specs:
        p = workdir / fname
        subprocess.run(
            [
                ffmpeg_path,
                "-v",
                "error",
                "-y",
                "-f",
                "lavfi",
                "-i",
                vfilter,
                "-f",
                "lavfi",
                "-i",
                "anullsrc=r=16000:cl=mono:d=2",
                "-c:v",
                "mpeg4",
                "-pix_fmt",
                "yuv420p",
                "-c:a",
                "pcm_s16le",
                str(p),
            ],
            capture_output=True,
            check=True,
        )
        parts.append(p)
    lst = workdir / "action_list.txt"
    lst.write_text("".join(f"file '{p.as_posix()}'\n" for p in parts), encoding="utf-8")
    out = workdir / "action_6s.mkv"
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
    return out.read_bytes()


def _make_desync_mkv(ffmpeg_path: str, workdir: Path) -> bytes:
    """Create 6s A/V clip: 0-3s red + silence, 3-6s blue + 880Hz tone."""
    p1 = workdir / "desync_0.mkv"
    p2 = workdir / "desync_1.mkv"
    for path, color, audio_src in (
        (p1, "red", "anullsrc=r=16000:cl=mono:d=3"),
        (p2, "blue", "sine=frequency=880:sample_rate=16000:duration=3"),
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
                f"color={color}:s=96x64:r=4:d=3",
                "-f",
                "lavfi",
                "-i",
                audio_src,
                "-c:v",
                "mpeg4",
                "-pix_fmt",
                "yuv420p",
                "-c:a",
                "pcm_s16le",
                str(path),
            ],
            capture_output=True,
            check=True,
        )
    lst = workdir / "desync_list.txt"
    lst.write_text(f"file '{p1.as_posix()}'\nfile '{p2.as_posix()}'\n", encoding="utf-8")
    out = workdir / "desync_6s.mkv"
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
    return out.read_bytes()


def test_batch_d_unsubtitled_action_sequence_multi_route_comparison(
    tmp_path, monkeypatch, clips
):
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

    async def run():
        db_dir = _make_dir(tmp_path, "unsubtitled_routes")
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
                "max_http_attempts": 100,
            },
        )
        try:
            clip_bytes = _make_action_state_mkv(clips.profile["ffmpeg_path"], db_dir)
            req = _budgeted_request(rt, command_id="d-routes-req", root_task="d-routes-task")

            def handler(payload):
                m = payload["model"]
                if m == "video-fixture":
                    return assistant("动作顺序：左侧红块先移向中心与蓝块合成黄块，随后绿块从右侧离开")
                if m == "vision-fixture":
                    return assistant("画面顺序：先左红中蓝，再中心变黄，最后黄块与右绿")
                if m == "asr-fixture":
                    return assistant("无对白")
                return assistant("静音")

            calls = scripted_http(monkeypatch, handler)
            win = {
                "index": 0,
                "start_ms": 0,
                "end_ms": 6000,
                "fetch_start_ms": 0,
                "fetch_end_ms": 6000,
                "frame_count": 4,
            }

            results = {}
            for idx, (mode, inc_audio) in enumerate(
                (("frames", False), ("contact_sheet", False), ("video_clip", True))
            ):
                item = TemporalInput(
                    position=idx,
                    origin={"kind": "local", "media_type": "video"},
                    original=clip_bytes,
                    id=f"act-route-{idx}",
                )
                results[mode] = await observe_media_segment(
                    rt,
                    req,
                    item=item,
                    window_plan=win,
                    admission_check=lambda: None,
                    question="描述无字幕画面中色块移动先后顺序与颜色变化",
                    parallel_modalities=True,
                    visual_mode=mode,
                    video_include_audio=inc_audio,
                )

            assert results["frames"]["visual"]["visual_mode"] == "frames"
            assert len(results["frames"]["visual"]["frame_times_ms"]) >= 3
            assert results["contact_sheet"]["visual"]["visual_mode"] == "contact_sheet"
            assert len(results["contact_sheet"]["visual"]["grid_cells"]) >= 3
            assert results["video_clip"]["visual"]["visual_mode"] == "video_clip"
            assert results["video_clip"]["visual"]["audio_included"] is True
            assert any(
                c["model"] == "video-fixture"
                and any(
                    isinstance(p, dict)
                    and p.get("type") == "video_url"
                    and p["video_url"]["url"].startswith("data:video/mp4;base64,")
                    for p in c["messages"][-1]["content"]
                )
                for c in calls
            )
        finally:
            await pl.terminate()

    asyncio.run(run())


def test_batch_d_av_desync_and_hard_subtitle_waveform_conflict(
    tmp_path, monkeypatch, clips
):
    async def run():
        db_dir = _make_dir(tmp_path, "desync_wf")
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
            clip_bytes = _make_desync_mkv(clips.profile["ffmpeg_path"], db_dir)
            ev = _seed_evidence(rt, evidence_id="ev-d-desync", scope=scope, text="声画冲突样例")
            rev = rt.media_reviews.submit_review(
                scope=scope,
                account_id="official/app-123",
                source_evidence_id=ev["id"],
                media_platform="qq",
                media_key="qq-desync-6s",
                request_text="核对0-3秒与3-6秒声画及硬字幕关系",
                duration_ms=6_000,
                window_ms=3_000,
                detect_hard_subtitles=True,
            )

            def resolver(_r, seg):
                idx = int(seg["segment_index"])
                return TemporalInput(
                    position=idx,
                    origin={"kind": "local", "media_type": "video"},
                    original=clip_bytes,
                    id=f"desync-{idx}",
                )

            def handler(payload):
                m = payload["model"]
                sys_msg = payload["messages"][0]["content"]
                usr = payload["messages"][-1]["content"]
                if "媒体内容综合助手" in sys_msg:
                    return assistant(
                        json.dumps(
                            {
                                "overall_summary": "0-3秒红屏静音，3-6秒蓝屏出现880Hz提示音但硬字幕声称静音。",
                                "audio_visual_links": [
                                    "0-3秒红屏无声，3-6秒实际听到880Hz音调与硬字幕声称无声矛盾"
                                ],
                                "events": [
                                    {"segment_index": 0, "range_ms": [0, 3000], "summary": "红屏静音"},
                                    {"segment_index": 1, "range_ms": [3000, 6000], "summary": "蓝屏硬字幕声称无声但实测880Hz有声"},
                                ],
                                "causal_links": [],
                                "ending_twist": "",
                                "uncertainties": [],
                            },
                            ensure_ascii=False,
                        )
                    )
                if isinstance(usr, list) and "只提取裁剪区域内" in usr[0].get("text", ""):
                    return assistant("硬字幕：SUB SOUND STOPPED")
                if m == "asr-fixture":
                    return assistant("无对白")
                if m == "audio-fixture":
                    return assistant("声音描述")
                return assistant("画面颜色变化")

            scripted_http(monkeypatch, handler)
            for _ in range(4):
                assert await rt.media_reviews.run_next(segment_source_resolver=resolver) is True

            done = rt.media_reviews.get_review(rev["id"], scope=scope)
            assert done["status"] == "complete"
            qa = await rt.media_reviews.query_review(
                rev["id"],
                scope=scope,
                question="3-6秒硬字幕和声音波形一致吗？",
                range_ms=(3000, 6000),
            )
            wfs = qa["audio_waveforms"]
            assert len(wfs) == 1
            assert wfs[0]["non_silent_ranges_ms"] == [[3000, 6000]]
            assert wfs[0]["silence_ranges_ms"] == []
            assert any(750 <= t["frequency_hz"] <= 950 for t in wfs[0]["tones"])
            assert "880" in qa["audio_visual_links"][0]
        finally:
            await pl.terminate()

    asyncio.run(run())


def test_batch_d_qq_share_ask_background_complete_and_revisit_flow(
    tmp_path, monkeypatch, clips
):
    async def run():
        db_dir = _make_dir(tmp_path, "qq_flow")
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
        qq_scope = "napcat/bot-2/group/group-456"
        try:
            clip_bytes = _make_action_state_mkv(clips.profile["ffmpeg_path"], db_dir)
            clip_file = db_dir / "qq_flow_6s.mkv"
            clip_file.write_bytes(clip_bytes)

            def handler(payload):
                m = payload["model"]
                tools = payload.get("tools") or []
                msgs = payload["messages"]
                if tools:
                    last = msgs[-1]
                    if last.get("role") == "tool":
                        tool_res = last.get("content", "")
                        if "reinspection" in tool_res:
                            return assistant("我已按你的追问回看了开头与片尾色块交接并复核完成。")
                        if "total_segments" in tool_res and "running" in tool_res:
                            return assistant("目前后台还在按段查看中。")
                        return assistant("已开始在后台完整查看这段视频。")
                    utext = json.dumps(msgs[-1], ensure_ascii=False)
                    rev_row = rt.repository.connection.execute(
                        "SELECT id FROM yy_media_review_jobs WHERE scope=? ORDER BY created_at DESC LIMIT 1",
                        (qq_scope,),
                    ).fetchone()
                    if "开头和片尾" in utext and rev_row:
                        return _tool_call(
                            "tc-revisit",
                            "manage_media_review",
                            {
                                "action": "query",
                                "review_id": rev_row["id"],
                                "question": "开头和片尾色块状态有何关联？",
                                "focus": "visual_detail",
                                "reinspect": True,
                            },
                        )
                    if "进度如何" in utext and rev_row:
                        return _tool_call(
                            "tc-mid",
                            "manage_media_review",
                            {"action": "status", "review_id": rev_row["id"]},
                        )
                    return _tool_call(
                        "tc-start",
                        "manage_media_review",
                        {
                            "action": "start",
                            "question": "完整查看无字幕动作过程",
                            "notify_on_complete": True,
                        },
                    )
                if "媒体内容综合助手" in msgs[0]["content"]:
                    return assistant(
                        json.dumps(
                            {
                                "overall_summary": "红色块从左侧移动到中间变为黄色并由绿色块离开。",
                                "events": [
                                    {"segment_index": 0, "range_ms": [0, 6000], "summary": "红蓝变黄绿离场"}
                                ],
                                "causal_links": ["左侧红块靠近引发变黄"],
                                "ending_twist": "绿块右侧退场",
                                "uncertainties": [],
                            },
                            ensure_ascii=False,
                        )
                    )
                if m == "asr-fixture":
                    return assistant("无对白")
                if m == "audio-fixture":
                    return assistant("全程静音")
                return assistant("无字幕动作画面清晰")

            calls = scripted_http(monkeypatch, handler)

            # 1. Share & start background review
            msg1 = onebot("d-qq-1", [], text="请帮我完整看一遍这段视频")
            parts1 = msg1.get_messages()
            msg1.get_messages = lambda: [*parts1, component("Video", clip_file)]
            await pl.ingress_event(msg1)
            while rt.repository.connection.execute(
                "SELECT 1 FROM yy_jobs WHERE kind='ingress' AND state='pending'"
            ).fetchone():
                await rt.run_next()
            assert (await rt.send_next())["state"] == "submitted"

            rev_id = rt.repository.connection.execute(
                "SELECT id FROM yy_media_review_jobs WHERE scope=? ORDER BY created_at DESC LIMIT 1",
                (qq_scope,),
            ).fetchone()["id"]

            # 2. Ask progress mid-run -> honest non-complete status
            msg2 = onebot("d-qq-2", [], text="目前进度如何？")
            await pl.ingress_event(msg2)
            while rt.repository.connection.execute(
                "SELECT 1 FROM yy_jobs WHERE kind='ingress' AND state='pending'"
            ).fetchone():
                await rt.run_next()
            assert (await rt.send_next())["state"] == "submitted"

            assert await rt.media_reviews.run_next() is True
            scanned = rt.media_reviews.get_review(rev_id, scope=qq_scope)
            assert scanned["segments"][0]["result"]["visual"]["visual_mode"] == "contact_sheet"
            assert scanned["chapter_checkpoints"] == [] and scanned["synthesis"] is None

            assert await rt.media_reviews.run_next() is True
            checkpointed = rt.media_reviews.get_review(rev_id, scope=qq_scope)
            assert len(checkpointed["chapter_checkpoints"]) == 1
            assert checkpointed["synthesis"] is None

            assert await rt.media_reviews.run_next() is True
            done = rt.media_reviews.get_review(rev_id, scope=qq_scope)
            assert done["status"] == "complete"
            assert done["notified_speech_id"] is not None

            # 4. Revisit question + reinspect persistence & reuse check
            msg3 = onebot("d-qq-3", [], text="开头和片尾分别是怎么变的？帮忙再复核一下")
            await pl.ingress_event(msg3)
            while rt.repository.connection.execute(
                "SELECT 1 FROM yy_jobs WHERE kind='ingress' AND state='pending'"
            ).fetchone():
                await rt.run_next()
            assert (await rt.send_next())["state"] == "submitted"

            rev_after = rt.media_reviews.get_review(rev_id, scope=qq_scope)
            assert len(rev_after["supplemental_observations"]) == 1

            before_reuse = len(calls)
            re_cached = await rt.media_reviews.query_review(
                rev_id,
                scope=qq_scope,
                question="开头和片尾的动作怎么前后呼应？" if False else "开头和片尾色块状态有何关联？",
                focus="visual_detail",
                reinspect=True,
            )
            assert re_cached["reinspection"]["reused"] is True
            assert len(calls) == before_reuse
        finally:
            await pl.terminate()

    asyncio.run(run())


def test_batch_d_long_segment_low_remaining_lease_defers_synthesis_to_fresh_step(
    tmp_path, monkeypatch, clips
):
    async def run():
        db_dir = _make_dir(tmp_path, "lease_defer")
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
            import astrbot_plugin_yingying_core.media_review_jobs as mrj

            orig_clock = rt.clock
            offset_ms = [0]
            fake_clock = lambda: orig_clock() + offset_ms[0]
            rt.clock = fake_clock
            rt.scheduler.clock = fake_clock
            rt.gateway.clock = fake_clock
            rt.delivery.clock = fake_clock

            clip_bytes = _make_action_state_mkv(clips.profile["ffmpeg_path"], db_dir)
            ev = _seed_evidence(
                rt,
                evidence_id="ev-d-lease-1",
                scope=scope,
                text="长分段低余量租约退避测试",
            )
            rev = rt.media_reviews.submit_review(
                scope=scope,
                account_id="official/app-123",
                source_evidence_id=ev["id"],
                media_platform="qq",
                media_key="qq-media:d-lease-media-0",
                request_text="查看这段视频过程并总结",
                duration_ms=6_000,
                window_ms=12_000,
                notify_on_complete=True,
            )

            def resolver(_r, _seg):
                return TemporalInput(
                    position=0,
                    origin={"kind": "local", "media_type": "video"},
                    original=clip_bytes,
                    id="d-lease-0",
                )

            advanced = [False]
            orig_observe = mrj.observe_media_segment

            async def timed_observe(*args, **kwargs):
                res = await orig_observe(*args, **kwargs)
                if not advanced[0]:
                    advanced[0] = True
                    # Simulate a slow segment that consumed 190s of the 240s lease (<65s left).
                    offset_ms[0] += 190_000
                return res

            monkeypatch.setattr(mrj, "observe_media_segment", timed_observe)

            def handler(payload):
                m = payload["model"]
                msgs = payload["messages"]
                if "媒体内容综合助手" in msgs[0]["content"]:
                    return assistant(
                        json.dumps(
                            {
                                "overall_summary": "合成步骤在独立租约下完成。",
                                "events": [
                                    {
                                        "segment_index": 0,
                                        "range_ms": [0, 6000],
                                        "summary": "红蓝黄绿变化",
                                    }
                                ],
                                "causal_links": [],
                                "ending_twist": "绿块收尾",
                                "uncertainties": [],
                            },
                            ensure_ascii=False,
                        )
                    )
                if m == "vision-fixture":
                    return assistant("红蓝黄绿方块依次移动")
                if m == "asr-fixture":
                    return assistant("无对白")
                return assistant("静音")

            scripted_http(monkeypatch, handler)

            # Step 1 finishes the slow segment without STALE_EXECUTOR and defers synthesis.
            assert await rt.media_reviews.run_next(segment_source_resolver=resolver) is True
            mid = rt.media_reviews.get_review(rev["id"], scope=scope)
            assert mid["segments"][0]["status"] == "observed"
            assert mid["status"] == "running"
            assert mid["synthesis"] is None
            assert mid["notified_speech_id"] is None

            # The chapter and final synthesis each advance without a 30s heartbeat dependency.
            assert await rt.media_reviews.run_next(segment_source_resolver=resolver) is True
            chapter_done = rt.media_reviews.get_review(rev["id"], scope=scope)
            assert chapter_done["status"] == "running"
            assert chapter_done["chapter_checkpoints"]
            assert chapter_done["synthesis"] is None
            assert await rt.media_reviews.run_next(segment_source_resolver=resolver) is True
            done = rt.media_reviews.get_review(rev["id"], scope=scope)
            assert done["status"] == "complete"
            assert (done.get("synthesis") or {}).get("overall_summary")
            assert done["notified_speech_id"] is not None
        finally:
            await pl.terminate()

    asyncio.run(run())
