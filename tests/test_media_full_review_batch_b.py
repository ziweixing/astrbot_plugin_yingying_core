"""Offline & real-FFmpeg tests for Batch B: full baseline planning, multimodal sound/ASR/hard-subtitles, Bilibili CID & header cache, and QQ ingress."""

import asyncio
from datetime import datetime
import json
import shutil
import subprocess
from types import SimpleNamespace

import pytest

from astrbot_plugin_yingying_core.adapters import bilibili_video
from astrbot_plugin_yingying_core.adapters.bilibili_video import (
    BilibiliVideo,
    VideoPage,
    parse_bilibili_page_param,
    video_page,
)
from astrbot_plugin_yingying_core.contracts import ContextPacket, ModelRequest
from astrbot_plugin_yingying_core.media_review import (
    observe_media_full_baseline,
    observe_media_segment,
    slice_timed_cues,
)
from astrbot_plugin_yingying_core.media_timeline import plan_full_baseline_windows
from astrbot_plugin_yingying_core.temporal_media import TemporalInput
from test_f1_accounts import onebot
from test_f2_memory_tool import scripted_http
from test_images_m1 import assistant, setup
from test_m3x_qq_native import drain
from test_n5_bilibili_visit import (
    BV,
    CID,
    dash_fixture as n5_dash_fixture,
    install_sdk,
    serve_ranges,
)
from test_temporal_media_m2 import (
    RGB_frames,
    assert_sound,
    clips as m2_clips,
    component,
)

clips = m2_clips
dash_fixture = n5_dash_fixture


def _budgeted_request(
    runtime, *, command_id: str, root_task: str, scope: str | None = None
) -> ModelRequest:
    day = datetime.fromtimestamp(
        runtime.clock() / 1000, runtime.gateway.timezone
    ).date().isoformat()
    runtime.gateway.configure_bucket(period=day, category="total", limit=None)
    runtime.gateway.configure_bucket(period=day, category="purpose:chat", limit=None)
    runtime.gateway.configure_bucket(period=root_task, category="task", limit=None)
    return ModelRequest(
        command_id=command_id,
        purpose="chat",
        profile="m2-chat-v1",
        provider_id=runtime.provider_id,
        model=runtime.model,
        packet=ContextPacket(
            scope=scope or runtime.release_profile.owned_scope,
            actor_id="self:yingying",
            persona_version=runtime.current_persona().version,
            state_revision=0,
            kb_revision="not_verified",
            evidence_refs=(),
            messages=({"role": "user", "content": "完整观察媒体段落"},),
            token_estimate=64,
        ),
        output_cap=None,
        deadline=runtime.clock() + 180_000,
        root_task=root_task,
    )


def test_batch_b_full_baseline_window_planner_and_subtitle_slicing():
    wins = plan_full_baseline_windows(65_000)
    assert [(w["start_ms"], w["end_ms"], w["frame_count"]) for w in wins] == [
        (0, 20_000, 10),
        (20_000, 40_000, 10),
        (40_000, 60_000, 10),
        (60_000, 65_000, 3),
    ]

    with_overlap = plan_full_baseline_windows(45_000, overlap_ms=2_000)
    assert [(w["start_ms"], w["end_ms"], w["fetch_start_ms"], w["fetch_end_ms"]) for w in with_overlap] == [
        (0, 20_000, 0, 20_000),
        (20_000, 40_000, 18_000, 40_000),
        (40_000, 45_000, 38_000, 45_000),
    ]

    unknown = plan_full_baseline_windows(None)
    assert len(unknown) == 1 and unknown[0]["unknown_duration"] is True
    assert (unknown[0]["start_ms"], unknown[0]["end_ms"]) == (0, 20_000)

    sliced = slice_timed_cues(
        [
            {"index": 0, "start_ms": 1_000, "end_ms": 4_000, "text": "第一句台词"},
            {"index": 1, "start_ms": 18_000, "end_ms": 22_000, "text": "跨窗台词"},
        ],
        0,
        20_000,
    )
    assert [c["text"] for c in sliced["cues"]] == ["第一句台词", "跨窗台词"]
    assert sliced["covered_ms"] == [[1_000, 4_000], [18_000, 20_000]]
    assert sliced["gaps_ms"] == [[0, 1_000], [4_000, 18_000]]


def test_batch_b_subtitled_video_still_runs_sound_model_and_unsubtitled_runs_asr_plus_audio(
    tmp_path, monkeypatch, clips
):
    ffmpeg = shutil.which("ffmpeg")
    if not ffmpeg:
        pytest.skip("Test requires ffmpeg on PATH")
    long_unsub = tmp_path / "unsub_24s.mkv"
    subprocess.run(
        [
            ffmpeg,
            "-v",
            "error",
            "-y",
            "-f",
            "lavfi",
            "-i",
            "color=blue:s=64x48:r=4:d=24",
            "-f",
            "lavfi",
            "-i",
            "sine=frequency=520:duration=24",
            "-c:v",
            "mpeg4",
            "-c:a",
            "pcm_s16le",
            str(long_unsub),
        ],
        capture_output=True,
        check=True,
    )

    async def run():
        runtime, plugin = await setup(tmp_path, monkeypatch, profile_extra=clips.profile)
        try:
            # 1. Subtitled short video: MUST still invoke audio-fixture (sound) without invoking asr-fixture!
            req1 = _budgeted_request(runtime, command_id="b-sub-1", root_task="task-b-sub")
            calls1 = scripted_http(
                monkeypatch,
                [
                    assistant("画面红蓝切换"),
                    assistant("听到一段稳定正弦持续音，无背景杂音"),
                ],
            )
            sub_bytes = clips.video.read_bytes()
            sub_cues = [
                {"index": 0, "start_ms": 0, "end_ms": 2_000, "text": "这是外挂时间字幕", "language": "ai-zh"}
            ]
            res_sub = await observe_media_full_baseline(
                runtime,
                req1,
                item_factory=lambda w: TemporalInput(
                    position=w["index"],
                    origin={"kind": "bilibili", "media_type": "video"},
                    original=sub_bytes,
                    id=f"sub-seg-{w['index']}",
                ),
                duration_ms=2_000,
                admission_check=lambda: None,
                timed_subtitles=sub_cues,
                synthesis_done=True,
            )
            assert len(calls1) == 2
            assert RGB_frames(calls1[0])
            assert_sound(calls1[1], "audio-fixture")
            seg0 = res_sub["segments"][0]
            assert seg0["dialogue"]["source"] == "timed_subtitles"
            assert "这是外挂时间字幕" in seg0["dialogue"]["text"]
            assert seg0["sound"]["status"] == "observed"
            assert seg0["sound"]["padding_silence_separate"] is True
            assert res_sub["coverage"]["status"] == "complete"

            # 2. Unsubtitled 24s video -> 2 baseline windows (20s + 4s tail), invokes frames + ASR + sound on BOTH!
            req2 = _budgeted_request(runtime, command_id="b-unsub-2", root_task="task-b-unsub")
            unsub_bytes = long_unsub.read_bytes()
            calls2 = scripted_http(
                monkeypatch,
                [
                    assistant("0到20秒蓝色画面"),
                    assistant("前20秒无人声对白"),
                    assistant("前20秒持续低鸣"),
                    assistant("20到24秒结尾仍是蓝色"),
                    assistant("尾段无人声对白"),
                    assistant("尾段声音渐弱"),
                ],
            )
            res_unsub = await observe_media_full_baseline(
                runtime,
                req2,
                item_factory=lambda w: TemporalInput(
                    position=w["index"],
                    origin={"kind": "local", "media_type": "video"},
                    original=unsub_bytes,
                    id=f"unsub-seg-{w['index']}",
                ),
                duration_ms=24_000,
                admission_check=lambda: None,
                synthesis_done=True,
            )
            assert res_unsub["windows_planned"] == 2
            assert len(calls2) == 6
            assert_sound(calls2[1], "asr-fixture")
            assert_sound(calls2[2], "audio-fixture")
            assert_sound(calls2[4], "asr-fixture")
            assert_sound(calls2[5], "audio-fixture")
            assert res_unsub["segments"][0]["dialogue"]["source"] == "asr"
            assert res_unsub["segments"][1]["planned_range_ms"] == [20_000, 24_000]
            assert res_unsub["segments"][1]["sound"]["clip_range_ms"] == [20_000, 24_000]
            assert all(20_000 <= t < 24_000 for t in res_unsub["segments"][1]["visual"]["frame_times_ms"])
            assert res_unsub["coverage"]["status"] == "complete"
        finally:
            await plugin.terminate()

    asyncio.run(run())


def test_batch_b_hard_subtitles_missing_audio_model_and_unreadable_segment_distinction(
    tmp_path, monkeypatch, clips
):
    ffmpeg = shutil.which("ffmpeg")
    if not ffmpeg:
        pytest.skip("Test requires ffmpeg on PATH")
    hs_vid = tmp_path / "silent_hardsub.mkv"
    subprocess.run(
        [
            ffmpeg,
            "-v",
            "error",
            "-y",
            "-f",
            "lavfi",
            "-i",
            "color=green:s=64x40:r=4:d=2",
            "-f",
            "lavfi",
            "-i",
            "color=white:s=64x24:r=4:d=2",
            "-filter_complex",
            "[0:v][1:v]vstack=inputs=2[v]",
            "-map",
            "[v]",
            "-c:v",
            "mpeg4",
            str(hs_vid),
        ],
        capture_output=True,
        check=True,
    )

    async def run():
        # Sub-case 1: Video-only (no audio track) + hard subtitle bottom crop
        c1 = tmp_path / "case1"
        c1.mkdir()
        rt1, pl1 = await setup(c1, monkeypatch, profile_extra=clips.profile)
        try:
            req1 = _budgeted_request(rt1, command_id="b-hs-1", root_task="task-b-hs")
            calls1 = scripted_http(
                monkeypatch,
                [
                    assistant("上方是绿色画面，下方有白底条"),
                    assistant("硬字幕内容：片尾彩蛋预告"),
                ],
            )
            hs_bytes = hs_vid.read_bytes()
            res_hs = await observe_media_full_baseline(
                rt1,
                req1,
                item_factory=lambda w: TemporalInput(
                    position=w["index"],
                    origin={"kind": "local", "media_type": "video"},
                    original=hs_bytes,
                    id="hs-seg-0",
                ),
                duration_ms=2_000,
                admission_check=lambda: None,
                detect_hard_subtitles=True,
                synthesis_done=True,
            )
            assert len(calls1) == 2
            top_px = RGB_frames(calls1[0])[0][1]
            bot_crop_px = RGB_frames(calls1[1])[0][1]
            assert top_px[1] > top_px[0] + 60  # top is green
            assert bot_crop_px[0] > 200 and bot_crop_px[1] > 200 and bot_crop_px[2] > 200  # cropped bottom is white
            seg = res_hs["segments"][0]
            assert seg["tracks"]["audio"] == "not_applicable"
            assert seg["sound"]["status"] == "no_track"
            assert seg["hard_subtitles"]["status"] == "observed"
            assert "片尾彩蛋预告" in seg["hard_subtitles"]["text"]
            assert res_hs["coverage"]["status"] == "complete"
            assert res_hs["coverage"]["tracks"]["audio"]["status"] == "not_applicable"

            # Sub-case 2: Corrupted segment bytes -> unreadable & unknown tracks, NOT no_track
            req_bad = _budgeted_request(rt1, command_id="b-bad", root_task="task-b-bad")
            res_bad = await observe_media_full_baseline(
                rt1,
                req_bad,
                item_factory=lambda w: TemporalInput(
                    position=0,
                    origin={"kind": "local", "media_type": "video"},
                    original=b"corrupt-garbage-not-media",
                    id="bad-seg-0",
                ),
                duration_ms=2_000,
                admission_check=lambda: None,
                synthesis_done=True,
            )
            bad_seg = res_bad["segments"][0]
            assert bad_seg["status"] == "media_unreadable"
            assert bad_seg["tracks"]["video"] == "unknown"
            assert bad_seg["tracks"]["audio"] == "unknown"
            assert res_bad["coverage"]["status"] == "failed"
        finally:
            await pl1.terminate()

        # Sub-case 3: Audio track present, audio caption model unbound (only ASR bound) -> partial!
        no_audio_profile = {k: v for k, v in clips.profile.items() if k != "audio"}
        c2 = tmp_path / "case2"
        c2.mkdir()
        rt2, pl2 = await setup(c2, monkeypatch, profile_extra=no_audio_profile)
        try:
            req2 = _budgeted_request(rt2, command_id="b-noaud", root_task="task-b-noaud")
            calls2 = scripted_http(
                monkeypatch,
                [
                    assistant("画面红蓝"),
                    assistant("ASR 转写到一句话"),
                ],
            )
            res_noaud = await observe_media_full_baseline(
                rt2,
                req2,
                item_factory=lambda w: TemporalInput(
                    position=w["index"],
                    origin={"kind": "local", "media_type": "video"},
                    original=clips.video.read_bytes(),
                    id="noaud-seg-0",
                ),
                duration_ms=2_000,
                admission_check=lambda: None,
                synthesis_done=True,
            )
            assert len(calls2) == 2
            s = res_noaud["segments"][0]
            assert s["dialogue"]["source"] == "asr"
            assert s["sound"]["status"] == "model_unavailable"
            assert res_noaud["coverage"]["status"] == "partial"
        finally:
            await pl2.terminate()

    asyncio.run(run())


def test_batch_b_bilibili_multipart_cid_timed_subtitles_and_dash_header_cache(
    tmp_path, monkeypatch, clips, dash_fixture
):
    assert parse_bilibili_page_param(f"https://www.bilibili.com/video/{BV}/?p=2&t=15") == 2
    assert parse_bilibili_page_param(f"https://www.bilibili.com/video/{BV}/") == 1
    assert parse_bilibili_page_param("bad-url") == 1

    # Bilibili multi-part CID precision: selecting P2 / CID=999999 never returns P1!
    view_data = {
        "bvid": BV,
        "aid": 123456,
        "title": "分P测试视频",
        "desc": "多P描述",
        "owner": {"mid": 701, "name": "UP主"},
        "pubdate": 1784114238,
        "pages": [
            {"page": 1, "cid": CID, "part": "第一P", "duration": 100},
            {"page": 2, "cid": 999999, "part": "第二P", "duration": 240},
        ],
    }
    p2_by_num = video_page(BV, view_data, page_num=2)
    p2_by_cid = video_page(BV, view_data, cid=999999)
    assert p2_by_num == p2_by_cid
    assert p2_by_num.cid == 999999 and p2_by_num.page == 2
    assert p2_by_num.url == f"https://www.bilibili.com/video/{BV}/?p=2"
    assert p2_by_num.source()["page"] == 2

    # Timed subtitles & DASH header cache across two windows
    playurl, data = dash_fixture
    requested = []
    serve_ranges(monkeypatch, data, requested)

    cookie_path = tmp_path / "bili.json"
    cookie_path.write_text('{"SESSDATA":"offline-session","bili_jct":"csrf"}', encoding="utf-8")
    platform = BilibiliVideo(str(cookie_path), "701")

    fake_cues = [
        {"from": 1.25, "to": 3.5, "content": "开场台词"},
        {"from": 22.0, "to": 25.4, "content": "第二段台词"},
    ]

    async def fake_fetch_sub(url, *, limit):
        return url, "application/json", json.dumps({"body": fake_cues}).encode()

    monkeypatch.setattr(
        platform,
        "video",
        lambda bvid: SimpleNamespace(
            get_info=lambda: asyncio.sleep(0, result=view_data),
            get_aid=lambda: 123456,
            get_subtitle=lambda cid: asyncio.sleep(
                0,
                result={
                    "subtitles": [
                        {"lan": "ai-zh", "subtitle_url": "//aisubtitle.hdslb.com/bfs/sub.json"}
                    ]
                },
            ),
            get_download_url=lambda cid, html5=True: asyncio.sleep(0, result=playurl),
        ),
    )

    from astrbot_plugin_yingying_core.temporal_media import FFmpeg

    decoder = FFmpeg(clips.profile["ffmpeg_path"], clips.profile["ffprobe_path"])

    async def run():
        with monkeypatch.context() as sub_mp:
            sub_mp.setattr(bilibili_video, "fetch_web_resource", fake_fetch_sub)
            timed = await platform.read_timed_subtitles(BV, 999999)
        assert timed["status"] == "observed"
        assert timed["covers_ms"] == [1250, 25400]
        assert timed["cues"][0]["start_ms"] == 1250 and timed["cues"][0]["end_ms"] == 3500
        assert timed["cues"][1]["text"] == "第二段台词"

        p1 = await platform.read_page(BV, page=1)
        assert p1.cid == CID and p1.page == 1
        header_cache = {}
        w0 = await platform.read_media(
            p1,
            options={"start": 0.0, "end": 20.0, "modalities": ("frames", "audio")},
            decoder=decoder,
            header_cache=header_cache,
        )
        req_count_after_w0 = len(requested)
        assert w0 is not None and len(header_cache) == 2

        w1 = await platform.read_media(
            p1,
            options={"start": 20.0, "end": 40.0, "modalities": ("frames", "audio")},
            decoder=decoder,
            header_cache=header_cache,
        )
        assert w1 is not None
        # Window 0 needed 4 range calls (init+sidx+data for video & audio); Window 1 skipped both init+sidx!
        assert req_count_after_w0 == 4
        assert len(requested) == 6

    asyncio.run(run())


def test_batch_b_qq_ingress_video_to_baseline_review(tmp_path, monkeypatch, clips):
    async def run():
        runtime, plugin = await setup(tmp_path, monkeypatch, profile_extra=clips.profile)
        try:
            incoming = onebot("qq-full-b", [], text="先看这个短片")
            parts = incoming.get_messages()
            incoming.get_messages = lambda: [*parts, component("Video", clips.video)]
            calls = scripted_http(
                monkeypatch,
                [
                    assistant("概览画面红蓝切换"),
                    assistant("概览无对白"),
                    assistant("概览听到持续音"),
                    assistant("收到了先看概览"),
                    assistant("完整段看到红转蓝两色块"),
                    assistant("完整段无对白"),
                    assistant("完整段持续660Hz音调"),
                ],
            )
            await plugin.ingress_event(incoming)
            await drain(runtime)
            db = runtime.repository.connection
            row = db.execute(
                "SELECT m.*, e.revision, e.scope FROM yy_temporal_media m "
                "JOIN yy_evidence e ON e.id = m.evidence_id"
            ).fetchone()
            assert row is not None
            stored_row = runtime.media._read(row["scope"], row)
            origin = json.loads(row["origin_json"])
            dur_ms = 2_000
            req = _budgeted_request(
                runtime,
                command_id="qq-b-full",
                root_task="qq-b-task",
                scope=row["scope"],
            )
            baseline = await observe_media_full_baseline(
                runtime,
                req,
                item_factory=lambda w: TemporalInput(
                    position=w["index"],
                    origin=origin,
                    original=stored_row["original"],
                    id=row["id"],
                ),
                duration_ms=dur_ms,
                admission_check=lambda: None,
                synthesis_done=True,
            )
            assert baseline["coverage"]["status"] == "complete"
            seg = baseline["segments"][0]
            assert len(seg["visual"]["frame_times_ms"]) >= 2
            assert seg["sound"]["clip_range_ms"] == [0, 2_000]
            assert len(calls) == 7
        finally:
            await plugin.terminate()

    asyncio.run(run())
