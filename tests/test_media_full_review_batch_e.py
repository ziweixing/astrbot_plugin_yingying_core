"""Offline & real-FFmpeg tests for Batch E: 10+ minute long-form 31-segment hierarchical synthesis and multi-group concurrency/restart matrix."""

import asyncio
import json
import subprocess
from pathlib import Path
from types import SimpleNamespace

import pytest

from astrbot_plugin_yingying_core.adapters.bilibili_video import VideoPage
from astrbot_plugin_yingying_core.adapters.qq_accounts import AccountKey
from astrbot_plugin_yingying_core.audience_sharing import normalize_share_url
from astrbot_plugin_yingying_core.contracts import Actor
from astrbot_plugin_yingying_core.media_review_synthesis import CHAPTER_SEGMENT_SIZE
from astrbot_plugin_yingying_core.media_timeline import TimeRangeMs, evaluate_coverage
from astrbot_plugin_yingying_core.platform_visit import MessageShareQueue
from astrbot_plugin_yingying_core.store import StoreError
from astrbot_plugin_yingying_core.temporal_media import MediaWindow, TemporalInput, store_media
from test_autonomous_interest_stage_a import _seed_evidence
from test_bilibili_share import _card_part, _stub_media_observation
from test_f1_accounts import onebot
from test_f2_memory_tool import scripted_http
from test_images_m1 import assistant, setup
from test_temporal_media_m2 import clips as m2_clips

clips = m2_clips


def test_bilibili_review_reloads_archived_part_after_restart_and_reinspects(tmp_path, monkeypatch, clips):
    from astrbot_plugin_yingying_core.assembly_plugin import assemble_plugin_mvp0
    from test_lifecycle import plugin_class

    directory = _make_dir(tmp_path, "bilibili_review_restart")
    profile = {**clips.profile, "media_full_review_enabled": True, "max_http_attempts": 30}
    clip = _make_av_clip(clips.profile["ffmpeg_path"], directory / "part.mkv", duration_s=4)
    bvid = "BV1MULTIP002"
    fetches = []

    class BilibiliWindows:
        uid = "123"

        async def verify(self):
            pass

        async def read_media(self, page, *, options, decoder):
            fetches.append((page.bvid, page.cid, page.page, options["start"], options["end"], options["frame_count"]))
            return MediaWindow(duration=4, end=options["end"], original=clip, tracks={})

    async def run():
        rt, pl = await setup(directory, monkeypatch, profile_extra=profile)
        try:
            rt.share_visits = MessageShareQueue(rt, BilibiliWindows())
            scope = rt.release_profile.owned_scope
            source = _seed_evidence(rt, evidence_id="multipart-preview", scope=scope,
                                    text="旧 B 站预览", kind="bilibili_video_observation")
            with rt.repository.transaction() as conn:
                # The older preview has no original and carries the part only in its canonical URL.
                store_media(conn, source["id"], [
                    TemporalInput(position=position, origin={
                        "kind": "bilibili", "media_type": "video", "bvid": bvid,
                        "aid": 9001, "cid": cid, "duration": 4,
                        "url": f"https://www.bilibili.com/video/{bvid}/?p={part}",
                    })
                    for position, part, cid in ((0, 1, 1001), (1, 2, 2002))
                ])
            review = rt.media_reviews.submit_review(
                scope=scope, account_id="official/app-123", source_evidence_id=source["id"],
                media_platform="bilibili", media_key=f"{bvid}#cid:2002", request_text="检查第二集",
                duration_ms=4000, window_ms=2000,
            )
            scripted_http(monkeypatch, [assistant("观察到 P2 的前半段")] * 3)
            assert await rt.media_reviews.run_next()
            assert rt.media_reviews.get_review(review["id"], scope=scope)["observed_segments"] == 1
            assert [fetch[:5] for fetch in fetches] == [(bvid, 2002, 2, 0.0, 2.0)]
        finally:
            await pl.terminate()

        context = SimpleNamespace(get_platform_inst=lambda name: None, get_config=lambda: {})
        rt, binding, deletions, probe = assemble_plugin_mvp0(context, directory / "profile.json")
        pl = plugin_class()(context, {"enabled": True})
        pl.bind_runtime(rt, binding, deletion_manifest=deletions, legacy_writer_probe=probe)
        await pl.initialize()
        rt.background.cancel()
        await asyncio.gather(rt.background, return_exceptions=True)
        try:
            rt.share_visits = MessageShareQueue(rt, BilibiliWindows())
            scripted_http(monkeypatch, [assistant("观察到 P2 的后半段")] * 8)
            assert await rt.media_reviews.run_next()
            done = rt.media_reviews.get_review(review["id"], scope=scope)
            assert done["observed_segments"] == 2
            assert [fetch[:5] for fetch in fetches] == [
                (bvid, 2002, 2, 0.0, 2.0), (bvid, 2002, 2, 2.0, 4.0),
            ]
            answer = await rt.media_reviews.query_review(
                review["id"], scope=scope, question="复查后半段", range_ms=(2500, 3500),
                reinspect=True, frame_count=5,
            )
            assert answer["reinspection"]["status"] == "observed"
            assert answer["reinspection"]["planned_range_ms"] == [2500, 3500]
            assert fetches[-1] == (bvid, 2002, 2, 2.5, 3.5, 5)

            for changes, reason in (
                ({"media_key": f"{bvid}#cid:3003"}, "MEDIA_UNAVAILABLE"),
                ({"scope": "napcat/bot-2/group/group-456"}, "STALE_CONTEXT"),
                ({"source_evidence_revision": 2}, "STALE_CONTEXT"),
            ):
                with pytest.raises(StoreError, match=reason):
                    await rt.resolve_bilibili_review_segment(
                        {**done, **changes}, {"segment_index": 1}, admission_check=None,
                    )
            with rt.repository.transaction() as conn:
                conn.execute(
                    "INSERT INTO yy_memory_reset SELECT 1,?,ingest_seq,? FROM yy_evidence WHERE id=?",
                    ("test-reset", rt.clock(), source["id"]),
                )
            with pytest.raises(StoreError, match="STALE_CONTEXT"):
                await rt.resolve_bilibili_review_segment(
                    done, {"segment_index": 1}, admission_check=None,
                )
            assert len(fetches) == 3
        finally:
            await pl.terminate()

    asyncio.run(run())


def _make_dir(base: Path, name: str) -> Path:
    d = base / name
    d.mkdir(parents=True, exist_ok=True)
    return d


def _make_620s_fast_mkv(ffmpeg_path: str, workdir: Path) -> bytes:
    """Create a real 620-second valid MKV via 20s encode + zero-reencode stream concat (<1s)."""
    unit = workdir / "unit20.mkv"
    subprocess.run(
        [
            ffmpeg_path,
            "-v",
            "error",
            "-y",
            "-f",
            "lavfi",
            "-i",
            "color=red:s=32x24:r=1:d=20",
            "-f",
            "lavfi",
            "-i",
            "sine=frequency=440:duration=20:sample_rate=8000",
            "-c:v",
            "mpeg4",
            "-c:a",
            "pcm_s16le",
            str(unit),
        ],
        capture_output=True,
        check=True,
    )
    concat_list = workdir / "list31.txt"
    concat_list.write_text(
        "\n".join(f"file '{unit.as_posix()}'" for _ in range(31)) + "\n",
        encoding="utf-8",
    )
    out = workdir / "long620.mkv"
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
            str(concat_list),
            "-c",
            "copy",
            str(out),
        ],
        capture_output=True,
        check=True,
    )
    return out.read_bytes()


def _make_av_clip(ffmpeg_path: str, out_path: Path, *, duration_s: int) -> bytes:
    subprocess.run(
        [
            ffmpeg_path,
            "-v",
            "error",
            "-y",
            "-f",
            "lavfi",
            "-i",
            f"color=blue:s=64x48:r=8:d={duration_s}",
            "-f",
            "lavfi",
            "-i",
            f"sine=frequency=660:duration={duration_s}",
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


def test_batch_e_ten_minute_long_form_31_segments_multichapter_and_tail_qa(
    tmp_path, monkeypatch, clips
):
    assert CHAPTER_SEGMENT_SIZE == 6

    async def run():
        db_dir = _make_dir(tmp_path, "long620")
        rt, pl = await setup(
            db_dir,
            monkeypatch,
            profile_extra={
                **clips.profile,
                "media_full_review_enabled": True,
                "max_http_attempts": 500,
            },
        )
        scope = rt.release_profile.owned_scope
        try:
            clip_bytes = _make_620s_fast_mkv(clips.profile["ffmpeg_path"], db_dir)
            ev = _seed_evidence(rt, evidence_id="ev-e-620s", scope=scope, text="10分钟20秒长片")
            rev = rt.media_reviews.submit_review(
                scope=scope,
                account_id="official/app-123",
                source_evidence_id=ev["id"],
                media_platform="bilibili",
                media_key="BV1LONG620SE#cid:77",
                request_text="看完整条10分钟视频并定位片尾事件",
                duration_ms=620_000,
                window_ms=20_000,
            )
            assert rev["total_segments"] == 31

            replies = []
            for idx in range(31):
                if idx == 0:
                    replies.extend(
                        [
                            assistant("开头第0段：主角开启计时器"),
                            assistant("台词：倒计时十分钟开始"),
                            assistant("声音：清脆铃声"),
                        ]
                    )
                elif idx == 15:
                    replies.extend(
                        [
                            assistant("中段第15段：经过分岔口选择左路"),
                            assistant("台词：这条岔路通往地下室"),
                            assistant("声音：低频空调声"),
                        ]
                    )
                elif idx == 30:
                    replies.extend(
                        [
                            assistant("片尾第30段：发现最终信封标注暗号 STARLIGHT"),
                            assistant("台词：任务十点二十分准时收尾"),
                            assistant("声音：钟声连响两下"),
                        ]
                    )
                else:
                    replies.extend(
                        [
                            assistant(f"第{idx}段推进"),
                            assistant(f"第{idx}段无核心对白"),
                            assistant(f"第{idx}段环境白噪"),
                        ]
                    )

            # 31 segments -> ceil(31 / 6) = 6 chapters + 1 overall synthesis = 7 synth calls
            for c_idx in range(6):
                replies.append(
                    assistant(
                        json.dumps(
                            {
                                "title": f"第{c_idx + 1}章",
                                "summary": (
                                    "结尾出现STARLIGHT信封"
                                    if c_idx == 5
                                    else f"第{c_idx + 1}章推进过程"
                                ),
                                "causal_links": [],
                                "uncertainties": [],
                            },
                            ensure_ascii=False,
                        )
                    )
                )
            replies.append(
                assistant(
                    json.dumps(
                        {
                            "overall_summary": "从第0段开启十分钟计时，第15段进入左路地下室，至第30段片尾发现STARLIGHT信封收尾。",
                            "events": [
                                {"segment_index": 0, "range_ms": [0, 20_000], "summary": "开启十分钟计时器"},
                                {"segment_index": 15, "range_ms": [300_000, 320_000], "summary": "岔路选左进入地下室"},
                                {"segment_index": 30, "range_ms": [600_000, 620_000], "summary": "片尾发现STARLIGHT信封与两下钟声"},
                            ],
                            "causal_links": ["第0段开启计时 -> 第15段地下室 -> 第30段片尾STARLIGHT收尾"],
                            "ending_twist": "片尾第600-620秒揭示暗号STARLIGHT",
                            "uncertainties": [],
                        },
                        ensure_ascii=False,
                    )
                )
            )
            calls = scripted_http(monkeypatch, replies)

            def resolver(_r, seg):
                idx = int(seg["segment_index"])
                return TemporalInput(
                    position=idx,
                    origin={"kind": "local", "media_type": "video"},
                    original=clip_bytes,
                    id=f"long-{idx}",
                )

            for _ in range(31):
                assert await rt.media_reviews.run_next(segment_source_resolver=resolver) is True
            assert len(calls) == 31 * 3 + 7

            done = rt.media_reviews.get_review(rev["id"], scope=scope)
            assert done["status"] == "complete"
            assert done["observed_segments"] == 31
            assert len(done["synthesis"]["chapters"]) == 6
            cov = done["coverage"]
            assert cov["tracks"]["video"]["covered_ms"] == [[0, 620_000]]
            assert cov["tracks"]["video"]["gaps_ms"] == []
            assert cov["tracks"]["audio"]["covered_ms"] == [[0, 620_000]]
            assert cov["tracks"]["audio"]["gaps_ms"] == []

            tail_qa = await rt.media_reviews.query_review(
                rev["id"],
                scope=scope,
                question="片尾第30段发现的信封暗号是什么？",
            )
            assert any(
                c["segment_index"] == 30 and c["range_ms"] == [600_000, 620_000]
                for c in tail_qa["citations"]
            )
            assert "STARLIGHT" in tail_qa["ending_twist"]
        finally:
            await pl.terminate()

    asyncio.run(run())


def test_batch_e_concurrency_two_groups_same_bv_re_synthesis_and_restart_matrix(
    tmp_path, monkeypatch, clips
):
    async def run():
        db_dir = _make_dir(tmp_path, "matrix_iso")
        rt, pl = await setup(
            db_dir,
            monkeypatch,
            profile_extra={
                **clips.profile,
                "media_full_review_enabled": True,
                "max_http_attempts": 100,
            },
        )
        g1 = rt.release_profile.owned_scope
        g2 = "napcat/bot-2/group/group-456"
        clip_bytes = _make_av_clip(clips.profile["ffmpeg_path"], db_dir / "four.mkv", duration_s=4)

        ev1 = _seed_evidence(rt, evidence_id="ev-e-g1", scope=g1, text="群1同BV视频")
        ev2 = _seed_evidence(rt, evidence_id="ev-e-g2", scope=g2, text="群2同BV视频")

        r1 = rt.media_reviews.submit_review(
            scope=g1,
            account_id="official/app-123",
            source_evidence_id=ev1["id"],
            media_platform="bilibili",
            media_key="BV1SHAREDBV11#cid:100",
            request_text="群1看同BV",
            duration_ms=4_000,
            window_ms=2_000,
            notify_on_complete=True,
        )
        r2 = rt.media_reviews.submit_review(
            scope=g2,
            account_id="napcat/bot-2",
            source_evidence_id=ev2["id"],
            media_platform="bilibili",
            media_key="BV1SHAREDBV11#cid:100",
            request_text="群2看同BV",
            duration_ms=4_000,
            window_ms=2_000,
            notify_on_complete=True,
        )
        assert r1["id"] != r2["id"]

        # Complete g2 cleanly first; cancel g1 midway then tombstone g1 -> g2 unaffected!
        # Meanwhile simulate timeout on g1 seg 1 before cancelling? Let's test g1 timeout -> restart -> complete -> g1 cancel/tombstone leaving g2 intact!
        scripted_http(
            monkeypatch,
            [
                assistant("g1-seg0画面"),
                assistant("g1-seg0台词"),
                assistant("g1-seg0声音"),
                assistant("g2-seg0画面"),
                assistant("g2-seg0台词"),
                assistant("g2-seg0声音"),
            ],
        )

        def resolver_step1(rev, seg):
            idx = int(seg["segment_index"])
            if rev["scope"] == g1 and idx == 1:
                raise TimeoutError("g1 seg 1 timeout")
            return TemporalInput(
                position=idx,
                origin={"kind": "local", "media_type": "video"},
                original=clip_bytes,
                id=f"m-{rev['scope']}-{idx}",
            )

        # g1 seg0, g2 seg0, g1 seg1 (timeout), and pause g2 before completing after restart
        rt.media_reviews.pause_review(r2["id"], scope=g2)
        assert await rt.media_reviews.run_next(segment_source_resolver=resolver_step1) is True  # g1 seg 0
        assert await rt.media_reviews.run_next(segment_source_resolver=resolver_step1) is True  # g1 seg 1 timeout
        rt.media_reviews.resume_review(r2["id"], scope=g2)
        assert await rt.media_reviews.run_next(segment_source_resolver=resolver_step1) is True  # g2 seg 0

        mid_g1 = rt.media_reviews.get_review(r1["id"], scope=g1)
        assert [s["status"] for s in mid_g1["segments"]] == ["observed", "timeout"]
        assert mid_g1["coverage"]["status"] == "partial"

        # Restart runtime and recover only remaining gaps
        await pl.terminate()
        prof_path = db_dir / "profile.json"
        from astrbot_plugin_yingying_core.assembly_plugin import assemble_plugin_mvp0
        from test_lifecycle import plugin_class

        ctx = SimpleNamespace(
            get_platform_inst=lambda name: None,
            send_message=lambda *a: None,
            get_config=lambda: {},
        )
        rt2, binding, deletions, probe = assemble_plugin_mvp0(ctx, prof_path)
        pl2 = plugin_class()(ctx, {"enabled": True})
        pl2.bind_runtime(
            rt2, binding, deletion_manifest=deletions, legacy_writer_probe=probe
        )
        await pl2.initialize()
        rt2.background.cancel()
        await asyncio.gather(rt2.background, return_exceptions=True)
        try:
            rt2.repository.connection.execute(
                "UPDATE yy_media_review_segments SET next_retry_at=0 WHERE review_id=? AND segment_index=1",
                (r1["id"],),
            )
            rt2.repository.connection.execute(
                "UPDATE yy_jobs SET due_at=0 WHERE kind='media_review_step'",
            )
            rt2.repository.connection.commit()

            seen_on_restart = []

            def resolver_restart(rev, seg):
                seen_on_restart.append((rev["scope"], int(seg["segment_index"])))
                return TemporalInput(
                    position=int(seg["segment_index"]),
                    origin={"kind": "local", "media_type": "video"},
                    original=clip_bytes,
                    id=f"re-{rev['scope']}-{seg['segment_index']}",
                )

            scripted_http(
                monkeypatch,
                [
                    assistant("g1-seg1补齐画面"),
                    assistant("g1-seg1补齐台词"),
                    assistant("g1-seg1补齐声音"),
                    assistant(
                        json.dumps(
                            {
                                "overall_summary": "g1 补齐后全片完成",
                                "events": [
                                    {"segment_index": 0, "range_ms": [0, 2000], "summary": "g1-0"},
                                    {"segment_index": 1, "range_ms": [2000, 4000], "summary": "g1-1"},
                                ],
                                "causal_links": [],
                                "ending_twist": "",
                                "uncertainties": [],
                            },
                            ensure_ascii=False,
                        )
                    ),
                    assistant("g2-seg1画面"),
                    assistant("g2-seg1台词"),
                    assistant("g2-seg1声音"),
                    assistant(
                        json.dumps(
                            {
                                "overall_summary": "g2 全片完成",
                                "events": [
                                    {"segment_index": 0, "range_ms": [0, 2000], "summary": "g2-0"},
                                    {"segment_index": 1, "range_ms": [2000, 4000], "summary": "g2-1"},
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
            assert await rt2.media_reviews.run_next(segment_source_resolver=resolver_restart) is True
            assert await rt2.media_reviews.run_next(segment_source_resolver=resolver_restart) is True
            assert set(seen_on_restart) == {(g1, 1), (g2, 1)}

            g1_done = rt2.media_reviews.get_review(r1["id"], scope=g1)
            g2_done = rt2.media_reviews.get_review(r2["id"], scope=g2)
            assert g1_done["status"] == "complete" and g1_done["notified_speech_id"] is not None
            assert g2_done["status"] == "complete" and g2_done["notified_speech_id"] is not None

            # Tombstone g1 source ONLY -> g1 invalidated & g1 speech stale; g2 stays completely intact!
            await rt2.evidence.tombstone(
                command_id="tomb-e-g1",
                evidence_id=ev1["id"],
                scope=g1,
                expected_revision=1,
            )
            assert rt2.media_reviews.get_review(r1["id"], scope=g1)["status"] == "source_invalidated"
            assert rt2.media_reviews.get_review(r2["id"], scope=g2)["status"] == "complete"
            db2 = rt2.repository.connection
            assert (
                db2.execute(
                    "SELECT state FROM yy_speeches WHERE id=?", (g1_done["notified_speech_id"],)
                ).fetchone()[0]
                == "stale"
            )
            assert (
                db2.execute(
                    "SELECT state FROM yy_speeches WHERE id=?", (g2_done["notified_speech_id"],)
                ).fetchone()[0]
                == "queued"
            )
        finally:
            await pl2.terminate()

    asyncio.run(run())


def _make_concatted_fast_mkv(ffmpeg_path: str, workdir: Path, *, repeat_count: int) -> bytes:
    """Create a multi-minute/50-minute real MKV via single 20s encode + stream copy concat."""
    unit = workdir / f"unit20_{repeat_count}.mkv"
    subprocess.run(
        [
            ffmpeg_path,
            "-v",
            "error",
            "-y",
            "-f",
            "lavfi",
            "-i",
            "color=green:s=16x16:r=1:d=20",
            "-f",
            "lavfi",
            "-i",
            "sine=frequency=440:duration=20:sample_rate=8000",
            "-c:v",
            "mpeg4",
            "-c:a",
            "pcm_s16le",
            str(unit),
        ],
        capture_output=True,
        check=True,
    )
    concat_list = workdir / f"list_{repeat_count}.txt"
    concat_list.write_text(
        "\n".join(f"file '{unit.as_posix()}'" for _ in range(repeat_count)) + "\n",
        encoding="utf-8",
    )
    out = workdir / f"long_{repeat_count * 20}.mkv"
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
            str(concat_list),
            "-c",
            "copy",
            str(out),
        ],
        capture_output=True,
        check=True,
    )
    return out.read_bytes()


def test_batch_e_bilibili_share_multipart_p2_reads_p2_and_queues_p2_cid(
    tmp_path, monkeypatch, clips
):
    assert (
        normalize_share_url(
            "https://www.bilibili.com/video/BV1MULTIP002/?p=2&spm_id_from=333.788"
        )
        == "https://www.bilibili.com/video/BV1MULTIP002?p=2"
    )
    assert (
        normalize_share_url(
            "https://www.bilibili.com/video/BV1MULTIP002?p=1&vd_source=abc#reply"
        )
        == "https://www.bilibili.com/video/BV1MULTIP002"
    )

    class MultiPartBilibili:
        uid = "3690998980937921"

        def __init__(self):
            self.calls = []

        async def verify(self):
            return None

        async def resolve_bvid(self, url):
            return "BV1MULTIP002" if "BV1MULTIP002" in url else None

        async def resolve_target(self, url):
            from astrbot_plugin_yingying_core.adapters.bilibili_video import (
                parse_bilibili_page_param,
            )

            bvid = await self.resolve_bvid(url)
            return bvid, parse_bilibili_page_param(url)

        async def read_page(self, bvid, *, page: int = 1, cid: int | None = None):
            self.calls.append((bvid, page, cid))
            if page == 2 or cid == 2002:
                return VideoPage(
                    bvid=bvid,
                    aid=9001,
                    cid=2002,
                    title="多P合集测试视频",
                    description="第二P讲解内容",
                    author_uid=3,
                    author_name="测试UP",
                    published_at=4,
                    part_title="P2 下集拆解",
                    duration=320.0,
                    page=2,
                )
            return VideoPage(
                bvid=bvid,
                aid=9001,
                cid=1001,
                title="多P合集测试视频",
                description="第一P导言",
                author_uid=3,
                author_name="测试UP",
                published_at=4,
                part_title="P1 上集总览",
                duration=180.0,
                page=1,
            )

        async def read_transcript(self, bvid, cid):
            return {
                "status": "observed",
                "language": "ai-zh",
                "cues": 2,
                "covers_seconds": [0.0, 300.0],
                "text": f"CID={cid} 的第2P正文台词。",
                "truncated": False,
            }

        async def read_media(self, page, *, options, decoder):
            return None

    async def run():
        rt, pl = await setup(
            _make_dir(tmp_path, "multipart_share"),
            monkeypatch,
            profile_extra={
                **clips.profile,
                "media_full_review_enabled": True,
                "media_full_review_on_share": True,
            },
        )
        try:
            fake = MultiPartBilibili()
            rt.share_visits = MessageShareQueue(rt, fake)
            _stub_media_observation(rt)
            qq_scope = "napcat/bot-2/group/group-456"
            At = type("At", (), {"qq": "bot-2"})

            def choose(external_id):
                message = rt.repository.connection.execute(
                    "SELECT * FROM yy_evidence WHERE scope=? AND external_id=?",
                    (qq_scope, external_id),
                ).fetchone()
                return rt.share_visits.request_observation(message, "")[0]

            def _share_event(msg_id: str, url: str, title: str):
                card = {
                    "app": "com.tencent.miniapp_01",
                    "prompt": f"[QQ小程序]{title}",
                    "meta": {"detail_1": {"title": "哔哩哔哩", "desc": title, "qqdocurl": url}},
                }
                ev = onebot(msg_id, [], text="", directed=True)
                ev.get_messages = lambda c=card: [_card_part(c, as_dict=True), At()]
                return ev

            scripted_http(
                monkeypatch,
                [
                    assistant(
                        json.dumps(
                            {"speak": True, "text": "已经打开第二P看开头和字幕了。"},
                            ensure_ascii=False,
                        )
                    )
                ],
            )
            await pl.ingress_event(
                _share_event(
                    "sh-p2-1",
                    "https://www.bilibili.com/video/BV1MULTIP002?p=2&spm_id_from=333.788",
                    "多P合集测试视频 P2",
                )
            )
            assert not await rt.share_visits.run_next()
            assert choose("sh-p2-1")["status"] == "pending"
            assert await rt.share_visits.run_next() is True
            assert fake.calls == [("BV1MULTIP002", 2, None)]

            obs_rows = rt.repository.connection.execute(
                "SELECT media_platform,media_key,duration_ms,request_text,notify_on_complete FROM yy_media_review_jobs"
            ).fetchall()
            assert len(obs_rows) == 1
            assert tuple(obs_rows[0])[:3] == ("bilibili", "BV1MULTIP002#cid:2002", 320_000)
            assert obs_rows[0]["notify_on_complete"] == 0

            task_row = rt.repository.connection.execute(
                "SELECT e.payload_ref, e.scope FROM yy_task_steps s "
                "JOIN yy_evidence e ON e.id=s.result_ref "
                "WHERE s.result_ref IS NOT NULL ORDER BY e.ingest_seq DESC LIMIT 1"
            ).fetchone()
            assert task_row is not None
            archived = json.loads(
                rt.payloads.read(
                    task_row["payload_ref"],
                    scope=task_row["scope"],
                )
            )
            assert archived["source"]["cid"] == 2002
            assert archived["source"]["page"] == 2
            assert archived["source"]["part_title"] == "P2 下集拆解"

            # Older jobs could retain the message as their source. Its linked preview still identifies P2.
            p2_message = rt.repository.connection.execute(
                "SELECT id,revision FROM yy_evidence WHERE scope=? AND external_id='sh-p2-1'",
                (qq_scope,),
            ).fetchone()

            async def archived_fetch(page, *, options, decoder):
                assert (page.bvid, page.page, page.cid) == ("BV1MULTIP002", 2, 2002)
                return MediaWindow(duration=320, end=options["end"], original=None, tracks={})

            with monkeypatch.context() as patch:
                patch.setattr(fake, "read_media", archived_fetch)
                item = await rt.resolve_bilibili_review_segment(
                    {
                        "scope": qq_scope,
                        "source_evidence_id": p2_message["id"],
                        "source_evidence_revision": p2_message["revision"],
                        "media_key": "BV1MULTIP002#cid:2002",
                    },
                    {"segment_index": 1, "fetch_start_ms": 20_000, "fetch_end_ms": 40_000, "frame_count": 4},
                    admission_check=None,
                )
            assert item.window.end == 40 and fake.calls == [("BV1MULTIP002", 2, None)]

            # Sharing P1 later on the same BVID creates a second distinct task & enqueues CID 1001,
            # while conversation_observations returns both P2 and P1 without P1 shadowing P2.
            scripted_http(
                monkeypatch,
                [
                    assistant(
                        json.dumps(
                            {"speak": True, "text": "P1 导言也看完了。"},
                            ensure_ascii=False,
                        )
                    )
                ],
            )
            await pl.ingress_event(
                _share_event(
                    "sh-p1-2",
                    "https://www.bilibili.com/video/BV1MULTIP002?p=1",
                    "多P合集测试视频 P1",
                )
            )
            assert choose("sh-p1-2")["status"] == "pending"
            assert await rt.share_visits.run_next() is True
            assert ("BV1MULTIP002", 1, None) in fake.calls
            keys = sorted(
                r[0]
                for r in rt.repository.connection.execute(
                    "SELECT media_key FROM yy_media_review_jobs"
                ).fetchall()
            )
            assert keys == ["BV1MULTIP002#cid:1001", "BV1MULTIP002#cid:2002"]
            # Cancel the two initial share cards' pending regular ingress jobs so only follow-ups run.
            rt.repository.connection.execute(
                "UPDATE yy_jobs SET state='cancelled' WHERE kind='ingress' AND state='pending'"
            )
            rt.repository.connection.commit()

            # Follow-up with explicit ?p=2 (with newer P1 already shared) must return ONLY P2!
            q_p2_text = "第二集这一段具体讲了啥 https://www.bilibili.com/video/BV1MULTIP002?p=2"
            def _tool_call_e(call_id: str, name: str, arguments: dict) -> dict:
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

            calls_p2 = scripted_http(
                monkeypatch,
                [
                    _tool_call_e("tc-p2-stat", "manage_media_review", {"action": "status"}),
                    assistant("第二集已经在后台排入深看队列了。"),
                ],
            )
            await pl.ingress_event(onebot("q-p2-only", [], text=q_p2_text, directed=True))
            q_p2_ev = rt.repository.connection.execute(
                "SELECT * FROM yy_evidence WHERE scope=? AND external_id='q-p2-only'",
                (qq_scope,),
            ).fetchone()
            assert q_p2_ev is not None
            obs_p2_only, _ = rt.share_visits.conversation_observations(
                q_p2_ev, q_p2_text
            )
            assert [e["source"]["cid"] for e in obs_p2_only] == [2002]

            # Explicit P1 URL returns ONLY P1 (cid 1001)
            p1_selected = choose("sh-p1-2")
            assert p1_selected["status"] == "observed"
            assert p1_selected["source"]["cid"] == 1001

            # Full outgoing model request for ?p=2 MUST only include CID 2002 (NOT CID 1001)
            # in BOTH preview share_entries AND deep-review summary list / tool lookup.
            while rt.repository.connection.execute(
                "SELECT 1 FROM yy_jobs WHERE kind='ingress' AND state='pending'"
            ).fetchone():
                assert await rt.run_next() is True
            assert len(calls_p2) == 2
            req_p2_json = json.dumps(calls_p2[0], ensure_ascii=False)
            assert "BV1MULTIP002#cid:2002" in req_p2_json
            assert "P2 下集拆解" in req_p2_json
            assert "BV1MULTIP002#cid:1001" not in req_p2_json
            assert "P1 上集总览" not in req_p2_json
            req_p2_tool_json = json.dumps(calls_p2[1], ensure_ascii=False)
            assert "ambiguous_target" not in req_p2_tool_json
            assert "BV1MULTIP002#cid:1001" not in req_p2_tool_json

            # Bare-BV follow-up (no explicit ?p=N URL) keeps both CID 1001 and CID 2002 available.
            calls_bare = scripted_http(
                monkeypatch,
                [assistant("两集的进度都在。")],
            )
            await pl.ingress_event(
                onebot("q-bare-bv", [], text="聊聊 BV1MULTIP002 两P内容", directed=True)
            )
            while rt.repository.connection.execute(
                "SELECT 1 FROM yy_jobs WHERE kind='ingress' AND state='pending'"
            ).fetchone():
                assert await rt.run_next() is True
            assert len(calls_bare) == 1
            req_bare_json = json.dumps(calls_bare[0], ensure_ascii=False)
            assert "BV1MULTIP002#cid:2002" in req_bare_json
            assert "BV1MULTIP002#cid:1001" in req_bare_json

            p1_review = next(
                r for r in rt.media_reviews.list_reviews(qq_scope)
                if r["media_key"].endswith(":1001")
            )
            calls_p3 = scripted_http(monkeypatch, [assistant("暂时没有第三集的材料。")])
            q_p3_text = "看看 BV1MULTIP002 的第三集 https://www.bilibili.com/video/BV1MULTIP002?p=3"
            await pl.ingress_event(onebot("q-p3-missing", [], text=q_p3_text, directed=True))
            q_p3_ev = rt.repository.connection.execute(
                "SELECT * FROM yy_evidence WHERE scope=? AND external_id='q-p3-missing'", (qq_scope,)
            ).fetchone()
            obs_p3, _ = rt.share_visits.conversation_observations(q_p3_ev, q_p3_text)
            assert all("source" not in entry for entry in obs_p3)
            while rt.repository.connection.execute(
                "SELECT 1 FROM yy_jobs WHERE kind='ingress' AND state='pending'"
            ).fetchone():
                assert await rt.run_next() is True
            assert len(calls_p3) == 1
            request = json.dumps(calls_p3[0], ensure_ascii=False)
            assert "manage_media_review" not in request
            assert "#cid:1001" not in request and "#cid:2002" not in request
            assert "P1 上集总览" not in request and "P2 下集拆解" not in request
            payload, progress = await rt._handle_media_review_tool(
                {"action": "status", "review_id": p1_review["id"]},
                job={"scope": qq_scope}, source=q_p3_ev, identity_snapshot=None, media_rows={},
            )
            assert payload == {"status": "review_not_found"} and not progress

            p3_url = "https://www.bilibili.com/video/BV1MULTIP002?p=3"
            await pl.ingress_event(_share_event("sh-p3-unavailable", p3_url, "多P合集测试视频 P3"))
            assert choose("sh-p3-unavailable")["status"] == "pending"
            assert await rt.share_visits.run_next()
            assert fake.calls[-1] == ("BV1MULTIP002", 3, None)
            assert len(calls_p3) == 1
            assert {r["media_key"] for r in rt.media_reviews.list_reviews(qq_scope)} == set(keys)
        finally:
            await pl.terminate()

    asyncio.run(run())


def test_batch_e_fifty_minute_long_form_150_segments_25_chapters(
    tmp_path, monkeypatch, clips
):
    async def run():
        db_dir = _make_dir(tmp_path, "long3000")
        rt, pl = await setup(
            db_dir,
            monkeypatch,
            profile_extra={
                **clips.profile,
                "media_full_review_enabled": True,
                "max_http_attempts": 500,
            },
        )
        scope = rt.release_profile.owned_scope
        try:
            clip_bytes = _make_concatted_fast_mkv(
                clips.profile["ffmpeg_path"], db_dir, repeat_count=150
            )
            ev = _seed_evidence(
                rt, evidence_id="ev-e-3000s", scope=scope, text="50分钟长片测试"
            )
            rev = rt.media_reviews.submit_review(
                scope=scope,
                account_id="official/app-123",
                source_evidence_id=ev["id"],
                media_platform="bilibili",
                media_key="BV1LONG3000S#cid:50",
                request_text="看完整条50分钟长片并定位结尾暗号",
                duration_ms=3_000_000,
                window_ms=20_000,
            )
            assert rev["total_segments"] == 150

            import astrbot_plugin_yingying_core.media_review_jobs as mrj

            real_observe = mrj.observe_media_segment

            async def boundary_or_fast_observe(
                runtime, request, *, item, window_plan, admission_check, **kwargs
            ):
                idx = int(window_plan["index"])
                if idx in (0, 75, 149):
                    return await real_observe(
                        runtime,
                        request,
                        item=item,
                        window_plan=window_plan,
                        admission_check=admission_check,
                        **kwargs,
                    )
                s_ms = int(window_plan["fetch_start_ms"])
                e_ms = int(window_plan["fetch_end_ms"])
                return {
                    "index": idx,
                    "planned_range_ms": [s_ms, e_ms],
                    "decoded_range_ms": [s_ms, e_ms],
                    "duration_ms": 3_000_000,
                    "status": "observed",
                    "tracks": {
                        "video": "applicable",
                        "audio": "applicable",
                        "subtitle": "not_applicable",
                    },
                    "visual": {
                        "status": "observed",
                        "observation": f"第{idx}段画面",
                        "frame_times_ms": [s_ms, s_ms + 2000],
                    },
                    "dialogue": {
                        "source": "asr",
                        "status": "observed",
                        "cues": [],
                        "text": f"第{idx}段无核心台词",
                        "clip_range_ms": [s_ms, e_ms],
                    },
                    "sound": {
                        "status": "observed",
                        "observation": f"第{idx}段声响",
                        "clip_range_ms": [s_ms, e_ms],
                    },
                    "hard_subtitles": None,
                    "facts": [],
                }

            monkeypatch.setattr(mrj, "observe_media_segment", boundary_or_fast_observe)

            replies = []
            # Only boundary segments (0, 75, 149) hit HTTP (3 modal calls each = 9)
            for label in (
                ("第0段开头：绿背景定场", "开头台词", "开头纯音"),
                ("第75段中场：25分钟节点", "中段台词", "中段纯音"),
                ("第149段片尾：出现加密词 AURORA-50", "结尾台词", "片尾收束音"),
            ):
                replies.extend(assistant(t) for t in label)
            # 150 segments -> 25 chapters + 1 overall synthesis = 26 calls
            for c_idx in range(25):
                replies.append(
                    assistant(
                        json.dumps(
                            {
                                "title": f"第{c_idx + 1}章",
                                "summary": (
                                    "结尾第149段揭示加密词 AURORA-50"
                                    if c_idx == 24
                                    else f"第{c_idx + 1}章常规推进"
                                ),
                                "causal_links": [],
                                "uncertainties": [],
                            },
                            ensure_ascii=False,
                        )
                    )
                )
            replies.append(
                assistant(
                    json.dumps(
                        {
                            "overall_summary": "50分钟长片全程覆盖，片尾第149段揭示 AURORA-50。",
                            "events": [
                                {"segment_index": 0, "range_ms": [0, 20_000], "summary": "第0段定场"},
                                {"segment_index": 75, "range_ms": [1_500_000, 1_520_000], "summary": "第75段中场"},
                                {"segment_index": 149, "range_ms": [2_980_000, 3_000_000], "summary": "片尾加密词 AURORA-50"},
                            ],
                            "causal_links": ["第0段 -> 第75段 -> 第149段"],
                            "ending_twist": "片尾第2980-3000秒揭示 AURORA-50",
                            "uncertainties": [],
                        },
                        ensure_ascii=False,
                    )
                )
            )
            calls = scripted_http(monkeypatch, replies)

            def resolver(_r, seg):
                idx = int(seg["segment_index"])
                return TemporalInput(
                    position=idx,
                    origin={"kind": "local", "media_type": "video"},
                    original=clip_bytes,
                    id=f"long50-{idx}",
                )

            for _ in range(150):
                assert await rt.media_reviews.run_next(segment_source_resolver=resolver) is True
            assert len(calls) == 9 + 26

            done = rt.media_reviews.get_review(rev["id"], scope=scope)
            assert done["status"] == "complete"
            assert done["observed_segments"] == 150
            assert len(done["synthesis"]["chapters"]) == 25
            assert done["coverage"]["tracks"]["video"]["covered_ms"] == [[0, 3_000_000]]
            assert done["coverage"]["tracks"]["video"]["gaps_ms"] == []
            assert done["coverage"]["tracks"]["audio"]["gaps_ms"] == []

            tail_qa = await rt.media_reviews.query_review(
                rev["id"], scope=scope, question="第50分钟结尾出现了什么加密词？"
            )
            assert any(
                c["segment_index"] == 149 and c["range_ms"] == [2_980_000, 3_000_000]
                for c in tail_qa["citations"]
            )
            assert "AURORA-50" in tail_qa["ending_twist"]
        finally:
            await pl.terminate()

    asyncio.run(run())


def test_batch_e_model_failed_retry_and_unknown_track_gap_accounting(
    tmp_path, monkeypatch, clips
):
    unknown_cov = evaluate_coverage(
        duration_ms=40_000,
        target_range_ms=TimeRangeMs(0, 40_000),
        tracks={
            "video": {
                "status": "unknown",
                "covered_ms": [[0, 20_000]],
                "valid_observations": 1,
                "failed": True,
            },
            "audio": {
                "status": "unknown",
                "covered_ms": [[0, 20_000]],
                "valid_observations": 1,
                "failed": True,
            },
        },
        mode="full",
        synthesis_done=False,
    )
    assert unknown_cov["status"] == "partial"
    assert unknown_cov["tracks"]["video"]["gaps_ms"] == [[20_000, 40_000]]
    assert unknown_cov["tracks"]["audio"]["gaps_ms"] == [[20_000, 40_000]]

    async def run():
        db_dir = _make_dir(tmp_path, "model_failed_retry")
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
                clips.profile["ffmpeg_path"], db_dir / "two.mkv", duration_s=4
            )
            ev = _seed_evidence(
                rt, evidence_id="ev-e-mf", scope=scope, text="单轨模型失败自动重试测试"
            )
            rev = rt.media_reviews.submit_review(
                scope=scope,
                account_id="official/app-123",
                source_evidence_id=ev["id"],
                media_platform="qq",
                media_key="mf_retry.mkv",
                request_text="核验单轨失败可重试补看",
                duration_ms=4_000,
                window_ms=4_000,
            )

            import astrbot_plugin_yingying_core.media_review_jobs as mrj

            attempt_counter = {"n": 0}

            async def stub_observe(
                runtime, request, *, item, window_plan, admission_check, **kwargs
            ):
                attempt_counter["n"] += 1
                is_first = attempt_counter["n"] == 1
                return {
                    "index": 0,
                    "pending_modalities": ["frames"] if is_first else [],
                    "planned_range_ms": [0, 4_000],
                    "decoded_range_ms": [0, 4_000],
                    "duration_ms": 4_000,
                    "status": "observed",
                    "tracks": {
                        "video": "applicable",
                        "audio": "applicable",
                        "subtitle": "not_applicable",
                    },
                    "visual": (
                        {"status": "model_failed", "observation": "", "frame_times_ms": [0, 2000]}
                        if is_first
                        else {"status": "observed", "observation": "重试成功看到蓝卡", "frame_times_ms": [0, 2000]}
                    ),
                    "dialogue": {
                        "source": "asr",
                        "status": "observed",
                        "cues": [],
                        "text": "[静音]",
                        "clip_range_ms": [0, 4_000],
                    },
                    "sound": {
                        "status": "observed",
                        "observation": "纯音",
                        "clip_range_ms": [0, 4_000],
                    },
                    "hard_subtitles": None,
                    "facts": [],
                }

            monkeypatch.setattr(mrj, "observe_media_segment", stub_observe)
            scripted_http(
                monkeypatch,
                [
                    assistant(
                        json.dumps(
                            {
                                "overall_summary": "重试后视觉与音频完整覆盖。",
                                "events": [
                                    {"segment_index": 0, "range_ms": [0, 4_000], "summary": "重试成功"}
                                ],
                                "causal_links": [],
                                "ending_twist": "",
                                "uncertainties": [],
                            },
                            ensure_ascii=False,
                        )
                    )
                ],
            )

            def resolver(_r, seg):
                return TemporalInput(
                    position=0,
                    origin={"kind": "local", "media_type": "video"},
                    original=clip_bytes,
                    id="mf-0",
                )

            # First run sees visual=model_failed -> marks timeout with MODEL_CALL_FAILED for retry
            assert await rt.media_reviews.run_next(segment_source_resolver=resolver) is True
            mid = rt.media_reviews.get_review(rev["id"], scope=scope)
            assert mid["segments"][0]["status"] == "timeout"
            assert mid["segments"][0]["error_code"] == "MODEL_CALL_FAILED"
            assert mid["coverage"]["tracks"]["video"]["gaps_ms"] == [[0, 4_000]]

            # Advance retry due_at and complete on attempt 2
            rt.repository.connection.execute(
                "UPDATE yy_media_review_segments SET next_retry_at=0 WHERE review_id=?",
                (rev["id"],),
            )
            rt.repository.connection.execute(
                "UPDATE yy_jobs SET due_at=0 WHERE kind='media_review_step' AND payload_ref=?",
                (rev["id"],),
            )
            rt.repository.connection.commit()
            assert await rt.media_reviews.run_next(segment_source_resolver=resolver) is True
            done = rt.media_reviews.get_review(rev["id"], scope=scope)
            assert done["status"] == "complete"
            assert done["coverage"]["tracks"]["video"]["gaps_ms"] == []
        finally:
            await pl.terminate()

    asyncio.run(run())
