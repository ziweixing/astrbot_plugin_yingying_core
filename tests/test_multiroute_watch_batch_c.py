"""Offline & real-FFmpeg regression tests for Multi-Route Watch Batch C."""

from __future__ import annotations

import asyncio
import json
import shutil
import subprocess
from pathlib import Path

from astrbot_plugin_yingying_core.activity_view import read_activity
from astrbot_plugin_yingying_core.contracts import EvidenceRef
from astrbot_plugin_yingying_core.memory.links import link_evidence
from astrbot_plugin_yingying_core.memory_reset import reset as memory_reset
from astrbot_plugin_yingying_core.mind import DesireProposal, MindSignal
from astrbot_plugin_yingying_core.store import Repository, StoreError
from astrbot_plugin_yingying_core.temporal_media import TemporalInput, store_media
from test_autonomous_interest_stage_a import _seed_evidence
from test_f1_accounts import onebot
from test_f2_memory_tool import scripted_http
from test_images_m1 import assistant, setup
from test_temporal_media_m2 import clips as m2_clips, component

clips = m2_clips


def _make_dir(base: Path, name: str) -> Path:
    d = base / name
    d.mkdir(parents=True, exist_ok=True)
    return d


def _make_av_clip(ffmpeg_path: str, out_path: Path, *, duration_s: int = 6, fps: int = 4) -> bytes:
    subprocess.run(
        [
            ffmpeg_path,
            "-v",
            "error",
            "-y",
            "-f",
            "lavfi",
            "-i",
            f"color=red:s=64x48:r={fps}:d={duration_s}",
            "-f",
            "lavfi",
            "-i",
            f"sine=frequency=440:sample_rate=16000:duration={duration_s}",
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


def test_batch_c_migration_052_supplemental_persistence_reuse_baseline_isolation_and_invalidation(
    tmp_path, monkeypatch, clips
):
    # 1. Migration 051 -> 052 upgrade + FK/integrity checks
    migrations_dir = Path(__file__).resolve().parent.parent / "migrations"
    all_sql = sorted(migrations_dir.glob("*.sql"))
    assert len(all_sql) == 70
    pre_052 = tmp_path / "pre_052"
    pre_052.mkdir()
    for sql_file in all_sql[:51]:
        (pre_052 / sql_file.name).write_text(
            sql_file.read_text(encoding="utf-8"), encoding="utf-8"
        )

    repo = Repository(tmp_path / "upgrade52.db")
    try:
        repo.migrate(now_ms=1000, directory=pre_052)
        before_tables = {
            r[0]
            for r in repo.connection.execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
            ).fetchall()
        }
        assert "yy_media_review_observations" not in before_tables
        repo.migrate(now_ms=2000, directory=migrations_dir)
        after_tables = {
            r[0]
            for r in repo.connection.execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
            ).fetchall()
        }
        assert "yy_media_review_observations" in after_tables
        job_cols = {
            col[1]
            for col in repo.connection.execute("PRAGMA table_info(yy_media_review_jobs)").fetchall()
        }
        assert {"desire_id", "interest_task_id"}.issubset(job_cols)
        assert repo.connection.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
        assert repo.connection.execute("PRAGMA foreign_key_check").fetchall() == []
    finally:
        repo.close()

    # 2. Supplemental persistence, deduplicated reuse, baseline isolation, and tombstone/reset invalidation
    async def run():
        db_dir = _make_dir(tmp_path, "supp_persist")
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
                clips.profile["ffmpeg_path"], db_dir / "six_s.mkv", duration_s=6
            )
            ev1 = _seed_evidence(rt, evidence_id="ev-c-supp-1", scope=scope, text="6秒长视频")
            rev = rt.media_reviews.submit_review(
                scope=scope,
                account_id="official/app-123",
                source_evidence_id=ev1["id"],
                media_platform="bilibili",
                media_key="BV1C52PERSIST#cid:1",
                request_text="先看完整条视频",
                duration_ms=6_000,
                window_ms=2_000,
            )
            assert rev["total_segments"] == 3

            def resolver(_rev, seg):
                idx = int(seg["segment_index"])
                return TemporalInput(
                    position=idx,
                    origin={"kind": "local", "media_type": "video"},
                    original=clip_bytes,
                    id=f"c-supp-{idx}",
                )

            def handler(payload):
                model = payload["model"]
                sys_msg = payload["messages"][0]["content"]
                usr = payload["messages"][-1]["content"]
                if "媒体内容综合助手" in sys_msg:
                    return assistant(
                        json.dumps(
                            {
                                "overall_summary": "全片红底场景伴随稳定提示音并包含局部硬字幕。",
                                "characters": [{"name": "屏幕文字", "arc": "首段提示字幕"}],
                                "audio_visual_links": ["红底画面与440Hz音调持续同步"],
                                "events": [
                                    {
                                        "segment_index": 0,
                                        "range_ms": [0, 2000],
                                        "modalities": ["visual", "dialogue", "sound"],
                                        "summary": "开头出现底部提示",
                                    }
                                ],
                                "causal_links": ["第0段提示引出后续两段画面"],
                                "ending_twist": "",
                                "uncertainties": [],
                            },
                            ensure_ascii=False,
                        )
                    )
                if isinstance(usr, list):
                    prompt_txt = usr[0].get("text", "")
                    if "只提取裁剪区域内" in prompt_txt:
                        return assistant("硬字幕：2026批次测试编号")
                if model == "asr-fixture":
                    return assistant("台词：无额外对白")
                if model == "audio-fixture":
                    return assistant("声音：平稳440Hz音")
                return assistant("视觉：红底居中区域")

            calls = scripted_http(monkeypatch, handler)
            # Run ONLY segment 0; seg 1 & seg 2 stay pending
            assert await rt.media_reviews.run_next(segment_source_resolver=resolver) is True
            mid = rt.media_reviews.get_review(rev["id"], scope=scope)
            assert mid["status"] == "running"
            assert [s["status"] for s in mid["segments"]] == ["observed", "pending", "pending"]
            seg0_snapshot = dict(mid["segments"][0])

            # Targeted crop reinspection while baseline is still running
            re1 = await rt.media_reviews.query_review(
                rev["id"],
                scope=scope,
                question="放大看看第0秒到第2秒底部文字",
                range_ms=(0, 2000),
                reinspect=True,
                frame_count=4,
                crop=(100, 750, 900, 980),
                focus="visual_detail",
                segment_source_resolver=resolver,
            )
            obs_id = re1["reinspection"]["observation_id"]
            assert obs_id
            assert re1["reinspection"]["reused"] is False
            assert re1["reinspection"]["hard_subtitles"]["text"] == "硬字幕：2026批次测试编号"

            # Verify DB persistence WITHOUT raw bytes/base64 and WITHOUT touching baseline segments
            db = rt.repository.connection
            obs_rows = db.execute(
                "SELECT * FROM yy_media_review_observations WHERE review_id=?", (rev["id"],)
            ).fetchall()
            assert len(obs_rows) == 1
            raw_json = obs_rows[0]["result_json"]
            for forbidden in ("data:image/", "data:video/", "raw_observation", "image_url", "video_url"):
                assert forbidden not in raw_json

            after_re = rt.media_reviews.get_review(rev["id"], scope=scope)
            assert after_re["segments"][0] == seg0_snapshot
            assert [s["status"] for s in after_re["segments"]] == ["observed", "pending", "pending"]
            assert len(after_re["supplemental_observations"]) == 1

            # Identical reinspect query reuses persisted supplemental observation with ZERO model calls
            count_before_reuse = len(calls)
            re2 = await rt.media_reviews.query_review(
                rev["id"],
                scope=scope,
                question="放大看看第0秒到第2秒底部文字",
                range_ms=(0, 2000),
                reinspect=True,
                frame_count=4,
                crop=(100, 750, 900, 980),
                focus="visual_detail",
                segment_source_resolver=resolver,
            )
            assert len(calls) == count_before_reuse
            assert re2["reinspection"]["reused"] is True
            assert re2["reinspection"]["observation_id"] == obs_id

            # Plain timeline search surfaces supplemental observations in matched_observations & citations
            qa = await rt.media_reviews.query_review(
                rev["id"],
                scope=scope,
                question="2026批次测试编号 底部文字",
            )
            assert qa["match_status"] == "matched"
            assert len(qa["matched_observations"]) == 1
            assert any(c.get("origin") == "supplemental" and c.get("observation_id") == obs_id for c in qa["citations"])

            # Finish the remaining windows and the two synthesis steps.
            for _ in range(4):
                assert await rt.media_reviews.run_next(segment_source_resolver=resolver) is True
            done = rt.media_reviews.get_review(rev["id"], scope=scope)
            assert done["status"] == "complete"
            assert done["observed_segments"] == 3
            assert len(done["supplemental_observations"]) == 1
            assert done["synthesis"]["characters"][0]["name"] == "屏幕文字"
            assert "440Hz" in done["synthesis"]["audio_visual_links"][0]

            # Tombstone invalidates yy_media_review_observations
            await rt.evidence.tombstone(
                command_id="tomb-c-supp-1",
                evidence_id=ev1["id"],
                scope=scope,
                expected_revision=1,
            )
            obs_after_tomb = db.execute(
                "SELECT status,result_json,question FROM yy_media_review_observations WHERE review_id=?",
                (rev["id"],),
            ).fetchall()
            assert [tuple(r) for r in obs_after_tomb] == [("source_invalidated", "", "")]

            # Seed second review + supplemental observation and verify memory_reset cleanup
            ev2 = _seed_evidence(rt, evidence_id="ev-c-supp-2", scope=scope, text="重置验证视频")
            rev2 = rt.media_reviews.submit_review(
                scope=scope,
                account_id="official/app-123",
                source_evidence_id=ev2["id"],
                media_platform="bilibili",
                media_key="BV1C52RESET#cid:2",
                duration_ms=4_000,
                window_ms=2_000,
            )
            await rt.media_reviews.run_next(segment_source_resolver=resolver)
            await rt.media_reviews.query_review(
                rev2["id"],
                scope=scope,
                question="片头细节",
                reinspect=True,
                segment_source_resolver=resolver,
            )
            assert (
                db.execute(
                    "SELECT COUNT(*) FROM yy_media_review_observations WHERE review_id=? AND status='observed'",
                    (rev2["id"],),
                ).fetchone()[0]
                == 1
            )
            cutoff_max = db.execute(
                "SELECT COALESCE(max(ingest_seq),0) FROM yy_evidence"
            ).fetchone()[0]
            memory_reset(
                rt.repository,
                command_id="reset-c-supp",
                cutoff_seq=cutoff_max,
                now=rt.clock(),
            )
            assert (
                db.execute(
                    "SELECT status,result_json,question FROM yy_media_review_observations WHERE review_id=?",
                    (rev2["id"],),
                ).fetchone()
                is not None
            )
            assert tuple(
                db.execute(
                    "SELECT status,result_json,question FROM yy_media_review_observations WHERE review_id=?",
                    (rev2["id"],),
                ).fetchone()
            ) == ("source_invalidated", "", "")
        finally:
            await pl.terminate()

    asyncio.run(run())


def test_batch_c_cross_segment_synthesis_qq_bidirectional_head_tail_and_isolation(
    tmp_path, monkeypatch, clips
):
    async def run():
        db_dir = _make_dir(tmp_path, "qq_bidir")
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
        qq_scope = "napcat/bot-2/group/group-456"
        try:
            clip_bytes = _make_av_clip(
                clips.profile["ffmpeg_path"], db_dir / "chat_42s.mkv", duration_s=42, fps=2
            )
            clip_file = db_dir / "chat_42s.mkv"
            clip_file.write_bytes(clip_bytes)

            def handler(payload):
                model = payload["model"]
                tools = payload.get("tools") or []
                msgs = payload["messages"]
                if tools:
                    last = msgs[-1]
                    if last.get("role") == "tool":
                        return assistant("我先把开头和片尾两处动作呼应看了一遍，全片还在后台继续看完。")
                    # Inspect chat turn text to dispatch manage_media_review tool call
                    user_txt = json.dumps(msgs, ensure_ascii=False)
                    if "双向回看" in user_txt:
                        rev_row = rt.repository.connection.execute(
                            "SELECT id FROM yy_media_review_jobs WHERE scope=? ORDER BY created_at DESC LIMIT 1",
                            (qq_scope,),
                        ).fetchone()
                        return _tool_call(
                            "tc-bidir",
                            "manage_media_review",
                            {
                                "action": "query",
                                "review_id": rev_row["id"],
                                "question": "开头和片尾的动作怎么前后呼应？",
                                "focus": "action_sequence",
                                "reinspect": True,
                            },
                        )
                    return _tool_call(
                        "tc-start",
                        "manage_media_review",
                        {
                            "action": "start",
                            "question": "完整看完首中尾人物与动作关系",
                            "notify_on_complete": True,
                        },
                    )
                sys_msg = msgs[0]["content"]
                if "媒体内容综合助手" in sys_msg:
                    return assistant(
                        json.dumps(
                            {
                                "overall_summary": "角色A从片头递出信封到片尾拆封呼应，完成首尾闭环。",
                                "characters": [{"name": "角色A", "arc": "片头递信 -> 片尾亲自拆开呼应"}],
                                "audio_visual_links": ["拆信动作与最后清脆提示音同步"],
                                "events": [
                                    {"segment_index": 0, "range_ms": [0, 2000], "modalities": ["visual", "sound"], "summary": "片头角色A递出红信封"},
                                    {"segment_index": 2, "range_ms": [4000, 6000], "modalities": ["visual", "sound"], "summary": "片尾角色A拆封呼应片头"},
                                ],
                                "causal_links": ["片头递信引出片尾亲自拆封"],
                                "ending_twist": "信封竟是角色A早年寄给自己的",
                                "uncertainties": [],
                            },
                            ensure_ascii=False,
                        )
                    )
                if model == "asr-fixture":
                    return assistant("台词：片中无对白")
                if model == "audio-fixture":
                    return assistant("声音：纸张摩擦与提示音")
                return assistant("画面：红衣角色举手动作清晰")

            calls = scripted_http(monkeypatch, handler)

            # 1. User shares 6s video in QQ and asks to watch it completely
            msg1 = onebot("qq-c-1", [], text="帮我把这段视频从头到尾看完，结束后告诉我")
            parts1 = msg1.get_messages()
            msg1.get_messages = lambda: [*parts1, component("Video", clip_file)]
            await pl.ingress_event(msg1)
            while rt.repository.connection.execute(
                "SELECT 1 FROM yy_jobs WHERE kind='ingress' AND state='pending'"
            ).fetchone():
                await rt.run_next()
            assert (await rt.send_next())["state"] == "submitted"

            db = rt.repository.connection
            rev_row = db.execute(
                "SELECT id,status FROM yy_media_review_jobs WHERE scope=? ORDER BY created_at DESC LIMIT 1",
                (qq_scope,),
            ).fetchone()
            assert rev_row is not None
            rev_id = rev_row["id"]

            # Run ONLY segment 0; seg 1 & seg 2 are still pending (full review active)
            assert await rt.media_reviews.run_next() is True
            mid = rt.media_reviews.get_review(rev_id, scope=qq_scope)
            assert mid["status"] == "running"
            assert [s["status"] for s in mid["segments"]] == ["observed", "pending", "pending"]

            # 2. User asks a follow-up spanning head AND tail via QQ tool while full review is still running
            msg2 = onebot("qq-c-2", [], text="开头和片尾分别是怎么呼应的？先帮我双向回看一下")
            calls.clear()
            await pl.ingress_event(msg2)
            while rt.repository.connection.execute(
                "SELECT 1 FROM yy_jobs WHERE kind='ingress' AND state='pending'"
            ).fetchone():
                await rt.run_next()
            assert (await rt.send_next())["state"] == "submitted"

            tool_payload_str = json.dumps(calls, ensure_ascii=False)
            assert "window_ranges_ms" in tool_payload_str
            # Check persisted supplemental observation covered head [0, 20000] + tail [40000, 42000]
            mid_after_q = rt.media_reviews.get_review(rev_id, scope=qq_scope)
            assert mid_after_q["status"] == "running"
            assert [s["status"] for s in mid_after_q["segments"]] == ["observed", "pending", "pending"]
            assert len(mid_after_q["supplemental_observations"]) == 1
            supp_obs = mid_after_q["supplemental_observations"][0]
            assert supp_obs["result"]["window_ranges_ms"] == [[0, 20000], [40000, 42000]]

            # The remaining windows, chapter, and final synthesis claim separate steps.
            for _ in range(4):
                assert await rt.media_reviews.run_next() is True
            done = rt.media_reviews.get_review(rev_id, scope=qq_scope)
            assert done["status"] == "complete"
            assert done["observed_segments"] == 3
            assert done["notified_speech_id"] is not None
            assert done["synthesis"]["characters"][0]["name"] == "角色A"
            assert "拆信" in done["synthesis"]["audio_visual_links"][0]

            # Cross-scope access is strictly denied
            try:
                await rt.media_reviews.query_review(
                    rev_id,
                    scope=scope,
                    question="片尾",
                )
                raise AssertionError("cross-scope query must fail")
            except StoreError as err:
                assert err.code == "SCOPE_DENIED"
        finally:
            await pl.terminate()

    asyncio.run(run())


def test_batch_c_autonomous_interest_stage_b_media_review_closed_loop_and_activity_view(
    tmp_path, monkeypatch, clips
):
    async def run():
        db_dir = _make_dir(tmp_path, "interest_loop")
        rt, pl = await setup(
            db_dir,
            monkeypatch,
            profile_extra={
                **clips.profile,
                "memory_enabled": True,
                "memory_maintenance_limit": 3,
                "autonomous_interest_v1_enabled": True,
                "media_full_review_enabled": True,
                "media_review_route_mode": "adaptive",
                "max_http_attempts": 100,
            },
        )
        scope = rt.release_profile.owned_scope
        try:
            clip_bytes = _make_av_clip(
                clips.profile["ffmpeg_path"], db_dir / "int_4s.mkv", duration_s=4
            )
            ev = _seed_evidence(rt, evidence_id="ev-int-c1", scope=scope, text="想细看这段实验录像")
            # Persist real media into temporal media store linked to ev
            with rt.repository.transaction() as conn:
                store_media(
                    conn,
                    ev["id"],
                    (
                        TemporalInput(
                            position=0,
                            origin={"kind": "local", "media_type": "video", "duration": 4.0},
                            original=clip_bytes,
                            id="media-int-c1",
                        ),
                    ),
                )
            desire_id = rt.mind.propose(
                MindSignal(
                    command_id="seed-int-c1",
                    scope=scope,
                    evidence_refs=(EvidenceRef(id=ev["id"], revision=1),),
                    proposals=(
                        DesireProposal(
                            topic_key="后半段实验动作",
                            text="想看看后半段两秒有没有新变化",
                            conditions={"basis": "群里提到的实验片段", "question": "2-4秒动作细节"},
                        ),
                    ),
                )
            )[0]["id"]
            # Move desire to later with due next_review_at
            d_row = rt.repository.connection.execute(
                "SELECT revision FROM yy_desires WHERE id=?", (desire_id,)
            ).fetchone()
            rt.mind.transition(
                command_id="park-int-c1",
                scope=scope,
                desire_id=desire_id,
                expected_revision=d_row["revision"],
                state="later",
                next_review_at=100,
            )

            seen_stage_b_user_payloads = []

            def handler(payload):
                model = payload["model"]
                sys_msg = payload["messages"][0]["content"]
                if "你在复查自己的一条念头或兴趣" in sys_msg:
                    user_obj = json.loads(payload["messages"][-1]["content"])
                    seen_stage_b_user_payloads.append(user_obj)
                    return assistant(
                        json.dumps(
                            {
                                "willingness": "continue",
                                "action": "explore",
                                "source": "media_review",
                                "media_evidence_id": ev["id"],
                                "mode": "range",
                                "start_ms": 2000,
                                "end_ms": 4000,
                                "query": "确认后半段实验画面动作",
                                "revisable_view": "打算按区间回看后半段",
                                "updated_question": "",
                                "next_review_at": None,
                                "help_request": None,
                            },
                            ensure_ascii=False,
                        )
                    )
                if "媒体内容综合助手" in sys_msg:
                    return assistant(
                        json.dumps(
                            {
                                "overall_summary": "后半段 2-4 秒红底区域持续稳定并伴随 440Hz 单音。",
                                "characters": [{"name": "实验目标", "arc": "2-4秒保持红色"}],
                                "audio_visual_links": ["视觉与440Hz提示音平稳对应"],
                                "events": [
                                    {
                                        "segment_index": 0,
                                        "range_ms": [2000, 4000],
                                        "modalities": ["visual", "sound"],
                                        "summary": "后半段维持红底与440Hz音",
                                    }
                                ],
                                "causal_links": ["与前半段一致持续到结尾"],
                                "ending_twist": "",
                                "uncertainties": [],
                            },
                            ensure_ascii=False,
                        )
                    )
                if model == "asr-fixture":
                    return assistant("无对白")
                if model == "audio-fixture":
                    return assistant("持续440Hz实验声")
                return assistant("后半段红底实验画面清晰")

            scripted_http(monkeypatch, handler)

            # 1. Stage B triggers range media_review and occupies yy_desires.active_task_id
            assert rt.life.schedule_due() is True
            assert await rt.life.run_next() is True
            assert len(seen_stage_b_user_payloads) == 1
            stage_b_in = seen_stage_b_user_payloads[0]
            assert stage_b_in["capabilities"]["media_review"] is True
            assert stage_b_in["media_targets"][0]["evidence_id"] == ev["id"]

            db = rt.repository.connection
            d_after_start = db.execute(
                "SELECT state,active_task_id FROM yy_desires WHERE id=?", (desire_id,)
            ).fetchone()
            assert d_after_start["state"] == "active"
            task_id = d_after_start["active_task_id"]
            assert task_id is not None
            task_row = db.execute("SELECT state FROM yy_tasks WHERE id=?", (task_id,)).fetchone()
            assert task_row["state"] == "running"
            rev_row = db.execute(
                "SELECT * FROM yy_media_review_jobs WHERE desire_id=?", (desire_id,)
            ).fetchone()
            assert rev_row is not None
            assert rev_row["desire_id"] == desire_id  # Full untruncated desire_id!
            assert rev_row["interest_task_id"] == task_id
            assert rev_row["mode"] == "range"
            assert (rev_row["target_start_ms"], rev_row["target_end_ms"]) == (2000, 4000)

            # Concurrent second interest review is blocked while active_task_id is occupied
            try:
                rt.media_reviews.submit_interest_review(
                    desire_id=desire_id,
                    scope=scope,
                    source_evidence_id=ev["id"],
                    media_platform="qq",
                    media_key="qq-media:other",
                    duration_ms=4_000,
                )
                raise AssertionError("concurrent interest review must fail with RESOURCE_BUSY")
            except StoreError as err:
                assert err.code == "RESOURCE_BUSY"

            # 2. Complete the range media review -> deterministic closed-loop return & task release!
            assert await rt.media_reviews.run_next() is True
            done_rev = rt.media_reviews.get_review(rev_row["id"], scope=scope)
            assert done_rev["status"] == "complete"
            assert done_rev["desire_id"] == desire_id

            d_after_done = db.execute(
                "SELECT state,active_task_id,conditions_json FROM yy_desires WHERE id=?",
                (desire_id,),
            ).fetchone()
            assert d_after_done["active_task_id"] is None
            assert d_after_done["state"] == "later"
            assert (
                "与前半段一致持续到结尾"
                in json.loads(d_after_done["conditions_json"])["values"]["revisable_view"]
            )
            rt.media_reviews.recover()  # Idempotent recovery after terminal interest finalization
            assert (
                db.execute("SELECT state FROM yy_tasks WHERE id=?", (task_id,)).fetchone()["state"]
                == "succeeded"
            )
            ret_row = db.execute(
                "SELECT * FROM yy_interest_result_returns WHERE desire_id=? AND task_id=?",
                (desire_id, task_id),
            ).fetchone()
            assert ret_row is not None and ret_row["status"] == "active"
            # Follow-up mind_review job queued for re-review; 0 group notifications emitted
            assert (
                db.execute(
                    "SELECT COUNT(*) FROM yy_jobs WHERE kind='mind_review' AND dedup_key=?",
                    (f"life-review:media-review:{rev_row['id']}",),
                ).fetchone()[0]
                == 1
            )
            assert (
                db.execute(
                    "SELECT COUNT(*) FROM yy_speeches WHERE cause_id=?",
                    (f"media-review-notify:{rev_row['id']}",),
                ).fetchone()[0]
                == 0
            )

            # 3. Read-only Activity View + activity.js syntax check
            before_changes = db.total_changes
            act = read_activity(rt)
            assert db.total_changes == before_changes
            mfr = act["media_full_review"]
            assert mfr["route_mode"] == "adaptive"
            assert mfr["recent_reviews"][0]["desire_id"] == desire_id
            assert "已完成" in mfr["recent_reviews"][0]["next_step"]
            assert mfr["recent_reviews"][0]["attempted_routes"] == ["frames"]

            js_path = (
                Path(__file__).resolve().parent.parent / "views" / "盈盈面板" / "activity.js"
            )
            node_bin = shutil.which("node")
            assert node_bin is not None
            subprocess.run([node_bin, "--check", str(js_path)], check=True)

            # 4. Tombstone revokes review & result return cleanly
            await rt.evidence.tombstone(
                command_id="tomb-int-c1",
                evidence_id=ev["id"],
                scope=scope,
                expected_revision=1,
            )
            assert rt.media_reviews.get_review(rev_row["id"], scope=scope)["status"] == "source_invalidated"
            assert db.execute("SELECT state FROM yy_tasks WHERE id=?", (task_id,)).fetchone()["state"] == "succeeded"
            assert db.execute("SELECT status FROM yy_interest_result_returns WHERE id=?", (ret_row["id"],)).fetchone()["status"] == "source_invalidated"
        finally:
            await pl.terminate()

    asyncio.run(run())
