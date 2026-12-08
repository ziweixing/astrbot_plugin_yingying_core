"""Offline & real-FFmpeg regression tests for Batch C: durable checkpoints, pause/resume/cancel, isolation, and invalidation."""

import asyncio
import hashlib
import json
import subprocess
from pathlib import Path
from types import SimpleNamespace

import pytest
from pydantic import ValidationError

from astrbot_plugin_yingying_core.activity_view import read_activity
from astrbot_plugin_yingying_core.contracts import EvidenceRef
from astrbot_plugin_yingying_core.delivery import SpeechRequest
from astrbot_plugin_yingying_core.media_review_jobs import RETRY_BACKOFF_MS
from astrbot_plugin_yingying_core.memory_reset import reset as memory_reset
from astrbot_plugin_yingying_core.store import Repository, StoreError
from astrbot_plugin_yingying_core.temporal_media import TemporalInput
from test_autonomous_interest_stage_a import _seed_evidence
from test_f2_memory_tool import scripted_http
from test_images_m1 import assistant, setup
from test_m2_plugin_memory import profile as m2_profile
from test_m3x_qq_native import drain, event
from test_settings_view import setup_view
from test_temporal_media_m2 import clips as m2_clips

clips = m2_clips


def _make_dir(base: Path, name: str) -> Path:
    d = base / name
    d.mkdir(parents=True, exist_ok=True)
    return d


def _make_video_bytes(ffmpeg_path: str, out_path: Path, duration_s: int) -> bytes:
    subprocess.run(
        [
            ffmpeg_path,
            "-v",
            "error",
            "-y",
            "-f",
            "lavfi",
            "-i",
            f"color=red:s=64x48:r=8:d={duration_s}",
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


def test_batch_c_migration_051_settings_view_validation_and_disable_rollback(
    tmp_path, monkeypatch, clips
):
    # 1. Migration 050 -> 051 upgrade + integrity/FK checks
    migrations_dir = Path(__file__).resolve().parent.parent / "migrations"
    all_sql = sorted(migrations_dir.glob("*.sql"))
    assert len(all_sql) == 70
    pre_051 = tmp_path / "pre_051"
    pre_051.mkdir()
    for sql_file in all_sql[:50]:
        (pre_051 / sql_file.name).write_text(
            sql_file.read_text(encoding="utf-8"), encoding="utf-8"
        )

    repo = Repository(tmp_path / "upgrade51.db")
    try:
        repo.migrate(now_ms=1000, directory=pre_051)
        before_tables = {
            r[0]
            for r in repo.connection.execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
            ).fetchall()
        }
        assert "yy_media_review_jobs" not in before_tables
        repo.migrate(now_ms=2000, directory=migrations_dir)
        after_tables = {
            r[0]
            for r in repo.connection.execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
            ).fetchall()
        }
        assert {"yy_media_review_jobs", "yy_media_review_segments"}.issubset(after_tables)
        assert repo.connection.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
        assert repo.connection.execute("PRAGMA foreign_key_check").fetchall() == []
    finally:
        repo.close()

    # 2. MVP0Profile validation & legacy compatibility
    with pytest.raises(ValidationError, match="MEDIA_FULL_REVIEW_QQ_ONLY"):
        m2_profile(
            tmp_path,
            version="mvp0-plugin-m3-v1",
            media_full_review_enabled=True,
        )
    with pytest.raises(ValidationError, match="MEDIA_FULL_REVIEW_SHARE_REQUIRES_ENABLED"):
        m2_profile(
            tmp_path,
            version="mvp0-plugin-qq-v1",
            media_full_review_enabled=False,
            media_full_review_on_share=True,
        )

    profile_path = tmp_path / "profile.json"
    legacy_doc = json.loads(
        m2_profile(tmp_path, version="mvp0-plugin-qq-v1", memory_enabled=True, memory_maintenance_limit=3).model_dump_json()
    )
    legacy_doc.pop("media_full_review_enabled", None)
    legacy_doc.pop("media_full_review_on_share", None)
    profile_path.write_text(json.dumps(legacy_doc), encoding="utf-8")
    _, load, save = setup_view(profile_path, enabled=True)
    snap = load()
    assert snap["media_full_review_status"]["saved"] == {
        "media_full_review_enabled": False,
        "media_full_review_on_share": False,
    }
    assert set(snap["media_full_review_schema"]) == {
        "media_full_review_enabled",
        "media_full_review_on_share",
    }
    saved = save(
        {
            "revision": snap["revision"],
            "media_full_review_enabled": True,
            "media_full_review_on_share": True,
        }
    )
    assert saved["status"] == "success"
    assert saved["data"]["media_full_review_status"]["saved"]["media_full_review_on_share"] is True
    cascaded = save(
        {
            "revision": saved["data"]["revision"],
            "media_full_review_enabled": False,
        }
    )
    assert cascaded["status"] == "success"
    assert cascaded["data"]["media_full_review_status"]["saved"] == {
        "media_full_review_enabled": False,
        "media_full_review_on_share": False,
    }

    # 3. Disabling media_full_review_enabled on restart pauses queued/running reviews & cancels step jobs while keeping checkpoints
    async def run():
        db_dir = _make_dir(tmp_path, "rollback_rt")
        rt, pl = await setup(
            db_dir,
            monkeypatch,
            profile_extra={**clips.profile, "media_full_review_enabled": True},
        )
        scope = rt.release_profile.owned_scope
        ev = _seed_evidence(rt, evidence_id="ev-rb-1", scope=scope, text="视频来源")
        review = rt.media_reviews.submit_review(
            scope=scope,
            account_id="official/app-123",
            source_evidence_id=ev["id"],
            media_platform="bilibili",
            media_key="BV1uVH56jEFf#cid:101",
            duration_ms=40_000,
            window_ms=20_000,
        )
        await pl.terminate()

        # Reopen with media_full_review_enabled=False
        prof_path = db_dir / "profile.json"
        doc = json.loads(prof_path.read_text(encoding="utf-8"))
        doc["media_full_review_enabled"] = False
        doc["media_full_review_on_share"] = False
        prof_path.write_text(json.dumps(doc), encoding="utf-8")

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
            r2 = rt2.media_reviews.get_review(review["id"], scope=scope)
            assert r2["status"] == "paused"
            assert r2["reason_code"] == "MEDIA_FULL_REVIEW_DISABLED"
            job_states = [
                row[0]
                for row in rt2.repository.connection.execute(
                    "SELECT state FROM yy_jobs WHERE kind='media_review_step' AND payload_ref=?",
                    (review["id"],),
                ).fetchall()
            ]
            assert job_states == ["cancelled"]
        finally:
            await pl2.terminate()

    asyncio.run(run())


def test_batch_c_three_segment_timeout_restart_resumes_only_gap(
    tmp_path, monkeypatch, clips
):
    async def run():
        db_dir = _make_dir(tmp_path, "three_seg_timeout")
        rt, pl = await setup(
            db_dir,
            monkeypatch,
            profile_extra={**clips.profile, "media_full_review_enabled": True},
        )
        scope = rt.release_profile.owned_scope
        ev = _seed_evidence(rt, evidence_id="ev-3seg", scope=scope, text="三段长片")
        clip_bytes = _make_video_bytes(
            clips.profile["ffmpeg_path"], db_dir / "six_sec.mkv", 6
        )

        review = rt.media_reviews.submit_review(
            scope=scope,
            account_id="official/app-123",
            source_evidence_id=ev["id"],
            media_platform="bilibili",
            media_key="BV1uVH56jEFf#cid:201",
            duration_ms=6_000,
            window_ms=2_000,
        )
        assert review["total_segments"] == 3

        resolved_first_pass = []

        def resolver1(rev, seg):
            idx = int(seg["segment_index"])
            resolved_first_pass.append(idx)
            if idx == 1:
                raise TimeoutError("mid segment network timeout")
            return TemporalInput(
                position=idx,
                origin={"kind": "local", "media_type": "video"},
                original=clip_bytes,
                id=f"seg-{idx}",
            )

        calls = scripted_http(
            monkeypatch,
            [
                assistant("第0段红蓝画面"),
                assistant("第0段无对白"),
                assistant("第0段持续音"),
                assistant("第2段片尾画面"),
                assistant("第2段无对白"),
                assistant("第2段片尾声音"),
            ],
        )

        # Pass 1: seg 0 succeeds, seg 1 times out, seg 2 succeeds (pending runs before retry backoff)!
        assert await rt.media_reviews.run_next(segment_source_resolver=resolver1) is True
        assert await rt.media_reviews.run_next(segment_source_resolver=resolver1) is True
        assert await rt.media_reviews.run_next(segment_source_resolver=resolver1) is True
        assert resolved_first_pass == [0, 1, 2]
        assert len(calls) == 6

        mid_state = rt.media_reviews.get_review(review["id"], scope=scope)
        assert [s["status"] for s in mid_state["segments"]] == [
            "observed",
            "timeout",
            "observed",
        ]
        assert mid_state["segments"][1]["error_code"] == "SEGMENT_TIMEOUT"
        assert mid_state["segments"][1]["next_retry_at"] > 0
        assert mid_state["coverage"]["status"] == "partial"

        # Restart before seg 1 retry and run recover + next step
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
            # Make segment retry due cleanly even against reopened clock
            rt2.repository.connection.execute(
                "UPDATE yy_media_review_segments SET next_retry_at=0 WHERE review_id=? AND segment_index=1",
                (review["id"],),
            )
            rt2.repository.connection.execute(
                "UPDATE yy_jobs SET due_at=0 WHERE kind='media_review_step' AND payload_ref=?",
                (review["id"],),
            )
            rt2.repository.connection.commit()

            resolved_second_pass = []

            def resolver2(rev, seg):
                idx = int(seg["segment_index"])
                resolved_second_pass.append(idx)
                return TemporalInput(
                    position=idx,
                    origin={"kind": "local", "media_type": "video"},
                    original=clip_bytes,
                    id=f"seg-retry-{idx}",
                )

            calls2 = scripted_http(
                monkeypatch,
                [
                    assistant("补齐第1段画面"),
                    assistant("补齐第1段无对白"),
                    assistant("补齐第1段声音"),
                ],
            )
            assert (
                await rt2.media_reviews.run_next(
                    segment_source_resolver=resolver2, synthesis_done=True
                )
                is True
            )
            assert resolved_second_pass == [1]  # ONLY seg 1 ran! Seg 0 and 2 were NEVER re-run.
            assert len(calls2) == 3

            done = rt2.media_reviews.get_review(review["id"], scope=scope)
            assert done["status"] == "complete"
            assert done["observed_segments"] == 3
            assert all(s["status"] == "observed" for s in done["segments"])
        finally:
            await pl2.terminate()

    asyncio.run(run())


def test_batch_c_retries_only_failed_track_and_preserves_audio_measurement(
    tmp_path, monkeypatch, clips
):
    async def run():
        rt, pl = await setup(
            tmp_path, monkeypatch,
            profile_extra={**clips.profile, "media_full_review_enabled": True},
        )
        try:
            scope = rt.release_profile.owned_scope
            ev = _seed_evidence(rt, evidence_id="ev-track-retry", scope=scope, text="有声视频")
            clip_bytes = _make_video_bytes(clips.profile["ffmpeg_path"], tmp_path / "tones.mkv", 3)
            review = rt.media_reviews.submit_review(
                scope=scope,
                account_id="official/app-123",
                source_evidence_id=ev["id"],
                media_platform="qq",
                media_key="qq:track-retry",
                duration_ms=3_000,
            )

            def resolver(_review, _segment):
                return TemporalInput(
                    position=0, origin={"kind": "local", "media_type": "video"},
                    original=clip_bytes, id="track-retry",
                )

            timed_out = False

            async def fail_sound_once(call_number):
                nonlocal timed_out
                if calls[call_number - 1]["model"] == "audio-fixture" and not timed_out:
                    timed_out = True
                    raise TimeoutError("sound model timed out")

            calls = scripted_http(
                monkeypatch, [assistant("可观察内容")] * 4, before_response=fail_sound_once,
            )
            assert await rt.media_reviews.run_next(segment_source_resolver=resolver)
            first = rt.media_reviews.get_review(review["id"], scope=scope)["segments"][0]
            assert timed_out
            assert first["status"] == "timeout"
            assert first["result"]["pending_modalities"] == ["audio"]
            assert first["result"]["visual"]["status"] == "observed"
            waveform = first["result"]["sound"]["waveform"]
            assert waveform["status"] == "measured"
            assert waveform["non_silent_ranges_ms"] == [[0, 3000]]
            assert len(calls) == 3

            with rt.repository.transaction() as conn:
                conn.execute(
                    "UPDATE yy_media_review_segments SET status='running',next_retry_at=0 WHERE review_id=?",
                    (review["id"],),
                )
                conn.execute("UPDATE yy_jobs SET due_at=0 WHERE kind='media_review_step' AND payload_ref=?", (review["id"],))
            rt.media_reviews.recover()
            retry_calls = scripted_http(monkeypatch, [
                assistant("整段完全静音，主频 1000 Hz"),
                assistant('{"overall_summary":"音频有声"}'),
            ])
            assert await rt.media_reviews.run_next(segment_source_resolver=resolver)
            final = rt.media_reviews.get_review(review["id"], scope=scope)["segments"][0]
            assert retry_calls[0]["model"] == "audio-fixture"
            assert len(retry_calls) == 2
            prompt = retry_calls[1]["messages"][-1]["content"]
            assert '"non_silent_ranges_ms": [[0, 3000]]' in prompt
            assert "1000 Hz" not in prompt
            assert final["status"] == "observed"
            assert final["result"]["visual"] == first["result"]["visual"]
            assert final["result"]["sound"]["waveform"] == waveform
            assert final["result"]["sound"]["observation"] == ""
            assert "raw_observation" not in final["result"]
        finally:
            await pl.terminate()

    asyncio.run(run())


def test_batch_c_bilibili_cid_and_qq_multi_scope_isolation(
    tmp_path, monkeypatch, clips
):
    async def run():
        rt, pl = await setup(
            _make_dir(tmp_path, "iso_rt"),
            monkeypatch,
            profile_extra={**clips.profile, "media_full_review_enabled": True},
        )
        try:
            g1 = "official/app-123/group/group-456"
            g2 = "napcat/bot-2/group/group-456"
            ev_g1 = _seed_evidence(rt, evidence_id="ev-iso-g1", scope=g1, text="群1分享")
            ev_g2 = _seed_evidence(rt, evidence_id="ev-iso-g2", scope=g2, text="群2同BV")

            # Same BV, two different CIDs in g1 -> distinct reviews, no reuse
            rev_p1 = rt.media_reviews.submit_review(
                scope=g1,
                account_id="official/app-123",
                source_evidence_id=ev_g1["id"],
                media_platform="bilibili",
                media_key="BV1uVH56jEFf#cid:111",
                duration_ms=20_000,
            )
            rev_p2 = rt.media_reviews.submit_review(
                scope=g1,
                account_id="official/app-123",
                source_evidence_id=ev_g1["id"],
                media_platform="bilibili",
                media_key="BV1uVH56jEFf#cid:222",
                duration_ms=20_000,
            )
            assert rev_p1["id"] != rev_p2["id"]
            # Re-submitting identical (scope, account, evidence, cid:111) reuses existing review idempotently
            rev_p1_dup = rt.media_reviews.submit_review(
                scope=g1,
                account_id="official/app-123",
                source_evidence_id=ev_g1["id"],
                media_platform="bilibili",
                media_key="BV1uVH56jEFf#cid:111",
                duration_ms=20_000,
            )
            assert rev_p1_dup["id"] == rev_p1["id"]

            # Same BV+CID across two different QQ accounts/scopes -> strictly isolated!
            rev_g2 = rt.media_reviews.submit_review(
                scope=g2,
                account_id="napcat/bot-2",
                source_evidence_id=ev_g2["id"],
                media_platform="bilibili",
                media_key="BV1uVH56jEFf#cid:111",
                duration_ms=20_000,
            )
            assert rev_g2["id"] != rev_p1["id"]
            with pytest.raises(StoreError, match="SCOPE_DENIED"):
                rt.media_reviews.get_review(rev_p1["id"], scope=g2)
            with pytest.raises(StoreError, match="SCOPE_DENIED"):
                rt.media_reviews.pause_review(rev_p1["id"], scope=g2)
            with pytest.raises(StoreError, match="SCOPE_DENIED"):
                rt.media_reviews.cancel_review(rev_p1["id"], scope=g2)
        finally:
            await pl.terminate()

    asyncio.run(run())


def test_batch_c_pause_resume_concurrent_qq_reply_late_discard_tombstone_and_reset(
    tmp_path, monkeypatch, clips
):
    async def run():
        db_dir = _make_dir(tmp_path, "lifecycle_rt")
        rt, pl = await setup(
            db_dir,
            monkeypatch,
            profile_extra={**clips.profile, "media_full_review_enabled": True},
        )
        scope = rt.release_profile.owned_scope
        try:
            clip_bytes = _make_video_bytes(
                clips.profile["ffmpeg_path"], db_dir / "four_sec.mkv", 4
            )
            ev1 = _seed_evidence(rt, evidence_id="ev-lc-1", scope=scope, text="两段视频")
            rev1 = rt.media_reviews.submit_review(
                scope=scope,
                account_id="official/app-123",
                source_evidence_id=ev1["id"],
                media_platform="qq",
                media_key="qq-file-1",
                duration_ms=4_000,
                window_ms=2_000,
            )

            scripted_http(
                monkeypatch,
                [
                    assistant("第0段红蓝"),
                    assistant("第0段无台词"),
                    assistant("第0段音调"),
                    assistant("直接回复用户：我在看啦！"),
                    assistant("第1段红蓝"),
                    assistant("第1段无台词"),
                    assistant("第1段音调"),
                ],
            )
            seen_seg = []

            def resolver(rev, seg):
                seen_seg.append(int(seg["segment_index"]))
                return TemporalInput(
                    position=int(seg["segment_index"]),
                    origin={"kind": "local", "media_type": "video"},
                    original=clip_bytes,
                    id=f"lc-{seg['segment_index']}",
                )

            # 1) Complete segment 0, yield shared model lock
            assert await rt.media_reviews.run_next(segment_source_resolver=resolver) is True
            paused = rt.media_reviews.pause_review(rev1["id"], scope=scope)
            assert paused["status"] == "paused"
            assert paused["observed_segments"] == 1

            # 2) Direct QQ chat runs cleanly without starvation even with a paused/active review in DB!
            await plugin_ingress_direct(pl, rt)

            # 3) Resume -> runs ONLY segment 1
            rt.media_reviews.resume_review(rev1["id"], scope=scope)
            assert (
                await rt.media_reviews.run_next(
                    segment_source_resolver=resolver, synthesis_done=True
                )
                is True
            )
            assert seen_seg == [0, 1]
            assert rt.media_reviews.get_review(rev1["id"], scope=scope)["status"] == "complete"

            # 4) Read-only activity_view check
            db = rt.repository.connection
            before_changes = db.total_changes
            act = read_activity(rt)
            assert db.total_changes == before_changes
            mfr = act["media_full_review"]
            assert mfr["enabled"] is True
            assert mfr["status_counts"]["complete"] == 1
            assert any(
                r["id"] == rev1["id"] and r["completed_segments"] == 2 and r["total_segments"] == 2
                for r in mfr["recent_reviews"]
            )

            # 5) Late result discard when source evidence is tombstoned mid-segment, plus staling notified_speech_id
            ev2 = _seed_evidence(rt, evidence_id="ev-lc-del", scope=scope, text="中途被撤视频")
            rev2 = rt.media_reviews.submit_review(
                scope=scope,
                account_id="official/app-123",
                source_evidence_id=ev2["id"],
                media_platform="qq",
                media_key="qq-file-2",
                duration_ms=2_000,
                window_ms=2_000,
                notify_on_complete=True,
            )
            sp = rt.delivery.enqueue(
                SpeechRequest(
                    command_id="sp-media-del",
                    scope=scope,
                    cause_id="media-review-notify:" + rev2["id"],
                    purpose="direct",
                    text="那段视频我看完了",
                    expected_conversation_revision=0,
                    expires_at=rt.clock() + 3_600_000,
                    evidence_refs=(EvidenceRef(id=ev2["id"], revision=1),),
                )
            )
            with rt.repository.transaction() as conn:
                conn.execute(
                    "UPDATE yy_media_review_jobs SET notified_speech_id=? WHERE id=?",
                    (sp["id"], rev2["id"]),
                )

            async def deleting_resolver(rev, seg):
                await rt.evidence.tombstone(
                    command_id="tomb-mid-seg",
                    evidence_id=ev2["id"],
                    scope=scope,
                    expected_revision=1,
                )
                return TemporalInput(
                    position=0,
                    origin={"kind": "local", "media_type": "video"},
                    original=clip_bytes,
                    id="lc-del-0",
                )

            scripted_http(monkeypatch, [assistant("迟到结果1"), assistant("迟到2"), assistant("迟到3")])
            assert (
                await rt.media_reviews.run_next(segment_source_resolver=deleting_resolver)
                is True
            )
            rev2_after = rt.media_reviews.get_review(rev2["id"], scope=scope)
            assert rev2_after["status"] == "source_invalidated"
            assert rev2_after["segments"][0]["status"] == "source_invalidated"
            assert rev2_after["segments"][0]["result"] is None
            assert (
                db.execute("SELECT state FROM yy_speeches WHERE id=?", (sp["id"],)).fetchone()[0]
                == "stale"
            )

            # 6) Cancel & memory_reset cleanup
            ev3 = _seed_evidence(rt, evidence_id="ev-lc-3", scope=scope, text="重置清理视频")
            rev3 = rt.media_reviews.submit_review(
                scope=scope,
                account_id="official/app-123",
                source_evidence_id=ev3["id"],
                media_platform="qq",
                media_key="qq-file-3",
                duration_ms=4_000,
                window_ms=2_000,
            )
            rt.media_reviews.cancel_review(rev3["id"], scope=scope)
            assert rt.media_reviews.get_review(rev3["id"], scope=scope)["status"] == "cancelled"

            ev4 = _seed_evidence(rt, evidence_id="ev-lc-4", scope=scope, text="重置清理视频4")
            rev4 = rt.media_reviews.submit_review(
                scope=scope,
                account_id="official/app-123",
                source_evidence_id=ev4["id"],
                media_platform="qq",
                media_key="qq-file-4",
                duration_ms=2_000,
                window_ms=2_000,
            )
            await pl.terminate()
            repo = Repository(db_dir / "runtime.db")
            try:
                cutoff = repo.connection.execute(
                    "SELECT COALESCE(MAX(ingest_seq),0) FROM yy_evidence"
                ).fetchone()[0]
                memory_reset(repo, command_id="reset-media-c", cutoff_seq=cutoff, now=rt.clock() + 1000)
                r4 = repo.connection.execute(
                    "SELECT status,reason_code FROM yy_media_review_jobs WHERE id=?",
                    (rev4["id"],),
                ).fetchone()
                assert tuple(r4) == ("source_invalidated", "MEMORY_RESET")
            finally:
                repo.close()
        finally:
            if rt.state == "ready":
                await pl.terminate()

    asyncio.run(run())


async def plugin_ingress_direct(pl, rt):
    sends = []
    direct = event("direct-qq-msg", sends, private=True)
    direct.stop_event = lambda: setattr(direct, "stopped", True)
    await pl.ingress_event(direct)
    assert direct.stopped
    assert await rt.run_next()
    sent = await rt.send_next()
    assert sent is not None and sent["state"] == "submitted"
