"""Offline contract & replay tests for Stage A: idle single-scope discovery and interest formation/continuation."""

import asyncio
import hashlib
import json
from pathlib import Path

import pytest
from pydantic import ValidationError

from astrbot_plugin_yingying_core.activity_view import read_activity
from astrbot_plugin_yingying_core.autonomous_interest import (
    IDLE_DISCOVERY_INTERVAL_MS,
    is_autonomous_interest_enabled,
)
from astrbot_plugin_yingying_core.memory_reset import reset as memory_reset
from astrbot_plugin_yingying_core.store import Repository, StoreError
from baseline_replay import ReplayHarness, load_fixture
from test_m2_plugin_memory import profile as m2_profile
from test_settings_view import setup_view


def _seed_evidence(
    runtime,
    *,
    evidence_id: str,
    scope: str,
    text: str,
    kind: str = "message",
    actor_id: str = "official:member-1",
    visibility: str | None = None,
    occurred_at: int | None = None,
) -> dict:
    now = runtime.clock()
    occ = now if occurred_at is None else occurred_at
    vis = visibility or ("internal" if scope == "internal/yingying" else "scope")
    digest = hashlib.sha256(text.encode("utf-8")).hexdigest()
    ref = f"seed-ref:{evidence_id}"
    runtime.payloads.stage(scope=scope, text=text, reference=ref)
    try:
        with runtime.repository.transaction() as conn:
            seq = conn.execute(
                "SELECT COALESCE(max(ingest_seq),0)+1 FROM yy_evidence"
            ).fetchone()[0]
            conn.execute(
                "INSERT INTO yy_evidence("
                "id,revision,created_at,updated_at,kind,scope,visibility,actor_id,"
                "occurred_at,external_id,adapter_event_id,payload_ref,digest,status,"
                "source_type,ingest_seq,actor_json,quoted_sources_json"
                ") VALUES(?,1,?,?,?,?,?,?,?,?,?,?,?,'active','adapter',?,?,'[]')",
                (
                    evidence_id,
                    now,
                    now,
                    kind,
                    scope,
                    vis,
                    actor_id,
                    occ,
                    f"ext:{evidence_id}",
                    None,
                    ref,
                    digest,
                    seq,
                    json.dumps(
                        {
                            "platform_instance": scope.split("/", 1)[0],
                            "account_id": actor_id.split(":", 1)[-1],
                            "kind": "service" if scope == "internal/yingying" else "member",
                        }
                    ),
                ),
            )
            runtime.payloads.materialize(
                conn,
                ref=ref,
                scope=scope,
                evidence_id=evidence_id,
                expected_digest=digest,
            )
    finally:
        runtime.payloads.discard(ref)
    return {"id": evidence_id, "revision": 1, "scope": scope}


def _seed_work_with_evidence(
    runtime,
    *,
    scope: str,
    desire_id: str,
    work_id: str,
    evidence_id: str,
    title: str,
    body: str,
    progress: str = "初稿完成",
) -> None:
    now = runtime.clock()
    _seed_evidence(
        runtime,
        evidence_id=evidence_id,
        scope=scope,
        text=f"{title}\n{body}",
        kind="tool_result",
        actor_id="internal:yingying",
    )
    task_id = f"task:{evidence_id}"
    spec_digest = hashlib.sha256(b"{}").hexdigest()
    with runtime.repository.transaction() as conn:
        conn.execute(
            "INSERT INTO yy_tasks("
            "id,revision,created_at,updated_at,origin,origin_id,scope,goal,"
            "spec_json,spec_digest,state,priority,deadline_at"
            ") VALUES(?,1,?,?,'desire',?,?,?,'{}',?,'succeeded',40,?)",
            (task_id, now, now, scope, desire_id, "写短篇", spec_digest, now + 86400000),
        )
        conn.execute(
            "INSERT INTO yy_work_versions("
            "work_id,version,task_id,evidence_id,scope,created_at,title,body,progress,next_intent"
            ") VALUES(?,1,?,?,?,?,?,?,?,?)",
            (work_id, task_id, evidence_id, scope, now, title, body, progress, "继续打磨"),
        )


def test_stage_a_toggle_migration_048_settings_cascade_and_disable_cleanup(tmp_path):
    # 1. Profile gate validation & default off
    base = m2_profile(
        tmp_path,
        version="mvp0-plugin-qq-v1",
        memory_enabled=False,
        memory_maintenance_limit=0,
    )
    assert base.autonomous_interest_v1_enabled is False
    with pytest.raises(ValidationError, match="AUTONOMOUS_INTEREST_REQUIRES_MEMORY"):
        m2_profile(
            tmp_path,
            version="mvp0-plugin-qq-v1",
            memory_enabled=False,
            memory_maintenance_limit=0,
            autonomous_interest_v1_enabled=True,
        )
    with pytest.raises(ValidationError, match="AUTONOMOUS_INTEREST_REQUIRES_MEMORY"):
        m2_profile(
            tmp_path,
            version="mvp0-plugin-m3-v1",
            memory_enabled=True,
            memory_maintenance_limit=5,
            autonomous_interest_v1_enabled=True,
        )

    # 2. Migration 047 -> 048 upgrade
    migrations_dir = Path(__file__).resolve().parent.parent / "migrations"
    all_sql = sorted(migrations_dir.glob("*.sql"))
    assert len(all_sql) == 70
    pre_048 = tmp_path / "pre_048"
    pre_048.mkdir()
    for sql_file in all_sql[:47]:
        (pre_048 / sql_file.name).write_text(sql_file.read_text(encoding="utf-8"), encoding="utf-8")

    repo = Repository(tmp_path / "upgrade48.db")
    try:
        repo.migrate(now_ms=1000, directory=pre_048)
        before_tables = {
            r[0]
            for r in repo.connection.execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
            ).fetchall()
        }
        assert "yy_interest_opportunities" not in before_tables
        assert "yy_interest_revisits" not in before_tables

        repo.migrate(now_ms=2000, directory=migrations_dir)
        after_tables = {
            r[0]
            for r in repo.connection.execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
            ).fetchall()
        }
        assert {
            "yy_interest_opportunities",
            "yy_interest_revisits",
            "yy_interest_revisit_sources",
        } <= after_tables
        assert repo.connection.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
        assert repo.connection.execute("PRAGMA foreign_key_check").fetchall() == []
    finally:
        repo.close()

    # 3. SettingsView old profile load, explicit enable, and memory_enabled=False cascade
    profile_path = tmp_path / "profile.json"
    old_doc = json.loads(
        m2_profile(
            tmp_path,
            version="mvp0-plugin-qq-v1",
            memory_enabled=True,
            memory_maintenance_limit=5,
        ).model_dump_json()
    )
    old_doc.pop("autonomous_interest_v1_enabled", None)
    profile_path.write_text(json.dumps(old_doc), encoding="utf-8")

    _, load, save = setup_view(profile_path, enabled=True)
    snap = load()
    assert snap["autonomous_interest_status"]["saved"] == {
        "autonomous_interest_v1_enabled": False,
        "autonomous_interest_help_scope": None,
    }
    assert "autonomous_interest_v1_enabled" in snap["autonomous_interest_schema"]
    assert "autonomous_interest_help_scope" in snap["autonomous_interest_schema"]

    saved_on = save({"revision": snap["revision"], "autonomous_interest_v1_enabled": True})
    assert saved_on["status"] == "success"
    assert saved_on["data"]["settings"]["autonomous_interest_v1_enabled"] is True

    cascaded_off = save({"revision": saved_on["data"]["revision"], "memory_enabled": False})
    assert cascaded_off["status"] == "success"
    assert cascaded_off["data"]["settings"]["memory_enabled"] is False
    assert cascaded_off["data"]["settings"]["autonomous_interest_v1_enabled"] is False

    # 4. Settings HTML/JS coverage
    settings_dir = Path(__file__).resolve().parent.parent / "views" / "盈盈面板"
    assert 'id="autonomous_interest_v1_enabled"' in (settings_dir / "index.html").read_text(encoding="utf-8")
    js_text = (settings_dir / "settings.js").read_text(encoding="utf-8")
    assert "autonomous_interest_v1_enabled" in js_text
    assert "AUTONOMOUS_INTEREST_REQUIRES_MEMORY" in js_text

    # 5. Turning switch off + recover cancels pending idle jobs while preserving historical desires/revisits
    fixture = load_fixture()

    async def run_disable_cleanup():
        harness = ReplayHarness(tmp_path / "disable_cleanup", fixture)
        await harness.start(memory_enabled=True, autonomous_interest_v1_enabled=True)
        harness2 = None
        try:
            rt = harness.runtime
            scope = rt.release_profile.owned_scope
            ev = _seed_evidence(
                rt,
                evidence_id="ev-clean-1",
                scope=scope,
                text="旧账册角落写着两行小字",
            )
            harness.http.push_json(
                {
                    "decision": "new",
                    "thought": "想弄清旧账册的小字来历",
                    "basis": "角落注记与正文口吻不同",
                    "support_evidence_ids": [ev["id"]],
                    "question": "这些小字是谁补写的？",
                }
            )
            assert rt.life.schedule_exploration()
            assert await rt.life.run_next()
            harness.clock.advance(IDLE_DISCOVERY_INTERVAL_MS + 1000, rt)
            assert rt.life.schedule_exploration()
            pending_idle = rt.repository.connection.execute(
                "SELECT id,state FROM yy_jobs WHERE kind='life_opportunity' "
                "AND dedup_key LIKE 'life-opportunity:idle:%' AND state='pending'"
            ).fetchone()
            assert pending_idle is not None

            saved_now = harness.clock.now_ms()
            await harness.close()

            harness2 = ReplayHarness(tmp_path / "disable_cleanup", fixture)
            harness2.clock.advance(max(1000, saved_now + 5000 - harness2.clock.now_ms()))
            rt2, _ = await harness2.start(memory_enabled=True, autonomous_interest_v1_enabled=False)
            assert not is_autonomous_interest_enabled(rt2)
            db = rt2.repository.connection
            cancelled_job = db.execute(
                "SELECT state,reason_code FROM yy_jobs WHERE id=?", (pending_idle["id"],)
            ).fetchone()
            assert cancelled_job[:] == ("cancelled", "AUTONOMOUS_INTEREST_DISABLED")
            opp = db.execute(
                "SELECT outcome,reason_code FROM yy_interest_opportunities WHERE job_id=?",
                (pending_idle["id"],),
            ).fetchone()
            assert opp[:] == ("cancelled", "AUTONOMOUS_INTEREST_DISABLED")
            assert db.execute("SELECT COUNT(*) FROM yy_desires").fetchone()[0] == 1
            assert db.execute("SELECT COUNT(*) FROM yy_interest_revisits WHERE status='active'").fetchone()[0] == 1
        finally:
            if harness2 is not None:
                await harness2.close()
            else:
                await harness.close()

    asyncio.run(run_disable_cleanup())


def test_stage_a_idle_discovery_prompt_isolation_works_and_restart_idempotency(tmp_path):
    fixture = load_fixture()

    async def run():
        harness = ReplayHarness(tmp_path / "idle_discovery", fixture)
        await harness.start(memory_enabled=True, autonomous_interest_v1_enabled=True)
        harness2 = None
        try:
            rt = harness.runtime
            scope = rt.release_profile.owned_scope
            ev_msg = _seed_evidence(
                rt,
                evidence_id="ev-ledger",
                scope=scope,
                text="旧账册末页用小字记着两份对不上的凭据。",
            )
            _seed_work_with_evidence(
                rt,
                scope=scope,
                desire_id="desire-old-story-owner",
                work_id="work-ledger-story",
                evidence_id="ev-story",
                title="《两份凭据》",
                body="故事里的书记官对照了两张盖章不同的契约。",
            )
            ev_ctx = _seed_evidence(
                rt,
                evidence_id="ev-proj-ctx",
                scope=scope,
                text="背景记录：盈盈喜欢安静观察细节",
            )
            ev_foreign = _seed_evidence(
                rt,
                evidence_id="ev-foreign-scope",
                scope="official/app-123/group/foreign-group",
                text="越界群聊机密内容：绝不可跨群引用",
            )
            with rt.repository.transaction() as conn:
                now = rt.clock()
                conn.execute(
                    "INSERT INTO yy_projections VALUES('proj-ctx',1,?,?,'self',?,'scope','yingying','我平常喜欢慢慢看细节',?,'dig',1,'active')",
                    (now, now, scope, ev_ctx["id"]),
                )
                conn.execute(
                    "INSERT INTO yy_projection_dependencies VALUES('proj-ctx','evidence',?,1)",
                    (ev_ctx["id"],),
                )
                conn.execute(
                    "INSERT INTO yy_jobs(id,revision,created_at,updated_at,kind,scope,dedup_key,payload_ref,priority,state,due_at) "
                    "VALUES('seed-job',1,?,?,'life_opportunity',?,'life-opportunity:seed',?,60,'completed',?)",
                    (now, now, scope, ev_ctx["id"], now),
                )
                conn.execute(
                    "INSERT INTO yy_interest_opportunities VALUES('seed-opp',?,'new_material',0,'life-opportunity:seed','seed-job',?,?, '[]', 'empty', NULL, '', ?, ?)",
                    (scope, ev_ctx["id"], json.dumps([ev_ctx["id"]]), now, now),
                )

            assert rt.life.schedule_exploration() is False

            # Advance 6h with zero new messages -> single idle_revisit in allowed scope
            harness.clock.advance(IDLE_DISCOVERY_INTERVAL_MS + 500, rt)
            assert rt.life.schedule_exploration() is True
            assert rt.life.schedule_exploration() is False

            # Restart inside same 6h slot: pending job survives and no duplicate is scheduled
            saved_now = harness.clock.now_ms()
            await harness.close()
            harness2 = ReplayHarness(tmp_path / "idle_discovery", fixture)
            harness2.clock.advance(max(1000, saved_now + 5000 - harness2.clock.now_ms()))
            rt2, _ = await harness2.start(memory_enabled=True, autonomous_interest_v1_enabled=True)
            assert rt2.life.schedule_exploration() is False

            harness2.http.push_json(
                {
                    "decision": "new",
                    "thought": "两份凭据对不上时，人们相信哪份？",
                    "basis": "翻看旧账册小字时产生的疑问",
                    "support_evidence_ids": [ev_msg["id"]],
                    "question": "大家日常怎么核对两份不一致的凭据？",
                    "detail": "特别想看账册小字里写日期的位置",
                }
            )
            assert await rt2.life.run_next() is True
            assert len(harness2.http.requests) == 1

            wire = harness2.http.requests[0]
            assert not wire.get("tools")
            wire_text = json.dumps(wire, ensure_ascii=False)
            for forbidden in (
                "web_search",
                "web_open",
                "search_knowledge",
                "recall_memory",
                "inspect_image",
                "native_kb_explore",
                "web_explore",
                "story_write",
                "ev-story",
                "work-ledger-story",
                "《两份凭据》",
                "故事里的书记官对照了两张盖章不同的契约。",
                "fiction_note",
                "越界群聊机密内容",
                ev_foreign["id"],
            ):
                assert forbidden not in wire_text
            assert ev_msg["id"] in wire_text
            assert "旧账册末页用小字记着两份对不上的凭据。" in wire_text

            db = rt2.repository.connection
            desire = db.execute(
                "SELECT * FROM yy_desires WHERE origin='exploratory'"
            ).fetchone()
            assert desire is not None
            assert desire["text"] == "两份凭据对不上时，人们相信哪份？"
            assert desire["scope"] == scope
            cond_values = json.loads(desire["conditions_json"])["values"]
            assert cond_values["question"] == "大家日常怎么核对两份不一致的凭据？"
            assert cond_values["detail"] == "特别想看账册小字里写日期的位置"

            linked_ids = {
                r["evidence_id"]
                for r in db.execute(
                    "SELECT evidence_id FROM yy_evidence_links WHERE owner_kind='desire' AND owner_id=?",
                    (desire["id"],),
                ).fetchall()
            }
            assert linked_ids == {ev_msg["id"]}
            assert ev_ctx["id"] not in linked_ids

            opp = db.execute(
                "SELECT * FROM yy_interest_opportunities WHERE trigger_mode='idle_revisit'"
            ).fetchone()
            assert opp["outcome"] == "new_interest"
            assert opp["desire_id"] == desire["id"]
            assert ev_ctx["id"] in json.loads(opp["context_evidence_ids_json"])

            revisit = db.execute(
                "SELECT * FROM yy_interest_revisits WHERE desire_id=?",
                (desire["id"],),
            ).fetchone()
            assert revisit["action_kind"] == "created"
            assert revisit["trigger_kind"] == "idle_revisit"
            rev_sources = {
                r["evidence_id"]
                for r in db.execute(
                    "SELECT evidence_id FROM yy_interest_revisit_sources WHERE revisit_id=?",
                    (revisit["id"],),
                ).fetchall()
            }
            assert rev_sources == {ev_msg["id"]}

            before_changes = db.total_changes
            act = read_activity(rt2)
            assert db.total_changes == before_changes
            ai_view = act["autonomous_interest"]
            assert ai_view["enabled"] is True
            assert ai_view["opportunity_counts"]["new_interest"] == 1
            assert any(
                r["desire_id"] == desire["id"] and set(r["support_evidence_ids"]) == {ev_msg["id"]}
                for r in ai_view["recent_revisits"]
            )
        finally:
            if harness2 is not None:
                await harness2.close()
            else:
                await harness.close()

    asyncio.run(run())


def test_stage_a_empty_material_none_decision_and_invalid_model_output(tmp_path):
    fixture = load_fixture()

    async def run():
        harness = ReplayHarness(tmp_path / "empty_and_invalid", fixture)
        await harness.start(memory_enabled=True, autonomous_interest_v1_enabled=True, unlimited=True)
        try:
            rt = harness.runtime
            scope = rt.release_profile.owned_scope
            assert rt.life.schedule_exploration() is False
            assert len(harness.http.requests) == 0

            _seed_evidence(
                rt,
                evidence_id="ev-only-disallowed",
                scope="official/app-123/group/not-allowed",
                text="不在允许名单内",
            )
            assert rt.life.schedule_exploration() is False
            assert len(harness.http.requests) == 0

            ev_ok = _seed_evidence(
                rt,
                evidence_id="ev-ok",
                scope=scope,
                text="今天群里聊起天气",
            )
            harness.http.push_json({"decision": "none"})
            assert rt.life.schedule_exploration() is True
            assert await rt.life.run_next() is True
            db = rt.repository.connection
            assert db.execute("SELECT COUNT(*) FROM yy_desires").fetchone()[0] == 0
            assert db.execute("SELECT COUNT(*) FROM yy_speeches").fetchone()[0] == 0
            opp_empty = db.execute(
                "SELECT outcome FROM yy_interest_opportunities ORDER BY created_at DESC LIMIT 1"
            ).fetchone()
            assert opp_empty["outcome"] == "empty"

            bad_payloads = [
                (
                    lambda: harness.http.push_tool_call(
                        call_id="t1", name="web_search", arguments={"query": "x"}
                    ),
                    "MVP0_TOOL_PROPOSAL_DENIED",
                ),
                (
                    lambda: harness.http.push_json(
                        {
                            "decision": "new",
                            "thought": "幻觉想法",
                            "basis": "不存在的引用",
                            "support_evidence_ids": ["non-existent-ev"],
                        }
                    ),
                    "INVALID_MODEL_OUTPUT",
                ),
                (
                    lambda: harness.http.push_json(
                        {
                            "decision": "continue",
                            "desire_id": "missing-desire-id",
                            "note": "强行接续不存在的念头",
                            "support_evidence_ids": [ev_ok["id"]],
                        }
                    ),
                    "INVALID_MODEL_OUTPUT",
                ),
            ]
            for push_bad, expected_code in bad_payloads:
                harness.clock.advance(IDLE_DISCOVERY_INTERVAL_MS + 1000, rt)
                push_bad()
                assert rt.life.schedule_exploration() is True
                with pytest.raises(StoreError, match=expected_code):
                    await rt.life.run_next()
                latest_opp = db.execute(
                    "SELECT outcome,reason_code FROM yy_interest_opportunities ORDER BY updated_at DESC LIMIT 1"
                ).fetchone()
                assert latest_opp[:] == ("failed", expected_code)
            assert db.execute("SELECT COUNT(*) FROM yy_desires").fetchone()[0] == 0

            harness.clock.advance(IDLE_DISCOVERY_INTERVAL_MS + 1000, rt)
            assert rt.life.schedule_exploration() is True
            before_calls = len(harness.http.requests)
            await rt.evidence.tombstone(
                command_id="del-before-run",
                evidence_id=ev_ok["id"],
                scope=scope,
                expected_revision=1,
            )
            cancelled_opp = db.execute(
                "SELECT outcome,reason_code FROM yy_interest_opportunities WHERE anchor_evidence_id=? ORDER BY updated_at DESC LIMIT 1",
                (ev_ok["id"],),
            ).fetchone()
            assert cancelled_opp[:] == ("cancelled", "SOURCE_DELETED")
            assert await rt.life.run_next() is False
            assert len(harness.http.requests) == before_calls
        finally:
            await harness.close()

    asyncio.run(run())


def test_stage_a_continue_existing_interest_scope_rotation_tombstone_and_reset(tmp_path):
    fixture = load_fixture()

    async def run():
        harness = ReplayHarness(tmp_path / "continue_and_rotation", fixture)
        await harness.start(memory_enabled=True, autonomous_interest_v1_enabled=True, unlimited=True)
        try:
            rt = harness.runtime
            scope = rt.release_profile.owned_scope
            _seed_evidence(
                rt,
                evidence_id="ev-g1",
                scope=scope,
                text="群里聊到老街铜印章的刻法",
            )
            ev_int = _seed_evidence(
                rt,
                evidence_id="ev-internal",
                scope="internal/yingying",
                text="内部笔记：自己想起以前见过的一枚方印",
            )

            harness.http.push_json(
                {
                    "decision": "new",
                    "thought": "为什么那枚方印的边框比正文深一些",
                    "basis": "内部笔记里记下的方印印象",
                    "support_evidence_ids": [ev_int["id"]],
                }
            )
            harness.http.push_json({"action": "later", "query": "", "next_review_at": None, "source": "web"})
            assert rt.life.schedule_exploration() is True
            assert await rt.life.run_next() is True  # runs life_opportunity on ev_int
            assert await rt.life.run_next() is True  # runs mind_review (priority 40) on ev_int desire
            internal_prompt = json.dumps(harness.http.requests[-2], ensure_ascii=False)
            assert "内部笔记" in internal_prompt
            assert "老街铜印章" not in internal_prompt

            harness.clock.advance(IDLE_DISCOVERY_INTERVAL_MS + 1000, rt)
            harness.http.push_json(
                {
                    "decision": "new",
                    "thought": "老街铜印章一般怎么留存底样？",
                    "basis": "群里聊到铜印章的刻法",
                    "support_evidence_ids": ["ev-g1"],
                    "question": "刻章师傅会留拓片吗？",
                }
            )
            harness.http.push_json({"action": "later", "query": "", "next_review_at": None, "source": "web"})
            assert rt.life.schedule_exploration() is True
            assert await rt.life.run_next() is True  # runs life_opportunity on group
            assert await rt.life.run_next() is True  # runs mind_review (priority 40) on group desire
            group_prompt = json.dumps(harness.http.requests[-2], ensure_ascii=False)
            assert "老街铜印章" in group_prompt
            assert "内部笔记" not in group_prompt

            db = rt.repository.connection
            desire_g1 = db.execute(
                "SELECT * FROM yy_desires WHERE scope=?", (scope,)
            ).fetchone()
            assert desire_g1 is not None

            harness.clock.advance(IDLE_DISCOVERY_INTERVAL_MS + 1000, rt)
            ev_g2 = _seed_evidence(
                rt,
                evidence_id="ev-g2",
                scope=scope,
                text="群友发来一张老师傅保留拓片小册的照片说明",
            )
            assert rt.life.schedule_exploration() is True
            harness.http.push_json(
                {
                    "decision": "continue",
                    "desire_id": desire_g1["id"],
                    "note": "看到老师傅保留拓片小册的说法，对底样保存有了新线索",
                    "support_evidence_ids": [ev_g2["id"]],
                    "question": "拓片小册是按年份还是按客名排的？",
                }
            )
            assert await rt.life.run_next() is True

            all_group_desires = db.execute(
                "SELECT * FROM yy_desires WHERE scope=?", (scope,)
            ).fetchall()
            assert len(all_group_desires) == 1
            updated_desire = all_group_desires[0]
            assert updated_desire["id"] == desire_g1["id"]
            assert updated_desire["revision"] > desire_g1["revision"]
            cond_vals = json.loads(updated_desire["conditions_json"])["values"]
            assert "拓片小册" in cond_vals["latest_note"]
            assert cond_vals["question"] == "拓片小册是按年份还是按客名排的？"

            revisits = db.execute(
                "SELECT * FROM yy_interest_revisits WHERE desire_id=? ORDER BY created_at ASC",
                (desire_g1["id"],),
            ).fetchall()
            assert [r["action_kind"] for r in revisits] == ["created", "continued"]
            assert all(r["status"] == "active" for r in revisits)

            await rt.evidence.tombstone(
                command_id="del-g2",
                evidence_id=ev_g2["id"],
                scope=scope,
                expected_revision=1,
            )
            revisits_after_del = db.execute(
                "SELECT action_kind,status FROM yy_interest_revisits WHERE desire_id=? ORDER BY created_at ASC",
                (desire_g1["id"],),
            ).fetchall()
            assert [tuple(r) for r in revisits_after_del] == [
                ("created", "active"),
                ("continued", "source_invalidated"),
            ]

            max_seq = db.execute("SELECT COALESCE(max(ingest_seq),0) FROM yy_evidence").fetchone()[0]
            memory_reset(
                rt.repository,
                command_id="reset-stage-a",
                cutoff_seq=max_seq,
                now=rt.clock() + 100,
            )
            assert db.execute(
                "SELECT COUNT(*) FROM yy_interest_revisits WHERE status='active'"
            ).fetchone()[0] == 0
            harness.clock.advance(IDLE_DISCOVERY_INTERVAL_MS + 1000, rt)
            assert rt.life.schedule_exploration() is False
        finally:
            await harness.close()

    asyncio.run(run())
