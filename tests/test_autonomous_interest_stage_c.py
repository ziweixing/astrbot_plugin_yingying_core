"""Offline contract & replay tests for Stage C: preference synthesis, revision, scoping, and invalidation."""

import asyncio
import json
from pathlib import Path
import shutil
import subprocess

import pytest

from astrbot_plugin_yingying_core.activity_view import read_activity
from astrbot_plugin_yingying_core.autonomous_interest import (
    IDLE_DISCOVERY_INTERVAL_MS,
    evaluate_preference_support,
    record_interest_revisit,
    revise_interest_preference,
    upsert_interest_preference,
)
from astrbot_plugin_yingying_core.context import ContextRequest
from astrbot_plugin_yingying_core.contracts import Actor, EvidenceRef
from astrbot_plugin_yingying_core.delivery import SpeechRequest
from astrbot_plugin_yingying_core.memory_reset import reset as memory_reset
from astrbot_plugin_yingying_core.mind import DesireProposal, MindSignal
from astrbot_plugin_yingying_core.store import Repository, StoreError
from baseline_replay import ReplayHarness, load_fixture, make_official_event
from test_autonomous_interest_stage_a import _seed_evidence, _seed_work_with_evidence


def test_stage_c_migration_050_and_repeated_same_source_never_promotes_to_active(tmp_path):
    # 1. Migration 049 -> 050 clean upgrade
    migrations_dir = Path(__file__).resolve().parent.parent / "migrations"
    all_sql = sorted(migrations_dir.glob("*.sql"))
    assert len(all_sql) == 70
    pre_050 = tmp_path / "pre_050"
    pre_050.mkdir()
    for sql_file in all_sql[:49]:
        (pre_050 / sql_file.name).write_text(sql_file.read_text(encoding="utf-8"), encoding="utf-8")

    repo = Repository(tmp_path / "upgrade50.db")
    try:
        repo.migrate(now_ms=1000, directory=pre_050)
        before_tables = {
            r[0]
            for r in repo.connection.execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
            ).fetchall()
        }
        assert "yy_interest_preferences" not in before_tables
        repo.migrate(now_ms=2000, directory=migrations_dir)
        after_tables = {
            r[0]
            for r in repo.connection.execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
            ).fetchall()
        }
        assert {
            "yy_interest_preferences",
            "yy_interest_preference_supports",
            "yy_interest_preference_history",
            "yy_speech_preferences",
        } <= after_tables
        assert repo.connection.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
        assert repo.connection.execute("PRAGMA foreign_key_check").fetchall() == []
    finally:
        repo.close()

    # Repeated real material and its summary count as one origin source.
    fixture = load_fixture()

    async def run():
        harness = ReplayHarness(tmp_path / "same_source_repeat", fixture)
        rt, _ = await harness.start(
            memory_enabled=True, autonomous_interest_v1_enabled=True, unlimited=True
        )
        try:
            scope = rt.release_profile.owned_scope
            ev_orig = _seed_evidence(
                rt,
                evidence_id="ev-orig-ledger",
                scope=scope,
                text="旧账册末页印着两枚不一样的契约红印",
            )
            ev_copy = _seed_evidence(
                rt,
                evidence_id="ev-copy-ledger",
                scope=scope,
                text="  旧账册末页印着  两枚不一样的契约红印 ",
            )
            ev_summary = _seed_evidence(
                rt,
                evidence_id="ev-sum-ledger",
                scope=scope,
                kind="tool_result",
                text=json.dumps(
                    {
                        "summary_of": ev_orig["id"],
                        "text": "摘要：旧账册红印的对照记录",
                    },
                    ensure_ascii=False,
                ),
            )
            desire_id = rt.mind.propose(
                MindSignal(
                    command_id="seed-pref-repeat",
                    scope=scope,
                    evidence_refs=(EvidenceRef(id=ev_orig["id"], revision=1),),
                    proposals=(
                        DesireProposal(
                            topic_key="契约红印真伪",
                            text="想核对两枚不一样的契约红印",
                        ),
                    ),
                )
            )[0]["id"]
            now = rt.clock()
            rev_ids = []
            with rt.repository.transaction() as conn:
                for idx, (eid, kind, act) in enumerate(
                    [
                        (ev_orig["id"], "new_material", "created"),
                        (ev_copy["id"], "idle_revisit", "continued"),
                        (ev_summary["id"], "idle_revisit", "continued"),
                    ],
                    start=1,
                ):
                    rev_ids.append(
                        record_interest_revisit(
                            conn,
                            desire_id=desire_id,
                            scope=scope,
                            opportunity_id=None,
                            trigger_kind=kind,
                            action_kind=act,
                            dedup_key=f"same-origin-rev:{idx}",
                            note="同一份原文与摘要重喂",
                            question="两枚红印是怎么来的？",
                            support_refs=(EvidenceRef(id=eid, revision=1),),
                            now_ms=now + idx * 1000,
                        )
                    )
            assert rt.life.schedule_preference_synthesis(scope=scope, desire_id=desire_id)
            harness.http.push_json(
                {
                    "decision": "upsert",
                    "topic_key": "契约红印关注",
                    "statement": "每次看到契约印章都会仔细比对",
                    "status": "active",
                    "support_revisit_ids": rev_ids,
                    "reason": "看起来多次遇到",
                }
            )
            assert await rt.life.run_next() is True

            db = rt.repository.connection
            pref = db.execute(
                "SELECT * FROM yy_interest_preferences WHERE scope=?", (scope,)
            ).fetchone()
            assert pref is not None
            assert pref["status"] == "forming"  # Programmatically clamped: repeated same origin cannot promote!
            assert pref["reason_code"] == "BELOW_PROMOTION_THRESHOLD"
            assert pref["distinct_choices"] == 3
            assert pref["distinct_sources"] == 1

            # Old work-only revisits are excluded and mixed revisits keep their real evidence.
            desire_w = rt.mind.propose(
                MindSignal(
                    command_id="seed-work-repeat",
                    scope=scope,
                    evidence_refs=(EvidenceRef(id=ev_orig["id"], revision=1),),
                    proposals=(DesireProposal(topic_key="红印短篇修订", text="继续打磨《红印》"),),
                )
            )[0]["id"]
            _seed_work_with_evidence(
                rt,
                scope=scope,
                desire_id=desire_w,
                work_id="work-red-seal",
                evidence_id="ev-work-v1",
                title="《红印》",
                body="故事初稿。",
            )
            ev_w2 = _seed_evidence(
                rt,
                evidence_id="ev-work-v2",
                scope=scope,
                text="《红印》修订版内容不同但同属一部作品",
                kind="tool_result",
                actor_id="internal:yingying",
            )
            with rt.repository.transaction() as conn:
                conn.execute(
                    "INSERT INTO yy_tasks("
                    "id,revision,created_at,updated_at,origin,origin_id,scope,goal,"
                    "spec_json,spec_digest,state,priority,deadline_at"
                    ") VALUES('task:work-v2',1,?,?,'desire',?,?,?,'{}','d2','succeeded',40,?)",
                    (now, now, scope, desire_w, "改稿", now + 86400000),
                )
                conn.execute(
                    "INSERT INTO yy_work_versions("
                    "work_id,version,task_id,evidence_id,scope,created_at,title,body,progress,next_intent"
                    ") VALUES('work-red-seal',2,'task:work-v2','ev-work-v2',?,?, '《红印》','修订正文','二稿','收尾')",
                    (scope, now + 5000),
                )
                rw1 = record_interest_revisit(
                    conn,
                    desire_id=desire_w,
                    scope=scope,
                    opportunity_id=None,
                    trigger_kind="idle_revisit",
                    action_kind="created",
                    dedup_key="work-same-1",
                    note="初稿回看",
                    question="主角为什么沉默？",
                    support_refs=(EvidenceRef(id="ev-work-v1", revision=1),),
                    now_ms=now + 1000,
                )
                rw2 = record_interest_revisit(
                    conn,
                    desire_id=desire_w,
                    scope=scope,
                    opportunity_id=None,
                    trigger_kind="idle_revisit",
                    action_kind="continued",
                    dedup_key="work-mixed-with-ledger",
                    note="核对修订时引用的红印来历",
                    question="两枚红印是怎么来的？",
                    support_refs=(
                        EvidenceRef(id=ev_w2["id"], revision=1),
                        EvidenceRef(id=ev_orig["id"], revision=1),
                    ),
                    now_ms=now + 86401000,
                )
                support = evaluate_preference_support(
                    conn, scope=scope, revisit_ids=[rw1, rw2], cutoff=0, payloads=rt.payloads
                )
                assert support["valid_revisit_ids"] == [rw2]
                assert [(rid, eid) for rid, eid, *_ in support["support_rows"]] == [
                    (rw2, ev_orig["id"])
                ]
                assert support["eligible_for_active"] is False
            harness.clock.advance(86402000, rt)
            assert rt.life.schedule_preference_synthesis(scope=scope, desire_id=desire_w)
            harness.http.push_json(
                {
                    "decision": "upsert",
                    "topic_key": "核对红印来历",
                    "statement": "会留意账册红印的来历",
                    "status": "active",
                    "support_revisit_ids": [rw2],
                    "reason": "想核对红印来历",
                }
            )
            assert await rt.life.run_next() is True

            prompt = json.loads(harness.http.requests[-1]["messages"][-1]["content"])
            assert [item["revisit_id"] for item in prompt["revisits"]] == [rw2]
            assert prompt["revisits"][0]["source_evidence_ids"] == [ev_orig["id"]]
            call_sources = db.execute(
                "SELECT l.evidence_id FROM yy_evidence_links l "
                "JOIN yy_model_calls c ON c.id=l.owner_id AND l.owner_kind='model_call' "
                "JOIN yy_jobs j ON j.id=c.root_task_id "
                "WHERE j.kind='life_preference' AND j.payload_ref=?",
                (desire_w,),
            ).fetchall()
            assert [row["evidence_id"] for row in call_sources] == [ev_orig["id"]]
            pref_w = db.execute(
                "SELECT * FROM yy_interest_preferences WHERE scope=? AND topic_key=?",
                (scope, "核对红印来历"),
            ).fetchone()
            assert pref_w["status"] == "forming"
            assert pref_w["distinct_choices"] == 1
            assert pref_w["distinct_sources"] == 1
            assert pref_w["distinct_days"] == 1

            # Same-day forming preference NEVER injects into Persona cards!
            actor = Actor(
                platform_instance="official", account_id="u-1", kind="member"
            )
            pkt = rt.context.build(
                ContextRequest(
                    purpose="chat",
                    scope=scope,
                    actor=actor,
                    topic="契约红印",
                    input_cap=4500,
                    persona_version=rt.current_persona().version,
                    system_prompt=rt.current_persona().text,
                    state_revision=0,
                    current_message={"role": "user", "content": "说说契约红印"},
                ),
                include_preferences=True,
            )
            assert not pkt.preference_refs
            assert "长期偏好" not in json.dumps(pkt.messages, ensure_ascii=False)
        finally:
            await harness.close()

    asyncio.run(run())


def test_stage_c_multi_opportunity_promotion_scoped_cards_and_discovery_serendipity(tmp_path):
    fixture = load_fixture()

    async def run():
        harness = ReplayHarness(tmp_path / "promote_and_inject", fixture)
        rt, plugin = await harness.start(
            memory_enabled=True,
            autonomous_interest_v1_enabled=True,
            unlimited=True,
        )
        try:
            scope = rt.release_profile.owned_scope
            ev_a = _seed_evidence(
                rt,
                evidence_id="ev-pref-src-a",
                scope=scope,
                text="巷口老铺的木牌账本写着手工对账办法",
            )
            ev_serendipity = _seed_evidence(
                rt,
                evidence_id="ev-serendipity-older",
                scope=scope,
                text="无关偶遇材料：初夏晚风与旧收音机广播",
                occurred_at=rt.clock() - 10_000,
            )
            assert rt.life.schedule_exploration() is True
            harness.http.push_json(
                {
                    "decision": "new",
                    "thought": "想留意人们怎么靠小物件建立信任",
                    "basis": "老铺木牌账本的对账方式很有意思",
                    "support_evidence_ids": [ev_a["id"]],
                    "question": "木牌对账是怎么避免争执的？",
                }
            )
            assert await rt.life.run_next() is True  # runs life_opportunity (#1 revisit)

            desire_id = rt.repository.connection.execute(
                "SELECT id FROM yy_desires WHERE scope=?", (scope,)
            ).fetchone()[0]
            # Wait 6h and seed a second genuinely distinct source
            harness.clock.advance(IDLE_DISCOVERY_INTERVAL_MS + 1000, rt)
            ev_b = _seed_evidence(
                rt,
                evidence_id="ev-pref-src-b",
                scope=scope,
                text="港口老船长用双色绳结记每天货物交接",
            )
            # Clear pending mind_review so life_opportunity runs right next, or drain mind_review first
            harness.http.push_json(
                {
                    "willingness": "park",
                    "action": "later",
                    "wait_reason": "parked_by_choice",
                    "source": "",
                    "query": "",
                }
            )
            assert await rt.life.run_next() is True  # runs mind_review on desire

            assert rt.life.schedule_exploration() is True
            harness.http.push_json(
                {
                    "decision": "continue",
                    "desire_id": desire_id,
                    "note": "双色绳结和木牌账本都是用实物凭据建立信任",
                    "support_evidence_ids": [ev_b["id"]],
                    "question": "人们在不同行当里还常用什么实物凭据？",
                }
            )
            assert await rt.life.run_next() is True  # runs life_opportunity (#2 revisit + schedules life_preference)

            # Now life.run_next executes queued life_preference job
            rev_rows = rt.repository.connection.execute(
                "SELECT id FROM yy_interest_revisits WHERE desire_id=? ORDER BY created_at",
                (desire_id,),
            ).fetchall()
            rev_ids = [r["id"] for r in rev_rows]
            assert len(rev_ids) == 2

            # continue_interest queued mind_review (prio 40) ahead of life_preference (prio 65)
            harness.http.push_json(
                {
                    "willingness": "park",
                    "action": "later",
                    "wait_reason": "parked_by_choice",
                    "source": "",
                    "query": "",
                }
            )
            harness.http.push_json(
                {
                    "decision": "upsert",
                    "topic_key": "实物凭据与信任",
                    "statement": "碰到旧契约、木牌或实物凭据时，盈盈常会留意人们怎样建立信任",
                    "status": "active",
                    "support_revisit_ids": rev_ids,
                    "reason": "跨越木牌账本与双色绳结两次不同主动选择",
                }
            )
            assert await rt.life.run_next() is True  # runs mind_review
            assert await rt.life.run_next() is True  # runs life_preference

            db = rt.repository.connection
            pref = db.execute(
                "SELECT * FROM yy_interest_preferences WHERE scope=?", (scope,)
            ).fetchone()
            assert pref is not None
            assert pref["status"] == "active"
            assert pref["revision"] == 1
            assert pref["distinct_choices"] == 2
            assert pref["distinct_sources"] == 2

            # 1) Same-scope chat with matching topic injects scoped preference card and pins yy_speech_preferences
            harness.http.push_text("哈哈，听到这种旧凭据我就挺好奇大家是怎么核对信任的")
            await plugin.ingress_event(
                make_official_event(
                    "chat-pref-1",
                    harness.event_sends,
                    client=harness.official_client,
                    text="今天在整理家里旧契约和木牌凭据，好有意思",
                    actor="member-pref",
                    directed=True,
                    clock=harness.clock,
                )
            )
            await harness.drain()
            chat_wire = json.dumps(harness.http.requests[-1], ensure_ascii=False)
            assert "长期偏好（有来由且可随新经历修订，不是固定规则）" in chat_wire
            assert "人们怎样建立信任" in chat_wire

            sp_pref = db.execute(
                "SELECT sp.* FROM yy_speech_preferences sp JOIN yy_speeches s ON s.id=sp.speech_id WHERE s.scope=?",
                (scope,),
            ).fetchone()
            assert sp_pref is not None
            assert sp_pref["preference_id"] == pref["id"]
            assert sp_pref["preference_revision"] == 1
            await rt.send_next()

            # 2) Cross-scope isolation: different group/private/internal NEVER sees this group's preference!
            for foreign_scope, acct in [
                ("official/app-123/group/other-group", "member-pref"),
                ("official/app-123/private/member-pref", "member-pref"),
                ("internal/yingying", "yingying"),
            ]:
                actor = Actor(
                    platform_instance="internal" if foreign_scope == "internal/yingying" else "official",
                    account_id=acct,
                    kind="service" if foreign_scope == "internal/yingying" else "member",
                )
                foreign_pkt = rt.context.build(
                    ContextRequest(
                        purpose="chat",
                        scope=foreign_scope,
                        actor=actor,
                        topic="旧契约与木牌凭据",
                        input_cap=4500,
                        persona_version=rt.current_persona().version,
                        system_prompt=rt.current_persona().text,
                        state_revision=0,
                        current_message={"role": "user", "content": "旧契约与木牌凭据"},
                    ),
                    include_preferences=True,
                )
                assert not foreign_pkt.preference_refs
                assert "长期偏好" not in json.dumps(foreign_pkt.messages, ensure_ascii=False)

            # 3) Discovery still offers preferences lightly AND retains serendipity material!
            harness.clock.advance(IDLE_DISCOVERY_INTERVAL_MS + 1000, rt)
            assert rt.life.schedule_exploration() is True
            harness.http.push_json({"decision": "none"})
            assert await rt.life.run_next() is True
            disc_wire = harness.http.requests[-1]["messages"][1]["content"]
            assert '"preferences"' in disc_wire
            assert "实物凭据" in disc_wire
            assert "初夏晚风与旧收音机广播" in disc_wire
        finally:
            await harness.close()

    asyncio.run(run())


def test_stage_c_multi_day_question_promotion_revision_pause_retire_and_stale_speech(tmp_path):
    fixture = load_fixture()

    async def run():
        harness = ReplayHarness(tmp_path / "multi_day_and_stale", fixture)
        rt, _ = await harness.start(
            memory_enabled=True, autonomous_interest_v1_enabled=True, unlimited=True
        )
        try:
            scope = rt.release_profile.owned_scope
            ev_one = _seed_evidence(
                rt,
                evidence_id="ev-precious-single",
                scope=scope,
                text="一本泛黄的旧气象观测日志",
            )
            desire_id = rt.mind.propose(
                MindSignal(
                    command_id="seed-precious",
                    scope=scope,
                    evidence_refs=(EvidenceRef(id=ev_one["id"], revision=1),),
                    proposals=(DesireProposal(topic_key="旧气象日志", text="想细读这本旧气象日志"),),
                )
            )[0]["id"]
            day1_ms = rt.clock()
            day2_ms = day1_ms + 24 * 3_600_000
            with rt.repository.transaction() as conn:
                r1 = record_interest_revisit(
                    conn,
                    desire_id=desire_id,
                    scope=scope,
                    opportunity_id=None,
                    trigger_kind="idle_revisit",
                    action_kind="created",
                    dedup_key="multiday-r1",
                    note="第一天看风向记录",
                    question="为什么五月风向记录格外密？",
                    support_refs=(EvidenceRef(id=ev_one["id"], revision=1),),
                    now_ms=day1_ms,
                )
                r2 = record_interest_revisit(
                    conn,
                    desire_id=desire_id,
                    scope=scope,
                    opportunity_id=None,
                    trigger_kind="task_result",
                    action_kind="continued",
                    dedup_key="multiday-r2",
                    note="隔天从气压变化重新翻读",
                    question="气压突变前记录员标注了什么？",
                    support_refs=(EvidenceRef(id=ev_one["id"], revision=1),),
                    now_ms=day2_ms,
                )
                created = upsert_interest_preference(
                    conn,
                    scope=scope,
                    desire_id=desire_id,
                    topic_key="旧日志风向气压线索",
                    statement="遇到旧观测日志时常会对比风向与气压标注",
                    requested_status="active",
                    revisit_ids=[r1, r2],
                    reason_code="MULTI_DAY_ANGLE_PROMOTION",
                    now_ms=day2_ms,
                    cutoff=0,
                    payloads=rt.payloads,
                )
            assert created["status"] == "active"
            assert created["distinct_sources"] == 1
            assert created["distinct_days"] == 2

            # Pin speech to preference revision=1, then revise -> revision=2 and verify send blocks with PREFERENCE_STALE
            pref_ref = EvidenceRef(id=created["id"], revision=created["revision"])
            speech = rt.delivery.enqueue(
                SpeechRequest(
                    command_id="speech-pinned-pref",
                    scope=scope,
                    cause_id="cause-pinned-pref",
                    purpose="direct",
                    text="说到旧气象日志我也挺爱看对照标注的",
                    expected_conversation_revision=0,
                    expires_at=day2_ms + 3_600_000,
                    evidence_refs=(EvidenceRef(id=ev_one["id"], revision=1),),
                    preference_refs=(pref_ref,),
                )
            )
            rt.release_speeches.add(speech["id"])

            with rt.repository.transaction() as conn:
                revised = revise_interest_preference(
                    conn,
                    preference_id=created["id"],
                    scope=scope,
                    expected_revision=created["revision"],
                    status="paused",
                    statement="最近暂缓留意气象日志对比，先看看别的",
                    revisit_ids=None,
                    reason_code="TASTE_PAUSED",
                    now_ms=day2_ms + 1000,
                    cutoff=0,
                    payloads=rt.payloads,
                )
            assert revised["status"] == "paused"
            assert revised["revision"] == 2

            # Direct validate_claim fails with PREFERENCE_STALE and send_next settles as failed (not sent)
            outcome = await rt.send_next()
            assert outcome is not None
            assert outcome["state"] == "failed"
            assert len(harness.event_sends) == 0

            with rt.repository.transaction() as conn:
                retired = revise_interest_preference(
                    conn,
                    preference_id=created["id"],
                    scope=scope,
                    expected_revision=revised["revision"],
                    status="retired",
                    statement="",
                    revisit_ids=None,
                    reason_code="PREFERENCE_OUTGROWN",
                    now_ms=day2_ms + 2000,
                    cutoff=0,
                    payloads=rt.payloads,
                )
            assert retired["status"] == "retired"
            assert retired["revision"] == 3
            hist_rows = rt.repository.connection.execute(
                "SELECT revision,from_status,to_status,reason_code FROM yy_interest_preference_history WHERE preference_id=? ORDER BY revision",
                (created["id"],),
            ).fetchall()
            assert [tuple(r) for r in hist_rows] == [
                (1, None, "active", "MULTI_DAY_ANGLE_PROMOTION"),
                (2, "active", "paused", "TASTE_PAUSED"),
                (3, "paused", "retired", "PREFERENCE_OUTGROWN"),
            ]
        finally:
            await harness.close()

    asyncio.run(run())


def test_stage_c_tombstone_demotes_or_invalidates_memory_reset_and_activity_view(tmp_path):
    fixture = load_fixture()

    async def run():
        harness = ReplayHarness(tmp_path / "tombstone_reset_c", fixture)
        rt, _ = await harness.start(
            memory_enabled=True, autonomous_interest_v1_enabled=True, unlimited=True
        )
        harness2 = None
        try:
            scope = rt.release_profile.owned_scope
            ev1 = _seed_evidence(rt, evidence_id="ev-c-1", scope=scope, text="材料甲：古桥石刻记")
            ev2 = _seed_evidence(rt, evidence_id="ev-c-2", scope=scope, text="材料乙：水文碑文对比")
            desire_id = rt.mind.propose(
                MindSignal(
                    command_id="seed-c-tomb",
                    scope=scope,
                    evidence_refs=(EvidenceRef(id=ev1["id"], revision=1),),
                    proposals=(DesireProposal(topic_key="石刻水文比较", text="比较石刻与水文记录"),),
                )
            )[0]["id"]
            now = rt.clock()
            with rt.repository.transaction() as conn:
                r1 = record_interest_revisit(
                    conn,
                    desire_id=desire_id,
                    scope=scope,
                    opportunity_id=None,
                    trigger_kind="new_material",
                    action_kind="created",
                    dedup_key="c-tomb-r1",
                    note="看了古桥石刻",
                    question="",
                    support_refs=(EvidenceRef(id=ev1["id"], revision=1),),
                    now_ms=now,
                )
                r2 = record_interest_revisit(
                    conn,
                    desire_id=desire_id,
                    scope=scope,
                    opportunity_id=None,
                    trigger_kind="idle_revisit",
                    action_kind="continued",
                    dedup_key="c-tomb-r2",
                    note="又看到水文碑文对比",
                    question="",
                    support_refs=(EvidenceRef(id=ev2["id"], revision=1),),
                    now_ms=now + 1000,
                )
                pref = upsert_interest_preference(
                    conn,
                    scope=scope,
                    desire_id=desire_id,
                    topic_key="古石刻与水文",
                    statement="遇到古桥石刻或水文碑文时总想前后对照",
                    requested_status="active",
                    revisit_ids=[r1, r2],
                    reason_code="TWO_SOURCES",
                    now_ms=now + 2000,
                    cutoff=0,
                    payloads=rt.payloads,
                )
            assert pref["status"] == "active"

            # Enqueue queued speech pinned to pref -> tombstoning ev1 demotes pref & stales speech!
            speech = rt.delivery.enqueue(
                SpeechRequest(
                    command_id="speech-pref-tomb",
                    scope=scope,
                    cause_id="cause-pref-tomb",
                    purpose="direct",
                    text="古石刻挺好看的",
                    expected_conversation_revision=0,
                    expires_at=now + 3_600_000,
                    evidence_refs=(EvidenceRef(id=ev1["id"], revision=1),),
                    preference_refs=(EvidenceRef(id=pref["id"], revision=1),),
                )
            )

            await rt.evidence.tombstone(
                command_id="tomb-ev1",
                evidence_id=ev1["id"],
                scope=scope,
                expected_revision=1,
            )
            db = rt.repository.connection
            demoted = db.execute(
                "SELECT * FROM yy_interest_preferences WHERE id=?", (pref["id"],)
            ).fetchone()
            assert demoted["status"] == "forming"
            assert demoted["reason_code"] == "SOURCE_LOSS_DEMOTED"
            assert demoted["distinct_sources"] == 1
            assert demoted["revision"] == 2
            sp_state = db.execute(
                "SELECT state FROM yy_speeches WHERE id=?", (speech["id"],)
            ).fetchone()[0]
            assert sp_state == "stale"

            # Tombstoning last remaining source -> source_invalidated & statement cleared
            await rt.evidence.tombstone(
                command_id="tomb-ev2",
                evidence_id=ev2["id"],
                scope=scope,
                expected_revision=1,
            )
            invalidated = db.execute(
                "SELECT * FROM yy_interest_preferences WHERE id=?", (pref["id"],)
            ).fetchone()
            assert invalidated["status"] == "source_invalidated"
            assert invalidated["statement"] == ""
            assert invalidated["revision"] == 3

            # Read-only ActivityView exposes preference counts, list, and history
            before_changes = db.total_changes
            act_ai = read_activity(rt)["autonomous_interest"]
            assert db.total_changes == before_changes
            assert act_ai["preference_counts"]["source_invalidated"] == 1
            assert any(p["id"] == pref["id"] for p in act_ai["preferences"])
            assert len(act_ai["preference_history"]) >= 3

            # Seed another preference + pending life_preference job and verify disable cleanup & memory_reset
            ev3 = _seed_evidence(rt, evidence_id="ev-c-3", scope=scope, text="材料丙：古钟铭文")
            d3 = rt.mind.propose(
                MindSignal(
                    command_id="seed-c-3",
                    scope=scope,
                    evidence_refs=(EvidenceRef(id=ev3["id"], revision=1),),
                    proposals=(DesireProposal(topic_key="古钟铭文", text="留意古钟铭文"),),
                )
            )[0]["id"]
            with rt.repository.transaction() as conn:
                r3 = record_interest_revisit(
                    conn,
                    desire_id=d3,
                    scope=scope,
                    opportunity_id=None,
                    trigger_kind="new_material",
                    action_kind="created",
                    dedup_key="c-reset-r3",
                    note="看了古钟铭文",
                    question="",
                    support_refs=(EvidenceRef(id=ev3["id"], revision=1),),
                    now_ms=rt.clock(),
                )
                pref3 = upsert_interest_preference(
                    conn,
                    scope=scope,
                    desire_id=d3,
                    topic_key="古钟兴趣",
                    statement="遇到古钟铭文时会停下来看看",
                    requested_status="forming",
                    revisit_ids=[r3],
                    reason_code="FORMING_ONE",
                    now_ms=rt.clock(),
                    cutoff=0,
                    payloads=rt.payloads,
                )
            assert rt.life.schedule_preference_synthesis(scope=scope, desire_id=d3, force=True) is True

            # Turning off switch & recovering cancels pending life_preference job
            saved_now = harness.clock.now_ms()
            await harness.close()
            harness2 = ReplayHarness(tmp_path / "tombstone_reset_c", fixture)
            harness2.clock.advance(max(1000, saved_now + 1000 - harness2.clock.now_ms()))
            rt2, _ = await harness2.start(memory_enabled=True, autonomous_interest_v1_enabled=False)
            assert (
                rt2.repository.connection.execute(
                    "SELECT state,reason_code FROM yy_jobs WHERE kind='life_preference' AND payload_ref=?",
                    (d3,),
                ).fetchone()[:]
                == ("cancelled", "AUTONOMOUS_INTEREST_DISABLED")
            )
            await harness2.close()
            harness2 = None

            repo = Repository(tmp_path / "tombstone_reset_c" / "runtime.db")
            try:
                cutoff = repo.connection.execute(
                    "SELECT COALESCE(MAX(ingest_seq),0) FROM yy_evidence"
                ).fetchone()[0]
                memory_reset(repo, command_id="reset-c", cutoff_seq=cutoff, now=rt2.clock() + 1000)
                p3_after = repo.connection.execute(
                    "SELECT status,statement,reason_code FROM yy_interest_preferences WHERE id=?",
                    (pref3["id"],),
                ).fetchone()
                assert tuple(p3_after) == ("source_invalidated", "", "MEMORY_RESET")
            finally:
                repo.close()
        finally:
            if harness2 is not None:
                await harness2.close()
            elif harness.plugin is not None:
                await harness.close()

    asyncio.run(run())


def test_stage_c_activity_view_and_ui_render_autonomous_interest(tmp_path):
    fixture = load_fixture()
    view_dir = Path(__file__).resolve().parent.parent / "views" / "盈盈面板"
    html_text = (view_dir / "index.html").read_text(encoding="utf-8")
    js_path = view_dir / "activity.js"
    for req_id in (
        "help-requests",
        "help-requests-empty",
        "result-returns",
        "result-returns-empty",
        "preferences",
        "preferences-empty",
        "preference-history",
        "preference-history-empty",
        "ai-badge",
        "ai-caption",
    ):
        assert f'id="{req_id}"' in html_text

    async def run():
        harness = ReplayHarness(tmp_path / "stage_c_activity_ui", fixture)
        rt, _ = await harness.start(
            memory_enabled=True,
            autonomous_interest_v1_enabled=True,
            autonomous_interest_help_scope="official/app-123/private/u-helper",
            unlimited=True,
        )
        try:
            scope = rt.release_profile.owned_scope
            now = rt.clock()
            ev1 = _seed_evidence(
                rt,
                evidence_id="ev-ui-1",
                scope=scope,
                text="第一篇宋瓷开片釉色工艺笔记",
                occurred_at=now - 2 * 86_400_000,
            )
            ev2 = _seed_evidence(
                rt,
                evidence_id="ev-ui-2",
                scope=scope,
                text="第二篇哥窑冰裂纹烧制记录",
                occurred_at=now - 10_000,
            )
            desire_id = rt.mind.propose(
                MindSignal(
                    command_id="seed-ui-desire",
                    scope=scope,
                    evidence_refs=(EvidenceRef(id=ev1["id"], revision=1),),
                    proposals=(
                        DesireProposal(
                            topic_key="宋瓷开片纹理",
                            text="想了解哥窑开片釉色与温度控制的关系",
                        ),
                    ),
                )
            )[0]["id"]
            with rt.repository.transaction() as conn:
                conn.execute(
                    "INSERT INTO yy_interest_help_requests VALUES("
                    "'hr-ui-1',?,?,?,'gap-ui','dedup-ui','question',"
                    "'你手头有哥窑开片温控曲线图吗？','web','answered',NULL,?,'曲线按 1280 度缓冷控裂纹',1,?,?)",
                    (desire_id, scope, "official/app-123/private/u-helper", ev2["id"], now - 5000, now - 4000),
                )
                conn.execute(
                    "INSERT INTO yy_interest_result_returns VALUES("
                    "'rr-ui-1',?,?,NULL,?,'hr-ui-1','dedup-rr-ui',"
                    "'读完了哥窑开片温控实验记录','暂觉得缓冷比釉厚更能拉开金丝铁线层次。','question_changed',"
                    "'想对比景德镇仿哥窑现代配方',NULL,'active',?)",
                    (desire_id, scope, ev2["id"], now - 3000),
                )
                r1 = record_interest_revisit(
                    conn,
                    desire_id=desire_id,
                    scope=scope,
                    opportunity_id=None,
                    trigger_kind="idle_revisit",
                    action_kind="created",
                    dedup_key="ui-r1",
                    note="首次翻看宋瓷釉色工艺笔记",
                    question="开片如何受温度影响",
                    support_refs=(EvidenceRef(id=ev1["id"], revision=1),),
                    now_ms=now - 2000,
                )
                pref = upsert_interest_preference(
                    conn,
                    scope=scope,
                    desire_id=desire_id,
                    topic_key="宋瓷釉色考据",
                    statement="看到宋瓷开片记录时初步产生兴趣",
                    requested_status="forming",
                    revisit_ids=[r1],
                    reason_code="INITIAL_FORMING",
                    now_ms=now - 1500,
                    cutoff=0,
                    payloads=rt.payloads,
                )
                r2 = record_interest_revisit(
                    conn,
                    desire_id=desire_id,
                    scope=scope,
                    opportunity_id=None,
                    trigger_kind="user_reply",
                    action_kind="continued",
                    dedup_key="ui-r2",
                    note="结合哥窑缓冷曲线重新理解开片工艺",
                    question="想对比现代仿哥窑配方",
                    support_refs=(EvidenceRef(id=ev2["id"], revision=1),),
                    now_ms=now - 1000,
                )
                upsert_interest_preference(
                    conn,
                    scope=scope,
                    desire_id=desire_id,
                    topic_key="宋瓷釉色考据",
                    statement="会持续留意陶瓷开片、釉色变化与窑温工艺细节",
                    requested_status="active",
                    revisit_ids=[r1, r2],
                    reason_code="MULTI_SOURCE_PROMOTED",
                    now_ms=now - 500,
                    cutoff=0,
                    payloads=rt.payloads,
                )

            db = rt.repository.connection
            before_changes = db.total_changes
            act = read_activity(rt)
            assert db.total_changes == before_changes
            ai = act["autonomous_interest"]
            assert ai["recent_help_requests"][0]["question_text"] == "你手头有哥窑开片温控曲线图吗？"
            assert "1280 度缓冷" in ai["recent_help_requests"][0]["reply_summary"]
            assert ai["recent_result_returns"][0]["experience_summary"] == "读完了哥窑开片温控实验记录"
            pref_row = next(p for p in ai["preferences"] if p["id"] == pref["id"])
            assert [r["id"] for r in pref_row["support_revisits"]] == [r1, r2]
            hist_latest = next(
                h for h in ai["preference_history"] if h["preference_id"] == pref["id"] and h["to_status"] == "active"
            )
            assert hist_latest["topic_key"] == "宋瓷釉色考据"
            assert hist_latest["trigger_revisit_id"] == r2
            assert "哥窑缓冷曲线" in hist_latest["trigger_revisit_summary"]

            node_bin = shutil.which("node")
            assert node_bin is not None
            payload_json = json.dumps({"state": "ready", "activity": act}, ensure_ascii=False)
            smoke_script = f"""
const fs = require("fs");
const vm = require("vm");
const code = fs.readFileSync({json.dumps(str(js_path))}, "utf8");
const elements = new Map();
function makeEl(tag, id = "") {{
  const el = {{
    tagName: String(tag).toUpperCase(),
    id,
    className: "",
    textContent: "",
    value: "all",
    checked: false,
    disabled: false,
    hidden: false,
    open: false,
    style: {{}},
    dataset: {{}},
    children: [],
    append(...nodes) {{
      for (const n of nodes) {{
        this.children.push(typeof n === "string" ? makeText(n) : n);
      }}
    }},
    replaceChildren(...nodes) {{
      this.children = [];
      this.append(...nodes);
    }},
    addEventListener() {{}},
    focus() {{}},
    querySelectorAll(sel) {{
      const out = [];
      const walk = (n) => {{
        for (const c of n.children || []) {{
          if (sel === "details[open]" && c.tagName === "DETAILS" && c.open) out.push(c);
          walk(c);
        }}
      }};
      walk(this);
      return out;
    }},
    querySelector(sel) {{
      let found = null;
      const walk = (n) => {{
        for (const c of n.children || []) {{
          if (found) return;
          if (c.tagName === sel.toUpperCase()) {{ found = c; return; }}
          walk(c);
        }}
      }};
      walk(this);
      return found;
    }},
    closest() {{ return null; }},
    contains() {{ return false; }},
  }};
  if (id) elements.set(id, el);
  return el;
}}
function makeText(txt) {{
  return {{ tagName: "#TEXT", textContent: String(txt), children: [] }};
}}
function allText(el) {{
  if (!el) return "";
  let s = el.textContent || "";
  for (const c of el.children || []) s += " " + allText(c);
  return s.trim();
}}
for (const id of [
  "core-state", "exploration", "observed", "notice", "snapshot",
  "next-review", "review-detail", "waiting-reviews", "running-tasks",
  "origin", "task-caption", "tasks-empty", "tasks",
  "interests-empty", "interests", "opportunities-empty", "opportunities",
  "works-empty", "works", "auto", "refresh",
  "ai-caption", "ai-badge", "help-requests-empty", "help-requests",
  "result-returns-empty", "result-returns", "preferences-empty", "preferences",
  "preference-history-empty", "preference-history"
]) makeEl("div", id);
const doc = {{
  hidden: false,
  activeElement: null,
  getElementById: (id) => elements.get(id) || makeEl("div", id),
  createElement: (tag) => makeEl(tag),
  addEventListener() {{}},
}};
const sandbox = {{
  document: doc,
  window: {{
    AstrBotPluginView: {{
      ready: async () => {{}},
      apiGet: async () => ({payload_json}),
    }},
  }},
  Intl,
  setTimeout: () => 1,
  clearTimeout: () => {{}},
}};
sandbox.window.parent = {{}};
(async () => {{
  vm.runInNewContext(code, sandbox, {{ filename: "activity.js" }});
  await new Promise((r) => setTimeout(r, 20));
  const out = {{
    aiBadge: elements.get("ai-badge").textContent,
    helpText: allText(elements.get("help-requests")),
    helpEmptyHidden: elements.get("help-requests-empty").hidden,
    resultText: allText(elements.get("result-returns")),
    resultEmptyHidden: elements.get("result-returns-empty").hidden,
    prefText: allText(elements.get("preferences")),
    histText: allText(elements.get("preference-history")),
    histEmptyHidden: elements.get("preference-history-empty").hidden,
  }};
  console.log(JSON.stringify(out));
}})().catch((e) => {{ console.error(e); process.exit(1); }});
"""
            proc = subprocess.run(
                [node_bin, "-e", smoke_script],
                capture_output=True,
                encoding="utf-8",
                check=True,
            )
            rendered = json.loads(proc.stdout.strip())
            assert rendered["aiBadge"] == "自主兴趣已开启"
            assert rendered["helpEmptyHidden"] is True
            assert "你手头有哥窑开片温控曲线图吗？" in rendered["helpText"]
            assert "1280 度缓冷控裂纹" in rendered["helpText"]
            assert rendered["resultEmptyHidden"] is True
            assert "读完了哥窑开片温控实验记录" in rendered["resultText"]
            assert "缓冷比釉厚更能拉开金丝铁线层次" in rendered["resultText"]
            assert "会持续留意陶瓷开片、釉色变化与窑温工艺细节" in rendered["prefText"]
            assert rendered["histEmptyHidden"] is True
            assert "结合哥窑缓冷曲线重新理解开片工艺" in rendered["histText"]
            assert r2 in rendered["histText"]

            # Tombstoning ev1 (which supported v1/r1) must NOT misattribute v1 or SOURCE_LOSS_DEMOTED v3 to later revisit r2
            await rt.evidence.tombstone(
                command_id="tomb-ui-ev1",
                evidence_id=ev1["id"],
                scope=scope,
                expected_revision=1,
            )
            before_after_changes = db.total_changes
            act_after_ai = read_activity(rt)["autonomous_interest"]
            assert db.total_changes == before_after_changes
            hist_rows = {
                h["revision"]: h
                for h in act_after_ai["preference_history"]
                if h["preference_id"] == pref["id"]
            }
            assert hist_rows[1]["trigger_revisit_id"] is None
            assert hist_rows[1]["trigger_revisit_summary"] == ""
            assert hist_rows[2]["trigger_revisit_id"] == r2
            assert hist_rows[3]["reason_code"] == "SOURCE_LOSS_DEMOTED"
            assert hist_rows[3]["trigger_revisit_id"] is None
            assert hist_rows[3]["trigger_revisit_summary"] == ""
        finally:
            await harness.close()

    asyncio.run(run())
