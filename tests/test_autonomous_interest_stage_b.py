"""Offline contract & replay tests for Stage B: review, private help request/reply, result return, and capability wake."""

import asyncio
import json
from pathlib import Path
from types import SimpleNamespace

import pytest
from pydantic import ValidationError

from astrbot_plugin_yingying_core.activity_view import read_activity
from astrbot_plugin_yingying_core.adapters.native_kb import NativeKnowledge
from astrbot_plugin_yingying_core.autonomous_interest import (
    available_interest_capabilities,
    can_active_send_private,
    parse_stage_b_result_output,
    parse_stage_b_review_output,
)
from astrbot_plugin_yingying_core.contracts import EvidenceRef
from astrbot_plugin_yingying_core.memory_reset import reset as memory_reset
from astrbot_plugin_yingying_core.mind import DesireProposal, MindSignal
from astrbot_plugin_yingying_core.store import Repository, StoreError
from baseline_replay import ReplayHarness, load_fixture, make_official_event
from test_autonomous_interest_stage_a import _seed_evidence
from test_f3_native_kb import FakeKB
from test_m2_plugin_memory import profile as m2_profile
from test_settings_view import setup_view


class _FakeOneBotClient:
    def __init__(self, *, fail_active: bool = False):
        self.sends: list[tuple[str, str, list, str]] = []
        self.fail_active = fail_active

    async def send_private_msg(self, *, user_id, message, self_id):
        if self.fail_active:
            from aiocqhttp.exceptions import ApiNotAvailable

            raise ApiNotAvailable("offline")
        self.sends.append(("private", str(user_id), message, str(self_id)))
        return {"message_id": 9100 + len(self.sends)}


def _queue_review_job(runtime, *, desire_id: str, scope: str, key: str) -> None:
    runtime.life._queue_review(desire_id, scope, key)


def test_stage_b_profile_settings_validation_and_migration_049(tmp_path):
    owned = "official/app-123/group/group-456"
    # 1. Help scope requires QQ profile + memory_enabled + allowed private scope
    with pytest.raises(ValidationError, match="AUTONOMOUS_INTEREST_REQUIRES_MEMORY"):
        m2_profile(
            tmp_path,
            version="mvp0-plugin-qq-v1",
            owned_scope=owned,
            memory_enabled=False,
            memory_maintenance_limit=0,
            autonomous_interest_help_scope="official/app-123/private/user-1",
        )
    with pytest.raises(ValidationError, match="AUTONOMOUS_INTEREST_HELP_SCOPE_INVALID"):
        m2_profile(
            tmp_path,
            version="mvp0-plugin-qq-v1",
            owned_scope=owned,
            memory_enabled=True,
            memory_maintenance_limit=5,
            autonomous_interest_help_scope="official/app-123/group/group-456",
        )
    with pytest.raises(ValidationError, match="AUTONOMOUS_INTEREST_HELP_SCOPE_INVALID"):
        m2_profile(
            tmp_path,
            version="mvp0-plugin-qq-v1",
            owned_scope=owned,
            memory_enabled=True,
            memory_maintenance_limit=5,
            autonomous_interest_help_scope="official/other-app/private/user-1",
        )
    ok = m2_profile(
        tmp_path,
        version="mvp0-plugin-qq-v1",
        owned_scope=owned,
        memory_enabled=True,
        memory_maintenance_limit=5,
        autonomous_interest_v1_enabled=True,
        autonomous_interest_help_scope="official/app-123/private/user-1",
    )
    assert ok.allows_interest_help("official/app-123/private/user-1") is True
    assert ok.allows_interest_help("official/app-123/group/group-456") is False
    # Existing M4 proactive gate remains strictly unchanged
    assert ok.allows_proactive("official/app-123/private/user-1") is False

    # 2. Migration 048 -> 049 clean upgrade & integrity check
    migrations_dir = Path(__file__).resolve().parent.parent / "migrations"
    all_sql = sorted(migrations_dir.glob("*.sql"))
    assert len(all_sql) == 70
    pre_049 = tmp_path / "pre_049"
    pre_049.mkdir()
    for sql_file in all_sql[:48]:
        (pre_049 / sql_file.name).write_text(sql_file.read_text(encoding="utf-8"), encoding="utf-8")

    repo = Repository(tmp_path / "upgrade49.db")
    try:
        repo.migrate(now_ms=1000, directory=pre_049)
        before_tables = {
            r[0]
            for r in repo.connection.execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
            ).fetchall()
        }
        assert "yy_interest_help_requests" not in before_tables
        assert "yy_interest_result_returns" not in before_tables

        repo.migrate(now_ms=2000, directory=migrations_dir)
        after_tables = {
            r[0]
            for r in repo.connection.execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
            ).fetchall()
        }
        assert {"yy_interest_help_requests", "yy_interest_result_returns"} <= after_tables
        assert repo.connection.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
        assert repo.connection.execute("PRAGMA foreign_key_check").fetchall() == []
    finally:
        repo.close()

    # 3. SettingsView save/normalize & memory cascade
    profile_path = tmp_path / "profile.json"
    old_doc = json.loads(
        m2_profile(
            tmp_path,
            version="mvp0-plugin-qq-v1",
            owned_scope=owned,
            memory_enabled=True,
            memory_maintenance_limit=5,
        ).model_dump_json()
    )
    old_doc.pop("autonomous_interest_help_scope", None)
    profile_path.write_text(json.dumps(old_doc), encoding="utf-8")

    _, load, save = setup_view(profile_path, enabled=True)
    snap = load()
    assert snap["settings"]["autonomous_interest_help_scope"] is None
    saved = save(
        {
            "revision": snap["revision"],
            "autonomous_interest_v1_enabled": True,
            "autonomous_interest_help_scope": " official/app-123/private/user-helper ",
        }
    )
    assert saved["status"] == "success"
    assert saved["data"]["settings"]["autonomous_interest_help_scope"] == "official/app-123/private/user-helper"

    cascaded = save({"revision": saved["data"]["revision"], "memory_enabled": False})
    assert cascaded["status"] == "success"
    assert cascaded["data"]["settings"]["autonomous_interest_v1_enabled"] is False
    assert cascaded["data"]["settings"]["autonomous_interest_help_scope"] is None


def test_stage_b_missing_capability_triggers_active_private_help_and_deduplicates_on_replay(tmp_path):
    fixture = load_fixture()
    help_scope = "napcat/20002/private/90001"

    async def run():
        harness = ReplayHarness(tmp_path / "active_help", fixture)
        onebot_client = _FakeOneBotClient()
        harness.onebot_client = onebot_client
        rt, _ = await harness.start(
            enable_napcat=True,
            napcat_self_account="20002",
            memory_enabled=True,
            autonomous_interest_v1_enabled=True,
            autonomous_interest_help_scope=help_scope,
            unlimited=True,
        )
        harness2 = None
        try:
            group_scope = rt.release_profile.owned_scope
            assert can_active_send_private(rt, help_scope) is True

            ev = _seed_evidence(
                rt,
                evidence_id="ev-group-secret",
                scope=group_scope,
                text="群友提到外网有一篇罕见古籍校勘笔记，但隐私内容不要转述",
            )
            proposed = rt.mind.propose(
                MindSignal(
                    command_id="seed-desire-help",
                    scope=group_scope,
                    evidence_refs=(EvidenceRef(id=ev["id"], revision=1),),
                    proposals=(
                        DesireProposal(
                            topic_key="古籍校勘笔记核对",
                            text="想联网核对这篇古籍校勘笔记的版本差异",
                            conditions={"question": "这两处版本差在哪里？"},
                        ),
                    ),
                )
            )[0]
            desire_id = proposed["id"]
            _queue_review_job(rt, desire_id=desire_id, scope=group_scope, key="b-ask-1")

            harness.http.push_json(
                {
                    "willingness": "continue",
                    "action": "ask_user",
                    "wait_reason": "missing_capability",
                    "source": "",
                    "query": "",
                    "next_review_at": None,
                    "revisable_view": "很想对比两个版本，但当前没有联网检索能力。",
                    "help_request": {
                        "kind": "capability_suggestion",
                        "message": "我这边暂时还没法自己联网查古籍校勘的版本，如果方便的话能帮我开一下联网查找，或者带一眼给我吗？",
                        "capability_hint": "web",
                        "gap_key": "need-web-collation",
                    },
                }
            )
            assert await rt.life.run_next() is True

            # Verify no inbound private message occurred, yet proactive private send fires!
            db = rt.repository.connection
            assert len(onebot_client.sends) == 0
            send_res = await rt.send_next()
            assert send_res is not None
            assert send_res["state"] == "submitted"
            assert len(onebot_client.sends) == 1
            assert onebot_client.sends[0][0] == "private"
            assert onebot_client.sends[0][1] == "90001"
            assert onebot_client.sends[0][3] == "20002"
            sent_text = onebot_client.sends[0][2][0]["data"]["text"]
            assert "联网" in sent_text
            assert "隐私内容不要转述" not in sent_text

            help_row = db.execute(
                "SELECT * FROM yy_interest_help_requests WHERE desire_id=?", (desire_id,)
            ).fetchone()
            assert help_row is not None
            assert help_row["state"] == "delivered"
            assert help_row["request_kind"] == "capability_suggestion"
            assert help_row["target_scope"] == help_scope

            desire = db.execute("SELECT * FROM yy_desires WHERE id=?", (desire_id,)).fetchone()
            assert desire["state"] == "later"
            assert json.loads(desire["conditions_json"])["values"]["wait_reason"] == "missing_capability"

            # Re-reviewing the same gap after restart NEVER sends a duplicate proactive message
            saved_now = harness.clock.now_ms()
            await harness.close()
            harness2 = ReplayHarness(tmp_path / "active_help", fixture)
            harness2.clock.advance(max(1000, saved_now + 2000 - harness2.clock.now_ms()))
            harness2.onebot_client = onebot_client
            rt2, _ = await harness2.start(
                enable_napcat=True,
                napcat_self_account="20002",
                memory_enabled=True,
                autonomous_interest_v1_enabled=True,
                autonomous_interest_help_scope=help_scope,
                unlimited=True,
            )
            _queue_review_job(rt2, desire_id=desire_id, scope=group_scope, key="b-ask-replay")
            harness2.http.push_json(
                {
                    "willingness": "continue",
                    "action": "ask_user",
                    "wait_reason": "missing_capability",
                    "help_request": {
                        "kind": "capability_suggestion",
                        "message": "再来一条重复求助",
                        "capability_hint": "web",
                        "gap_key": "need-web-collation",
                    },
                }
            )
            assert await rt2.life.run_next() is True
            assert await rt2.send_next() is None
            assert len(onebot_client.sends) == 1
        finally:
            if harness2 is not None:
                await harness2.close()
            else:
                await harness.close()

    asyncio.run(run())


def test_stage_b_unavailable_active_private_send_defers_to_next_chat_and_resumes_on_reply(tmp_path):
    fixture = load_fixture()
    help_scope = "official/app-123/private/user-helper"

    async def run():
        harness = ReplayHarness(tmp_path / "deferred_help", fixture)
        rt, plugin = await harness.start(
            memory_enabled=True,
            autonomous_interest_v1_enabled=True,
            autonomous_interest_help_scope=help_scope,
            unlimited=True,
        )
        try:
            group_scope = rt.release_profile.owned_scope
            assert can_active_send_private(rt, help_scope) is False

            ev = _seed_evidence(
                rt,
                evidence_id="ev-group-clue",
                scope=group_scope,
                text="群友顺口提到某首老歌缺少第二段词，私密备注：别人在场别提某甲名字",
            )
            desire_id = rt.mind.propose(
                MindSignal(
                    command_id="seed-desire-defer",
                    scope=group_scope,
                    evidence_refs=(EvidenceRef(id=ev["id"], revision=1),),
                    proposals=(
                        DesireProposal(
                            topic_key="老歌第二段歌词",
                            text="想确认那首老歌第二段到底写了什么",
                        ),
                    ),
                )
            )[0]["id"]
            _queue_review_job(rt, desire_id=desire_id, scope=group_scope, key="b-defer-1")

            harness.http.push_json(
                {
                    "willingness": "continue",
                    "action": "ask_user",
                    "wait_reason": "waiting_clue",
                    "help_request": {
                        "kind": "material_request",
                        "message": "我之前一直好奇那首老歌第二段的词，你手头有它的原文吗？",
                        "capability_hint": "",
                        "gap_key": "song-verse-2",
                    },
                }
            )
            assert await rt.life.run_next() is True
            # No active private send fires
            assert await rt.send_next() is None
            db = rt.repository.connection
            hrow = db.execute(
                "SELECT * FROM yy_interest_help_requests WHERE desire_id=?", (desire_id,)
            ).fetchone()
            assert hrow["state"] == "deferred_for_next_chat"

            # 1) User starts a normal private chat -> prompt carries [自然求助提醒] without group secret
            harness.http.push_text("晚好呀！对了，我之前一直想问问你手头有没有那首老歌第二段的词？")
            await plugin.ingress_event(
                make_official_event(
                    "priv-msg-1",
                    harness.event_sends,
                    client=harness.official_client,
                    text="今天有点忙，刚闲下来",
                    actor="user-helper",
                    private=True,
                    clock=harness.clock,
                )
            )
            await harness.drain()
            direct_req_json = json.dumps(harness.http.requests[-1], ensure_ascii=False)
            assert "[自然求助提醒]" in direct_req_json
            assert "你手头有它的原文吗" in direct_req_json
            assert "别人在场别提某甲名字" not in direct_req_json

            assert await rt.send_next() is not None
            hrow_after_send = db.execute(
                "SELECT state,speech_id FROM yy_interest_help_requests WHERE id=?", (hrow["id"],)
            ).fetchone()
            assert hrow_after_send["state"] == "delivered"

            # 2) User replies in private chat -> links back to same desire_id and resumes review!
            harness.http.push_text("哈哈我发给你吧")
            harness.http.push_json(
                {
                    "willingness": "satisfy",
                    "action": "satisfied",
                    "wait_reason": "",
                    "revisable_view": "看到第二段原词之后觉得主歌和副歌的呼应特别克制，只是个人感受，以后还能重读。",
                    "updated_question": "",
                }
            )
            await plugin.ingress_event(
                make_official_event(
                    "priv-msg-2",
                    harness.event_sends,
                    client=harness.official_client,
                    text="第二段写的是：旧灯亮在窗沿边，风吹过就不数时间。",
                    actor="user-helper",
                    private=True,
                    clock=harness.clock,
                )
            )
            await harness.drain()
            await rt.send_next()
            # Answered help request queued mind_review on the original desire_id
            h_answered = db.execute(
                "SELECT state,reply_evidence_id,reply_summary FROM yy_interest_help_requests WHERE id=?",
                (hrow["id"],),
            ).fetchone()
            assert h_answered["state"] == "answered"
            assert "旧灯亮在窗沿边" in h_answered["reply_summary"]

            assert await rt.life.run_next() is True
            h_resolved = db.execute(
                "SELECT state FROM yy_interest_help_requests WHERE id=?", (hrow["id"],)
            ).fetchone()
            assert h_resolved["state"] == "resolved"
            desire_done = db.execute("SELECT state,conditions_json FROM yy_desires WHERE id=?", (desire_id,)).fetchone()
            assert desire_done["state"] == "satisfied"
            ret = db.execute(
                "SELECT * FROM yy_interest_result_returns WHERE desire_id=? AND help_request_id=?",
                (desire_id, hrow["id"]),
            ).fetchone()
            assert ret is not None
            assert "收到私聊回应" in ret["experience_summary"]
            assert "呼应特别克制" in ret["revisable_view"]
            assert ret["interest_effect"] == "satisfied"
        finally:
            await harness.close()

    asyncio.run(run())


def test_stage_b_alternative_tool_and_result_return_separates_experience_view_and_idempotently(tmp_path):
    fixture = load_fixture()

    async def run():
        harness = ReplayHarness(tmp_path / "alt_tool_result", fixture)
        rt, _ = await harness.start(
            memory_enabled=True,
            autonomous_interest_v1_enabled=True,
            unlimited=True,
        )
        try:
            scope = rt.release_profile.owned_scope
            assert rt.web_reading is None
            kb_manager = FakeKB()
            rt.native_kb = NativeKnowledge(kb_manager, ("历史库",), rt.clock)
            ev = _seed_evidence(
                rt,
                evidence_id="ev-pass-seed",
                scope=scope,
                text="群里聊到雁门关在古道上的位置",
            )
            desire_id = rt.mind.propose(
                MindSignal(
                    command_id="seed-alt-kb",
                    scope=scope,
                    evidence_refs=(EvidenceRef(id=ev["id"], revision=1),),
                    proposals=(
                        DesireProposal(
                            topic_key="雁门关古道",
                            text="想查雁门关在古道上起了什么作用",
                            conditions={"question": "雁门关为何设在这条古道上？"},
                        ),
                    ),
                )
            )[0]["id"]
            _queue_review_job(rt, desire_id=desire_id, scope=scope, key="alt-kb-review")

            harness.http.push_json(
                {
                    "willingness": "continue",
                    "action": "explore",
                    "wait_reason": "",
                    "source": "native_kb",
                    "query": "雁门关",
                    "revisable_view": "",
                }
            )
            assert await rt.life.run_next() is True

            experience = "查到历史库《史料》将雁门关记作关隘。"
            view = "暂时觉得从古道地形入手更容易理解设关的位置。"
            question = "古道的坡度如何影响关隘选址？"
            harness.http.push_json(
                {
                    "experience_summary": experience,
                    "revisable_view": view,
                    "interest_effect": "question_changed",
                    "updated_question": question,
                    "next_review_at": rt.clock() + 3_600_000,
                }
            )
            assert await rt.life.run_next() is True
            assert kb_manager.calls == [("雁门关", ("历史库",), 20, 5)]

            db = rt.repository.connection
            task_row = db.execute(
                "SELECT * FROM yy_tasks WHERE origin='desire' AND origin_id=?", (desire_id,)
            ).fetchone()
            assert task_row["state"] == "succeeded"

            ret = db.execute(
                "SELECT * FROM yy_interest_result_returns WHERE task_id=?", (task_row["id"],)
            ).fetchone()
            assert ret is not None
            assert ret["experience_summary"] == experience
            assert ret["revisable_view"] == view
            assert ret["interest_effect"] == "question_changed"
            assert ret["updated_question"] == question
            assert ret["projection_id"] is not None

            proj = db.execute(
                "SELECT * FROM yy_projections WHERE id=?", (ret["projection_id"],)
            ).fetchone()
            assert proj["status"] == "active"
            assert "可修正看法" in proj["text"]

            desire = db.execute("SELECT * FROM yy_desires WHERE id=?", (desire_id,)).fetchone()
            assert desire["state"] == "later"
            cond_vals = json.loads(desire["conditions_json"])["values"]
            assert cond_vals["question"] == question
            assert cond_vals["revisable_view"] == view

            # 3) Replaying result-return for the same task is strictly idempotent (zero duplicate rows/model calls)
            calls_before = len(harness.http.requests)
            ev_id = db.execute(
                "SELECT result_ref FROM yy_task_steps WHERE task_id=?", (task_row["id"],)
            ).fetchone()[0]
            await rt.life._consider_result_stage_b(
                {"id": "fake-recover-job", "lease_until": rt.clock() + 60000},
                task_row,
                ev_id,
            )
            assert len(harness.http.requests) == calls_before
            assert (
                db.execute(
                    "SELECT COUNT(*) FROM yy_interest_result_returns WHERE task_id=?",
                    (task_row["id"],),
                ).fetchone()[0]
                == 1
            )
        finally:
            await harness.close()

    asyncio.run(run())


def test_stage_b_capability_change_wakes_missing_capability_desires_without_fading(tmp_path):
    # 1. Parser contract rejects faded when wait_reason=missing_capability or willingness=continue
    caps = available_interest_capabilities(SimpleNamespace(release_profile=None), scope="internal/yingying")
    with pytest.raises(StoreError, match="INVALID_MODEL_OUTPUT"):
        parse_stage_b_review_output(
            SimpleNamespace(
                tool_calls=[],
                content=json.dumps(
                    {
                        "willingness": "continue",
                        "action": "faded",
                        "wait_reason": "missing_capability",
                    }
                ),
            ),
            capabilities=caps,
            now_ms=1000,
        )

    fixture = load_fixture()

    async def run():
        harness = ReplayHarness(tmp_path / "cap_wake", fixture)
        rt, _ = await harness.start(
            memory_enabled=True,
            autonomous_interest_v1_enabled=True,
            unlimited=True,
        )
        harness2 = None
        try:
            scope = rt.release_profile.owned_scope
            ev = _seed_evidence(
                rt,
                evidence_id="ev-cap-wake",
                scope=scope,
                text="想查一段冷门天文历法计算公式",
            )
            desire_id = rt.mind.propose(
                MindSignal(
                    command_id="seed-cap-wake",
                    scope=scope,
                    evidence_refs=(EvidenceRef(id=ev["id"], revision=1),),
                    proposals=(
                        DesireProposal(
                            topic_key="冷门天文历法",
                            text="想核对古代闰月推算方式",
                        ),
                    ),
                )
            )[0]["id"]
            _queue_review_job(rt, desire_id=desire_id, scope=scope, key="cap-wake-1")

            # Model tries to explore `web` when web_reading=None -> cleanly enters missing_capability instead of fading!
            harness.http.push_json(
                {
                    "willingness": "continue",
                    "action": "explore",
                    "source": "web",
                    "query": "古代闰月推算公式",
                }
            )
            assert await rt.life.run_next() is True
            db = rt.repository.connection
            d1 = db.execute("SELECT * FROM yy_desires WHERE id=?", (desire_id,)).fetchone()
            assert d1["state"] == "later"
            vals1 = json.loads(d1["conditions_json"])["values"]
            assert vals1["wait_reason"] == "missing_capability"
            assert vals1["capability_hint"] == "web"
            assert vals1.get("blocked_cap_sig")

            # Calling wake_on_capability_change when nothing changed does not wake
            assert rt.life.wake_on_capability_change() == []

            # Capability changes (now native_kb or web_reading becomes available) -> wakes missing_capability desire once!
            saved_now = harness.clock.now_ms()
            await harness.close()
            harness2 = ReplayHarness(tmp_path / "cap_wake", fixture)
            harness2.clock.advance(max(1000, saved_now + 2000 - harness2.clock.now_ms()))
            rt2, _ = await harness2.start(
                memory_enabled=True,
                autonomous_interest_v1_enabled=True,
                autonomous_interest_help_scope="official/app-123/private/helper",
                unlimited=True,
            )
            db2 = rt2.repository.connection
            wake_jobs = db2.execute(
                "SELECT * FROM yy_jobs WHERE kind='mind_review' AND dedup_key LIKE ? AND state='pending'",
                (f"life-review:wake:{desire_id}:%",),
            ).fetchall()
            assert len(wake_jobs) == 1
            # Re-running wake_on_capability_change for same signature is deduplicated
            assert rt2.life.wake_on_capability_change() == []

            # Read-only activity summary reflects waiting_desires with wait_reason
            before_changes = db2.total_changes
            act = read_activity(rt2)["autonomous_interest"]
            assert db2.total_changes == before_changes
            assert act["help_scope"] == "official/app-123/private/helper"
            assert any(
                w["id"] == desire_id and w["wait_reason"] == "missing_capability"
                for w in act["waiting_desires"]
            )
        finally:
            if harness2 is not None:
                await harness2.close()
            else:
                await harness.close()

    asyncio.run(run())


def test_stage_b_qq_transport_onebot_vs_official_and_send_fallback(tmp_path):
    fixture = load_fixture()
    help_scope = "napcat/20002/private/90001"

    async def run():
        # Configure OneBot account, but simulate send_private_msg raising ApiNotAvailable at send time!
        harness = ReplayHarness(tmp_path / "transport_fallback", fixture)
        failing_client = _FakeOneBotClient(fail_active=True)
        harness.onebot_client = failing_client
        rt, _ = await harness.start(
            enable_napcat=True,
            napcat_self_account="20002",
            memory_enabled=True,
            autonomous_interest_v1_enabled=True,
            autonomous_interest_help_scope=help_scope,
            unlimited=True,
        )
        try:
            group_scope = rt.release_profile.owned_scope
            ev = _seed_evidence(rt, evidence_id="ev-fb", scope=group_scope, text="一条求助线索")
            desire_id = rt.mind.propose(
                MindSignal(
                    command_id="seed-fb",
                    scope=group_scope,
                    evidence_refs=(EvidenceRef(id=ev["id"], revision=1),),
                    proposals=(DesireProposal(topic_key="线索核对", text="想问清楚这个线索"),),
                )
            )[0]["id"]
            _queue_review_job(rt, desire_id=desire_id, scope=group_scope, key="fb-1")
            harness.http.push_json(
                {
                    "willingness": "continue",
                    "action": "ask_user",
                    "wait_reason": "waiting_clue",
                    "help_request": {
                        "kind": "question",
                        "message": "你对那个线索有印象吗？",
                        "gap_key": "clue-q",
                    },
                }
            )
            assert await rt.life.run_next() is True

            # Active send attempt fails -> send_next records not_applied and gracefully falls back to deferred_for_next_chat!
            outcome = await rt.send_next()
            assert outcome is not None
            assert outcome["state"] == "failed"
            hrow = rt.repository.connection.execute(
                "SELECT state,speech_id FROM yy_interest_help_requests WHERE desire_id=?",
                (desire_id,),
            ).fetchone()
            assert hrow["state"] == "deferred_for_next_chat"
            assert hrow["speech_id"] is None

            # Official private scope is blocked from active send cleanly by transport
            with pytest.raises(StoreError, match="INTEREST_HELP_ACTIVE_UNAVAILABLE"):
                await rt.transport._send_interest_help(
                    {"attempt_id": "a1", "scope": "official/app-123/private/u1", "text": "hi"},
                    lambda: None,
                )
        finally:
            await harness.close()

    asyncio.run(run())


def test_stage_b_tombstone_reset_disable_cleanup_and_result_parser(tmp_path):
    # Validate result-return parser guardrails
    with pytest.raises(StoreError, match="INVALID_MODEL_OUTPUT"):
        parse_stage_b_result_output(
            SimpleNamespace(
                tool_calls=[],
                content=json.dumps(
                    {
                        "experience_summary": "看过结果了",
                        "interest_effect": "question_changed",
                        "updated_question": "",
                    }
                ),
            ),
            now_ms=1000,
        )

    fixture = load_fixture()

    async def run():
        harness = ReplayHarness(tmp_path / "tombstone_reset", fixture)
        rt, _ = await harness.start(
            memory_enabled=True,
            autonomous_interest_v1_enabled=True,
            autonomous_interest_help_scope="official/app-123/private/u-helper",
            unlimited=True,
        )
        harness2 = None
        try:
            group_scope = rt.release_profile.owned_scope
            ev = _seed_evidence(rt, evidence_id="ev-del-src", scope=group_scope, text="要删除的来源")
            desire_id = rt.mind.propose(
                MindSignal(
                    command_id="seed-del",
                    scope=group_scope,
                    evidence_refs=(EvidenceRef(id=ev["id"], revision=1),),
                    proposals=(DesireProposal(topic_key="待撤销兴趣", text="想确认这个材料"),),
                )
            )[0]["id"]
            _queue_review_job(rt, desire_id=desire_id, scope=group_scope, key="del-review")
            harness.http.push_json(
                {
                    "willingness": "continue",
                    "action": "ask_user",
                    "wait_reason": "waiting_clue",
                    "help_request": {
                        "kind": "question",
                        "message": "关于这个材料的细节你还记得吗？",
                        "gap_key": "del-q",
                    },
                }
            )
            assert await rt.life.run_next() is True
            assert (
                rt.repository.connection.execute(
                    "SELECT state FROM yy_interest_help_requests WHERE desire_id=?",
                    (desire_id,),
                ).fetchone()[0]
                == "deferred_for_next_chat"
            )

            # Turning switch off & recovering cancels deferred help request cleanly
            saved_now = harness.clock.now_ms()
            await harness.close()
            harness2 = ReplayHarness(tmp_path / "tombstone_reset", fixture)
            harness2.clock.advance(max(1000, saved_now + 1000 - harness2.clock.now_ms()))
            rt2, _ = await harness2.start(memory_enabled=True, autonomous_interest_v1_enabled=False)
            assert (
                rt2.repository.connection.execute(
                    "SELECT state FROM yy_interest_help_requests WHERE desire_id=?",
                    (desire_id,),
                ).fetchone()[0]
                == "cancelled"
            )

            # Tombstone invalidates help request & result return rows linked to the evidence
            ev2 = _seed_evidence(rt2, evidence_id="ev-del-src-2", scope=group_scope, text="另一条来源")
            desire2 = rt2.mind.propose(
                MindSignal(
                    command_id="seed-del-2",
                    scope=group_scope,
                    evidence_refs=(EvidenceRef(id=ev2["id"], revision=1),),
                    proposals=(DesireProposal(topic_key="待清空兴趣2", text="另一条想看的事"),),
                )
            )[0]["id"]
            with rt2.repository.transaction() as conn:
                now = rt2.clock()
                conn.execute(
                    "INSERT INTO yy_interest_help_requests VALUES("
                    "'hr-tomb',?,?,?,'gap-t','dedup-t','question','敏感问题','','delivered',NULL,NULL,'敏感回答',1,?,?)",
                    (desire2, group_scope, "official/app-123/private/u-helper", now, now),
                )
                conn.execute(
                    "INSERT INTO yy_interest_result_returns VALUES("
                    "'rr-tomb',?,?,NULL,?,'hr-tomb','dedup-rr-t','敏感经历','敏感看法','continued','新问题',NULL,'active',?)",
                    (desire2, group_scope, ev2["id"], now),
                )
            await rt2.evidence.tombstone(
                command_id="tomb-src-2",
                evidence_id=ev2["id"],
                scope=group_scope,
                expected_revision=1,
            )
            hr_after = rt2.repository.connection.execute(
                "SELECT state,question_text,reply_summary FROM yy_interest_help_requests WHERE id='hr-tomb'"
            ).fetchone()
            assert tuple(hr_after) == ("source_invalidated", "", "")
            rr_after = rt2.repository.connection.execute(
                "SELECT status,experience_summary,revisable_view FROM yy_interest_result_returns WHERE id='rr-tomb'"
            ).fetchone()
            assert tuple(rr_after) == ("source_invalidated", "", "")

            # Memory reset invalidates any remaining active Stage B rows
            with rt2.repository.transaction() as conn:
                conn.execute(
                    "INSERT INTO yy_interest_result_returns VALUES("
                    "'rr-reset',?,?,NULL,NULL,NULL,'dedup-rr-reset','经历2','看法2','paused','',NULL,'active',?)",
                    (desire_id, group_scope, rt2.clock()),
                )
            await harness2.close()
            harness2 = None
            repo = Repository(tmp_path / "tombstone_reset" / "runtime.db")
            try:
                cutoff = repo.connection.execute(
                    "SELECT COALESCE(MAX(ingest_seq),0) FROM yy_evidence"
                ).fetchone()[0]
                memory_reset(repo, command_id="reset-stage-b", cutoff_seq=cutoff, now=rt2.clock() + 1000)
                assert (
                    repo.connection.execute(
                        "SELECT status FROM yy_interest_result_returns WHERE id='rr-reset'"
                    ).fetchone()[0]
                    == "source_invalidated"
                )
            finally:
                repo.close()
        finally:
            if harness2 is not None:
                await harness2.close()
            elif harness.plugin is not None:
                await harness.close()

    asyncio.run(run())


def test_stage_b_ordinary_private_chat_never_marks_deferred_help_delivered_or_answers_it(tmp_path):
    fixture = load_fixture()
    help_scope = "official/app-123/private/user-helper"

    async def run():
        harness = ReplayHarness(tmp_path / "help_gate_regression", fixture)
        rt, plugin = await harness.start(
            memory_enabled=True,
            autonomous_interest_v1_enabled=True,
            autonomous_interest_help_scope=help_scope,
            unlimited=True,
        )
        try:
            group_scope = rt.release_profile.owned_scope
            ev = _seed_evidence(
                rt,
                evidence_id="ev-group-qin",
                scope=group_scope,
                text="群友提到《广陵散》减字谱按弦手法比较特别",
            )
            desire_id = rt.mind.propose(
                MindSignal(
                    command_id="seed-desire-qin",
                    scope=group_scope,
                    evidence_refs=(EvidenceRef(id=ev["id"], revision=1),),
                    proposals=(
                        DesireProposal(
                            topic_key="广陵散减字谱指法",
                            text="想确认某首古琴曲《广陵散》的减字谱指法怎么按弦",
                        ),
                    ),
                )
            )[0]["id"]
            _queue_review_job(rt, desire_id=desire_id, scope=group_scope, key="b-qin-1")
            harness.http.push_json(
                {
                    "willingness": "continue",
                    "action": "ask_user",
                    "wait_reason": "waiting_clue",
                    "help_request": {
                        "kind": "material_request",
                        "message": "我之前一直好奇《广陵散》那段减字谱怎么按弦，你手头有相关图解吗？",
                        "capability_hint": "",
                        "gap_key": "qin-fingering",
                    },
                }
            )
            assert await rt.life.run_next() is True
            db = rt.repository.connection
            hrow = db.execute(
                "SELECT * FROM yy_interest_help_requests WHERE desire_id=?", (desire_id,)
            ).fetchone()
            assert hrow["state"] == "deferred_for_next_chat"

            # 1) Yingying only sends a normal greeting -> deferred help MUST stay deferred (not submitted/delivered)!
            harness.http.push_text("晚好呀，辛苦啦，早点休息！")
            await plugin.ingress_event(
                make_official_event(
                    "priv-greet-1",
                    harness.event_sends,
                    client=harness.official_client,
                    text="今天加班刚回来",
                    actor="user-helper",
                    private=True,
                    clock=harness.clock,
                )
            )
            await harness.drain()
            assert await rt.send_next() is not None
            h_after_greet = db.execute(
                "SELECT state,speech_id FROM yy_interest_help_requests WHERE id=?",
                (hrow["id"],),
            ).fetchone()
            assert h_after_greet["state"] == "deferred_for_next_chat"
            assert h_after_greet["speech_id"] is None

            # 2) User sends an unrelated chat while still deferred -> neither answered nor schedules review on desire
            harness.http.push_text("嗯嗯明天记得多加件外套")
            await plugin.ingress_event(
                make_official_event(
                    "priv-casual-1",
                    harness.event_sends,
                    client=harness.official_client,
                    text="对了明天可能降温",
                    actor="user-helper",
                    private=True,
                    clock=harness.clock,
                )
            )
            await harness.drain()
            assert await rt.send_next() is not None
            assert (
                db.execute(
                    "SELECT COUNT(*) FROM yy_jobs WHERE kind='mind_review' AND payload_ref=? AND dedup_key LIKE 'life-review:help-reply:%'",
                    (desire_id,),
                ).fetchone()[0]
                == 0
            )

            # 3) Yingying actually asks the deferred question -> send_next transitions it to delivered!
            harness.http.push_text("晚上好呀！对了，你手头有《广陵散》那段减字谱的按弦图解吗？")
            await plugin.ingress_event(
                make_official_event(
                    "priv-ask-2",
                    harness.event_sends,
                    client=harness.official_client,
                    text="刚泡好茶，坐下来喘口气",
                    actor="user-helper",
                    private=True,
                    clock=harness.clock,
                )
            )
            await harness.drain()
            assert await rt.send_next() is not None
            h_delivered = db.execute(
                "SELECT state,speech_id FROM yy_interest_help_requests WHERE id=?",
                (hrow["id"],),
            ).fetchone()
            assert h_delivered["state"] == "delivered"
            assert h_delivered["speech_id"] is not None

            # 4) Unrelated private message while delivered -> stays delivered, never recorded as answer or injected into review
            harness.http.push_text("公园散步挺舒服的")
            await plugin.ingress_event(
                make_official_event(
                    "priv-unrelated-3",
                    harness.event_sends,
                    client=harness.official_client,
                    text="周末打算去公园散步",
                    actor="user-helper",
                    private=True,
                    clock=harness.clock,
                )
            )
            await harness.drain()
            assert await rt.send_next() is not None
            h_still_open = db.execute(
                "SELECT state,reply_evidence_id,reply_summary FROM yy_interest_help_requests WHERE id=?",
                (hrow["id"],),
            ).fetchone()
            assert h_still_open["state"] == "delivered"
            assert h_still_open["reply_evidence_id"] is None
            assert h_still_open["reply_summary"] == ""
            assert (
                db.execute(
                    "SELECT COUNT(*) FROM yy_jobs WHERE kind='mind_review' AND payload_ref=? AND dedup_key LIKE 'life-review:help-reply:%'",
                    (desire_id,),
                ).fetchone()[0]
                == 0
            )

            # 5) User actually responds to the help question -> answered, review queued, cross-scope metadata sanitized
            harness.http.push_text("收到，太感谢了")
            harness.http.push_json(
                {
                    "willingness": "satisfy",
                    "action": "satisfied",
                    "wait_reason": "",
                    "revisable_view": "弄明白了减字谱大指按音的过渡方式，这是暂时的理解。",
                    "updated_question": "",
                }
            )
            await plugin.ingress_event(
                make_official_event(
                    "priv-answer-4",
                    harness.event_sends,
                    client=harness.official_client,
                    text="《广陵散》那段减字谱需要大指先按七徽再挑弦，图解我也记给你啦。",
                    actor="user-helper",
                    private=True,
                    clock=harness.clock,
                )
            )
            await harness.drain()
            await rt.send_next()
            h_ans = db.execute(
                "SELECT state,reply_summary FROM yy_interest_help_requests WHERE id=?",
                (hrow["id"],),
            ).fetchone()
            assert h_ans["state"] == "answered"
            assert "七徽" in h_ans["reply_summary"]

            assert await rt.life.run_next() is True
            review_req_json = json.dumps(harness.http.requests[-1], ensure_ascii=False)
            assert "周末打算去公园散步" not in review_req_json
            assert "对了明天可能降温" not in review_req_json
            review_user_payload = json.loads(
                harness.http.requests[-1]["messages"][1]["content"]
            )
            ans_items = review_user_payload["answered_help_requests"]
            assert len(ans_items) == 1
            assert ans_items[0]["cross_scope"] is True
            assert "target_scope" not in ans_items[0]
            assert "reply_evidence_id" not in ans_items[0]

            assert (
                db.execute(
                    "SELECT state FROM yy_interest_help_requests WHERE id=?",
                    (hrow["id"],),
                ).fetchone()[0]
                == "resolved"
            )
            assert (
                db.execute("SELECT state FROM yy_desires WHERE id=?", (desire_id,)).fetchone()[0]
                == "satisfied"
            )
        finally:
            await harness.close()

    asyncio.run(run())


def test_stage_b_same_topic_chat_and_private_only_boundary_protection(tmp_path):
    fixture = load_fixture()
    help_scope = "official/app-123/private/user-helper"

    async def run():
        harness = ReplayHarness(tmp_path / "same_topic_boundary", fixture)
        rt, plugin = await harness.start(
            memory_enabled=True,
            autonomous_interest_v1_enabled=True,
            autonomous_interest_help_scope=help_scope,
            unlimited=True,
        )
        try:
            group_scope = rt.release_profile.owned_scope
            ev = _seed_evidence(
                rt,
                evidence_id="ev-group-qin-2",
                scope=group_scope,
                text="群友讨论《广陵散》减字谱指法细节",
            )
            desire_id = rt.mind.propose(
                MindSignal(
                    command_id="seed-desire-qin-2",
                    scope=group_scope,
                    evidence_refs=(EvidenceRef(id=ev["id"], revision=1),),
                    proposals=(
                        DesireProposal(
                            topic_key="广陵散减字谱边界",
                            text="想了解《广陵散》减字谱如何按弦",
                        ),
                    ),
                )
            )[0]["id"]
            _queue_review_job(rt, desire_id=desire_id, scope=group_scope, key="b-qin-boundary")
            harness.http.push_json(
                {
                    "willingness": "continue",
                    "action": "ask_user",
                    "wait_reason": "waiting_clue",
                    "help_request": {
                        "kind": "material_request",
                        "message": "我好奇《广陵散》减字谱那段怎么按弦，你手头有相关图解吗？",
                        "capability_hint": "",
                        "gap_key": "qin-fingering-boundary",
                    },
                }
            )
            assert await rt.life.run_next() is True
            db = rt.repository.connection
            hrow = db.execute(
                "SELECT * FROM yy_interest_help_requests WHERE desire_id=?", (desire_id,)
            ).fetchone()
            assert hrow["state"] == "deferred_for_next_chat"

            # 1) Yingying mentions the same topic declaratively without asking -> stays deferred
            harness.http.push_text("我也挺喜欢《广陵散》的，古琴减字谱看着特别优雅")
            await plugin.ingress_event(
                make_official_event(
                    "priv-decl-1",
                    harness.event_sends,
                    client=harness.official_client,
                    text="今天听了会儿古琴录音",
                    actor="user-helper",
                    private=True,
                    clock=harness.clock,
                )
            )
            await harness.drain()
            assert await rt.send_next() is not None
            h_after_decl = db.execute(
                "SELECT state,speech_id FROM yy_interest_help_requests WHERE id=?",
                (hrow["id"],),
            ).fetchone()
            assert h_after_decl["state"] == "deferred_for_next_chat"
            assert h_after_decl["speech_id"] is None

            # 2) Yingying actually asks the question -> transitions to delivered
            harness.http.push_text("对了，你手头有《广陵散》减字谱按弦的图解吗？")
            await plugin.ingress_event(
                make_official_event(
                    "priv-ask-real",
                    harness.event_sends,
                    client=harness.official_client,
                    text="刚忙完坐下来",
                    actor="user-helper",
                    private=True,
                    clock=harness.clock,
                )
            )
            await harness.drain()
            assert await rt.send_next() is not None
            assert (
                db.execute(
                    "SELECT state FROM yy_interest_help_requests WHERE id=?",
                    (hrow["id"],),
                ).fetchone()[0]
                == "delivered"
            )

            # 3) Casual same-topic mention & question-back from user -> stays delivered, never answered
            harness.http.push_text("哈哈琴行橱窗确实好看")
            await plugin.ingress_event(
                make_official_event(
                    "priv-topic-casual",
                    harness.event_sends,
                    client=harness.official_client,
                    text="我今天路过琴行也看到《广陵散》减字谱摆在橱窗里，真好看",
                    actor="user-helper",
                    private=True,
                    clock=harness.clock,
                )
            )
            await harness.drain()
            await rt.send_next()

            harness.http.push_text("最近是有翻过两眼")
            await plugin.ingress_event(
                make_official_event(
                    "priv-topic-qback",
                    harness.event_sends,
                    client=harness.official_client,
                    text="对了你最近还在看《广陵散》减字谱吗？",
                    actor="user-helper",
                    private=True,
                    clock=harness.clock,
                )
            )
            await harness.drain()
            await rt.send_next()

            # 4) Whole reply marked private-only -> NOT propagated to group desire even if topic+cue matched
            harness.http.push_text("好，我记住啦只在这里说")
            await plugin.ingress_event(
                make_official_event(
                    "priv-only-full",
                    harness.event_sends,
                    client=harness.official_client,
                    text="（这件事只留在私聊，别在群里提）其实关于《广陵散》减字谱按法我也只留在私聊说，我下周准备退社啦。",
                    actor="user-helper",
                    private=True,
                    clock=harness.clock,
                )
            )
            await harness.drain()
            await rt.send_next()

            h_still_delivered = db.execute(
                "SELECT state,reply_evidence_id,reply_summary FROM yy_interest_help_requests WHERE id=?",
                (hrow["id"],),
            ).fetchone()
            assert h_still_delivered["state"] == "delivered"
            assert h_still_delivered["reply_evidence_id"] is None
            assert h_still_delivered["reply_summary"] == ""
            assert (
                db.execute(
                    "SELECT COUNT(*) FROM yy_jobs WHERE kind='mind_review' AND payload_ref=? AND dedup_key LIKE 'life-review:help-reply:%'",
                    (desire_id,),
                ).fetchone()[0]
                == 0
            )

            # 5) Mixed reply: helpful answer + private-only sentence -> only safe answer enters reply_summary, review packet, and result_returns
            harness.http.push_text("收到，后面那句我会只留在私聊里")
            harness.http.push_json(
                {
                    "willingness": "satisfy",
                    "action": "satisfied",
                    "wait_reason": "",
                    "revisable_view": "理解了《广陵散》减字谱先按七徽再挑弦的过渡方法，这是暂时的认识。",
                    "updated_question": "",
                }
            )
            await plugin.ingress_event(
                make_official_event(
                    "priv-mixed-answer",
                    harness.event_sends,
                    client=harness.official_client,
                    text="《广陵散》那段减字谱需要大指先按七徽再挑弦。顺便说一句，我下周离职的事只留在私聊，别在群里提。",
                    actor="user-helper",
                    private=True,
                    clock=harness.clock,
                )
            )
            await harness.drain()
            await rt.send_next()

            h_answered = db.execute(
                "SELECT state,reply_summary FROM yy_interest_help_requests WHERE id=?",
                (hrow["id"],),
            ).fetchone()
            assert h_answered["state"] == "answered"
            assert "七徽" in h_answered["reply_summary"]
            assert "离职" not in h_answered["reply_summary"]
            assert "只留在私聊" not in h_answered["reply_summary"]

            assert await rt.life.run_next() is True
            review_req_json = json.dumps(harness.http.requests[-1], ensure_ascii=False)
            assert "七徽" in review_req_json
            assert "离职" not in review_req_json
            assert "只留在私聊" not in review_req_json
            assert "退社" not in review_req_json

            ret = db.execute(
                "SELECT experience_summary FROM yy_interest_result_returns WHERE desire_id=? AND help_request_id=?",
                (desire_id, hrow["id"]),
            ).fetchone()
            assert ret is not None
            assert "七徽" in ret["experience_summary"]
            assert "离职" not in ret["experience_summary"]
            assert "只留在私聊" not in ret["experience_summary"]
        finally:
            await harness.close()

    asyncio.run(run())
