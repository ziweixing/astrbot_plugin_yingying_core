"""Offline contract & replay tests for Batch 6: group expressions (D10), reminder cards (D14) & memory admin (D16)."""

import asyncio
import json
import sqlite3
from datetime import datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from zoneinfo import ZoneInfo

import pytest
from pydantic import ValidationError

from astrbot_plugin_yingying_core.activity_view import (
    read_activity,
    read_turn_diagnostics,
)
from astrbot_plugin_yingying_core.memory.recall import Recall
from astrbot_plugin_yingying_core.memory_management import (
    correct_claim,
    preview_duplicate_memories,
    read_managed_memories,
    revoke_claim,
)
from astrbot_plugin_yingying_core.memory_reset import reset as memory_reset
from astrbot_plugin_yingying_core.people_view import apply_people_operation, read_people
from astrbot_plugin_yingying_core.settings_view import SettingsView
from astrbot_plugin_yingying_core.store import Repository, StoreError
from baseline_replay import (
    ReplayHarness,
    load_fixture,
    make_official_event,
)
from test_m2_plugin_memory import profile as m2_profile
from test_settings_view import setup_view

TZ = ZoneInfo("Asia/Shanghai")


def _attach_admin_capability(runtime):
    if getattr(runtime, "person_admin_capability", None) is None:
        runtime.person_admin_capability = object()
    return SettingsView(
        SimpleNamespace(
            config={"enabled": True},
            runtime=runtime,
            lifecycle_error=None,
            startup=None,
        )
    )


def test_personalization_admin_profile_migration_047_and_settings_cascade(tmp_path):
    # Profile validation
    with pytest.raises(ValidationError, match="PERSONALIZATION_ADMIN_QQ_ONLY"):
        m2_profile(tmp_path, version="mvp0-plugin-m3-v1", group_expression_enabled=True)
    with pytest.raises(ValidationError, match="PERSONALIZATION_ADMIN_QQ_ONLY"):
        m2_profile(tmp_path, version="mvp0-plugin-m3-v1", memory_management_view_enabled=True)
    with pytest.raises(ValidationError, match="REMINDER_CARD_REQUIRES_M5"):
        m2_profile(
            tmp_path,
            version="mvp0-plugin-qq-v1",
            m5_enabled=False,
            reminder_confirm_card_enabled=True,
        )
    with pytest.raises(ValidationError):
        m2_profile(tmp_path, version="mvp0-plugin-qq-v1", group_expression_max_phrases=6)
    with pytest.raises(ValidationError):
        m2_profile(tmp_path, version="mvp0-plugin-qq-v1", reminder_draft_ttl_ms=1000)

    # Migration 046 -> 047 & append-only audit triggers
    migrations_dir = Path(__file__).resolve().parent.parent / "migrations"
    all_sql = sorted(migrations_dir.glob("*.sql"))
    assert len(all_sql) == 70
    pre_047 = tmp_path / "pre_047"
    pre_047.mkdir()
    for sql_file in all_sql[:46]:
        (pre_047 / sql_file.name).write_text(sql_file.read_text(encoding="utf-8"), encoding="utf-8")

    repo = Repository(tmp_path / "upgrade47.db")
    try:
        repo.migrate(now_ms=1000, directory=pre_047)
        before_tables = {
            r[0]
            for r in repo.connection.execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
            ).fetchall()
        }
        assert "yy_group_expressions" not in before_tables
        assert "yy_reminder_drafts" not in before_tables
        assert "yy_memory_management_audit" not in before_tables

        repo.migrate(now_ms=2000, directory=migrations_dir)
        after_tables = {
            r[0]
            for r in repo.connection.execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
            ).fetchall()
        }
        assert {
            "yy_group_expressions",
            "yy_reminder_drafts",
            "yy_memory_management_audit",
        } <= after_tables
        assert repo.connection.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
        assert repo.connection.execute("PRAGMA foreign_key_check").fetchall() == []
    finally:
        repo.close()

    # SettingsView old profile load, save, and m5_enabled=False cascade
    profile_path = tmp_path / "profile.json"
    old_doc = json.loads(m2_profile(tmp_path, version="mvp0-plugin-qq-v1", m5_enabled=True).model_dump_json())
    for k in (
        "group_expression_enabled",
        "group_expression_max_phrases",
        "reminder_confirm_card_enabled",
        "reminder_draft_ttl_ms",
        "memory_management_view_enabled",
    ):
        old_doc.pop(k, None)
    profile_path.write_text(json.dumps(old_doc), encoding="utf-8")

    _, load, save = setup_view(profile_path, enabled=True)
    snap = load()
    assert snap["personalization_admin_status"]["saved"] == {
        "group_expression_enabled": False,
        "group_expression_max_phrases": 3,
        "reminder_confirm_card_enabled": False,
        "reminder_draft_ttl_ms": 600000,
        "memory_management_view_enabled": False,
    }
    assert set(snap["personalization_admin_schema"]) == {
        "group_expression_enabled",
        "group_expression_max_phrases",
        "reminder_confirm_card_enabled",
        "reminder_draft_ttl_ms",
        "memory_management_view_enabled",
    }

    res = save(
        {
            "revision": snap["revision"],
            "group_expression_enabled": True,
            "group_expression_max_phrases": 2,
            "reminder_confirm_card_enabled": True,
            "reminder_draft_ttl_ms": 900000,
            "memory_management_view_enabled": True,
        }
    )
    assert res["status"] == "success"
    snap2 = load()
    assert snap2["personalization_admin_status"]["saved"]["reminder_confirm_card_enabled"] is True

    # Closing m5_enabled must automatically cascade reminder_confirm_card_enabled to False
    res_off = save({"revision": snap2["revision"], "m5_enabled": False})
    assert res_off["status"] == "success"
    snap3 = load()
    assert snap3["settings"]["m5_enabled"] is False
    assert snap3["personalization_admin_status"]["saved"]["reminder_confirm_card_enabled"] is False


def test_d10_group_expression_isolation_filters_source_revocation_and_persona_preservation(tmp_path):
    async def run():
        fixture = load_fixture()
        harness = ReplayHarness(tmp_path / "d10", fixture)
        try:
            runtime, plugin = await harness.start(
                unlimited=True,
                memory_enabled=True,
                group_expression_enabled=True,
                group_expression_max_phrases=1,
            )
            _attach_admin_capability(runtime)
            db = runtime.repository.connection
            g1 = "official/app-123/group/group-456"
            g2 = "official/app-123/group/group-789"

            # Seed one message per group as provenance
            harness.http.push_text("收到群1消息。")
            await plugin.ingress_event(
                make_official_event(
                    "g1-src-1",
                    harness.event_sends,
                    client=harness.official_client,
                    group="group-456",
                    text="我们群说的摸鱼券是指下班前抽一张免加班券",
                    directed=True,
                    clock=harness.clock,
                )
            )
            harness.http.push_text("收到群2消息。")
            await plugin.ingress_event(
                make_official_event(
                    "g2-src-1",
                    harness.event_sends,
                    client=harness.official_client,
                    group="group-789",
                    text="我们群说的摸鱼券是指周末打游戏的双倍局券",
                    directed=True,
                    clock=harness.clock,
                )
            )
            await harness.drain()
            while await runtime.send_next():
                pass
            ev_g1 = db.execute(
                "SELECT id FROM yy_evidence WHERE scope=? AND external_id='g1-src-1'", (g1,)
            ).fetchone()["id"]
            ev_g2 = db.execute(
                "SELECT id FROM yy_evidence WHERE scope=? AND external_id='g2-src-1'", (g2,)
            ).fetchone()["id"]

            # 1. Profanity and personal nicknames must be rejected cleanly
            with pytest.raises(StoreError, match="GROUP_EXPRESSION_PROFANITY_DENIED"):
                apply_people_operation(
                    runtime,
                    {
                        "op": "upsert_group_expression",
                        "scope": g1,
                        "kind": "phrase",
                        "term": "真是傻逼",
                        "meaning": "粗口测试",
                        "verification_ref": "test-profanity",
                    },
                )
            with pytest.raises(StoreError, match="GROUP_EXPRESSION_NICKNAME_DENIED"):
                apply_people_operation(
                    runtime,
                    {
                        "op": "upsert_group_expression",
                        "scope": g1,
                        "kind": "phrase",
                        "term": "小胖",
                        "meaning": "给某群友取的外号",
                        "is_personal_nickname": True,
                        "verification_ref": "test-nickname",
                    },
                )
            with pytest.raises(StoreError, match="GROUP_EXPRESSION_NICKNAME_DENIED"):
                apply_people_operation(
                    runtime,
                    {
                        "op": "upsert_group_expression",
                        "scope": g1,
                        "kind": "glossary",
                        "term": "@阿林",
                        "meaning": "针对个人的外号",
                        "verification_ref": "test-at-nick",
                    },
                )

            # 2. Same term "摸鱼券" with distinct meanings in g1 vs g2, plus 2 curated phrases in g1 (max_phrases=1)
            expr_g1_gloss = apply_people_operation(
                runtime,
                {
                    "op": "upsert_group_expression",
                    "scope": g1,
                    "kind": "glossary",
                    "term": "摸鱼券",
                    "meaning": "下班前抽一张免加班券",
                    "scene": "日常闲聊",
                    "source_evidence_id": ev_g1,
                    "verification_ref": "curate-g1-gloss",
                },
            )
            apply_people_operation(
                runtime,
                {
                    "op": "upsert_group_expression",
                    "scope": g1,
                    "kind": "phrase",
                    "term": "先去领券啦",
                    "meaning": "轻松收尾去休息",
                    "scene": "下班闲聊",
                    "verification_ref": "curate-g1-phrase-1",
                },
            )
            apply_people_operation(
                runtime,
                {
                    "op": "upsert_group_expression",
                    "scope": g1,
                    "kind": "phrase",
                    "term": "稳稳接住这波",
                    "meaning": "夸人靠谱时的短句",
                    "scene": "日常打气",
                    "verification_ref": "curate-g1-phrase-2",
                },
            )
            apply_people_operation(
                runtime,
                {
                    "op": "upsert_group_expression",
                    "scope": g2,
                    "kind": "glossary",
                    "term": "摸鱼券",
                    "meaning": "周末打游戏的双倍局券",
                    "scene": "游戏开黑",
                    "source_evidence_id": ev_g2,
                    "verification_ref": "curate-g2-gloss",
                },
            )

            # Group 1 prompt gets g1 glossary + at most 1 phrase, keeps Yingying's default persona, never leaks g2
            harness.http.push_text("知道呀，下班前轻松一下挺好的。")
            await plugin.ingress_event(
                make_official_event(
                    "g1-ask",
                    harness.event_sends,
                    client=harness.official_client,
                    group="group-456",
                    text="今天能拿摸鱼券吗？",
                    directed=True,
                    clock=harness.clock,
                )
            )
            await harness.drain()
            await runtime.send_next()
            g1_sys = harness.http.requests[-1]["messages"][0]["content"]
            assert "trusted fixture persona" in g1_sys
            assert "保持盈盈自己原本的人设与自然口吻" in g1_sys
            assert "下班前抽一张免加班券" in g1_sys
            assert "周末打游戏的双倍局券" not in g1_sys
            # Strict max_phrases=1 enforcement
            assert g1_sys.count("——") == 1

            # Group 2 prompt gets ONLY g2 meaning; Private chat gets NO group expressions
            harness.http.push_text("周末开黑券确实好玩。")
            await plugin.ingress_event(
                make_official_event(
                    "g2-ask",
                    harness.event_sends,
                    client=harness.official_client,
                    group="group-789",
                    text="晚上用摸鱼券吗？",
                    directed=True,
                    clock=harness.clock,
                )
            )
            await harness.drain()
            await runtime.send_next()
            g2_sys = harness.http.requests[-1]["messages"][0]["content"]

            harness.http.push_text("私聊按原人设正常聊。")
            await plugin.ingress_event(
                make_official_event(
                    "priv-ask",
                    harness.event_sends,
                    client=harness.official_client,
                    private=True,
                    text="在忙什么呢？",
                    directed=True,
                    clock=harness.clock,
                )
            )
            await harness.drain()
            await runtime.send_next()
            priv_sys = harness.http.requests[-1]["messages"][0]["content"]
            assert "周末打游戏的双倍局券" in g2_sys
            assert "下班前抽一张免加班券" not in g2_sys
            assert "先去领券啦" not in g2_sys
            assert "摸鱼券" not in priv_sys

            # 3. Source evidence tombstone immediately invalidates the bound group expression
            ev_rev = db.execute("SELECT revision FROM yy_evidence WHERE id=?", (ev_g1,)).fetchone()["revision"]
            await runtime.evidence.tombstone(
                command_id="del-g1-src",
                evidence_id=ev_g1,
                scope=g1,
                expected_revision=ev_rev,
            )
            assert (
                db.execute(
                    "SELECT status FROM yy_group_expressions WHERE id=?",
                    (expr_g1_gloss["id"],),
                ).fetchone()["status"]
                == "source_invalidated"
            )
            harness.http.push_text("嗯嗯？怎么了？")
            await plugin.ingress_event(
                make_official_event(
                    "g1-after-tombstone",
                    harness.event_sends,
                    client=harness.official_client,
                    group="group-456",
                    text="再聊聊刚才的事",
                    directed=True,
                    clock=harness.clock,
                )
            )
            await harness.drain()
            await runtime.send_next()
            assert "下班前抽一张免加班券" not in harness.http.requests[-1]["messages"][0]["content"]

            # 4. Closing toggle rolls back to vanilla persona while keeping remaining curated records readable
            runtime.release_profile = runtime.release_profile.model_copy(
                update={"group_expression_enabled": False}
            )
            harness.http.push_text("好呀！")
            await plugin.ingress_event(
                make_official_event(
                    "g2-after-off",
                    harness.event_sends,
                    client=harness.official_client,
                    group="group-789",
                    text="还记得摸鱼券吗",
                    directed=True,
                    clock=harness.clock,
                )
            )
            await harness.drain()
            await runtime.send_next()
            assert harness.http.requests[-1]["messages"][0]["content"].split("\n", 1)[0] == "trusted fixture persona"
            assert len(runtime.group_expressions.list_active(g2)) == 1

            # 5. Memory reset invalidates sourced expressions cleanly
            cutoff = db.execute("SELECT COALESCE(max(ingest_seq),0) FROM yy_evidence").fetchone()[0]
            memory_reset(runtime.repository, command_id="b6-reset", cutoff_seq=cutoff, now=harness.clock.now_ms())
            assert runtime.group_expressions.list_active(g2) == []
        finally:
            await harness.close()

    asyncio.run(run())


def test_d14_reminder_confirmation_card_missing_time_requester_gate_restart_and_m5_lifecycle(tmp_path):
    async def run():
        fixture = load_fixture()
        harness = ReplayHarness(tmp_path / "d14", fixture)
        harness2 = None
        try:
            start_kwargs = dict(
                unlimited=True,
                m5_enabled=True,
                reminder_confirm_card_enabled=True,
                reminder_draft_ttl_ms=600_000,
            )
            runtime, plugin = await harness.start(**start_kwargs)
            db = runtime.repository.connection
            grp = "official/app-123/group/group-456"

            # 1. Missing-time NL request -> awaiting_time follow-up prompt (nothing registered yet)
            await plugin.ingress_event(
                make_official_event(
                    "r-missing-1",
                    harness.event_sends,
                    client=harness.official_client,
                    group="group-456",
                    actor="requester-1",
                    text="明天提醒我交周报",
                    directed=True,
                    clock=harness.clock,
                )
            )
            await harness.drain()
            assert (await runtime.send_next())["state"] == "submitted"
            assert "什么时候提醒你" in harness.event_sends[-1]["text"]
            assert db.execute("SELECT COUNT(*) FROM yy_reminders").fetchone()[0] == 0

            # Other member cannot hijack the awaiting draft; requester follows up with clock time -> card rendered
            await plugin.ingress_event(
                make_official_event(
                    "r-missing-time",
                    harness.event_sends,
                    client=harness.official_client,
                    group="group-456",
                    actor="requester-1",
                    text="下午3点半",
                    directed=True,
                    clock=harness.clock,
                )
            )
            await harness.drain()
            await runtime.send_next()
            card_reply = harness.event_sends[-1]["text"]
            draft_row = db.execute("SELECT * FROM yy_reminder_drafts ORDER BY created_at DESC LIMIT 1").fetchone()
            assert draft_row["state"] == "pending_confirm"
            assert "Asia/Shanghai" in card_reply
            assert draft_row["id"] in card_reply and "交周报" in card_reply
            expected_dt = (datetime.fromtimestamp(harness.clock.now_ms() / 1000, TZ) + timedelta(days=1)).date()
            due_dt = datetime.fromtimestamp(draft_row["due_at"] / 1000, TZ)
            assert (due_dt.year, due_dt.month, due_dt.day, due_dt.hour, due_dt.minute) == (
                expected_dt.year,
                expected_dt.month,
                expected_dt.day,
                15,
                30,
            )

            # 2. Unauthorized third party CANNOT confirm or edit the draft
            await plugin.ingress_event(
                make_official_event(
                    "r-intruder",
                    harness.event_sends,
                    client=harness.official_client,
                    group="group-456",
                    actor="other-member-9",
                    text=f"确认提醒 {draft_row['id']}",
                    directed=True,
                    clock=harness.clock,
                )
            )
            await harness.drain()
            await runtime.send_next()
            assert "只有原请求人本人" in harness.event_sends[-1]["text"]
            assert db.execute("SELECT COUNT(*) FROM yy_reminders").fetchone()[0] == 0

            # 3. Edit draft -> then close & reopen (real restart) -> confirm twice (at most 1 M5 reminder!)
            await plugin.ingress_event(
                make_official_event(
                    "r-edit-1",
                    harness.event_sends,
                    client=harness.official_client,
                    group="group-456",
                    actor="requester-1",
                    text=f"修改草稿 {draft_row['id']} 明天 16:00 内容 交周报与复盘",
                    directed=True,
                    clock=harness.clock,
                )
            )
            await harness.drain()
            await runtime.send_next()
            assert "交周报与复盘" in harness.event_sends[-1]["text"]

            saved_now = harness.clock.now_ms()
            await harness.close()
            harness2 = ReplayHarness(harness.workdir, fixture)
            harness2.clock.advance(max(1000, saved_now + 5000 - harness2.clock.now_ms()))
            runtime2, plugin2 = await harness2.start(**start_kwargs)
            db2 = runtime2.repository.connection

            # Confirm twice sequentially from original requester after restart
            for idx in (1, 2):
                await plugin2.ingress_event(
                    make_official_event(
                        f"r-confirm-{idx}",
                        harness2.event_sends,
                        client=harness2.official_client,
                        group="group-456",
                        actor="requester-1",
                        text=f"确认提醒 {draft_row['id']}",
                        directed=True,
                        clock=harness2.clock,
                    )
                )
                await harness2.drain()
                await runtime2.send_next()
            assert db2.execute("SELECT COUNT(*) FROM yy_reminders").fetchone()[0] == 1
            assert "不会重复登记" in harness2.event_sends[-1]["text"]
            rem_row = db2.execute("SELECT * FROM yy_reminders").fetchone()
            assert rem_row["body"] == "交周报与复盘" and rem_row["state"] == "scheduled"

            # 4. Existing M5 reschedule, due dispatch, and user acknowledgement work identically
            await plugin2.ingress_event(
                make_official_event(
                    "r-resched",
                    harness2.event_sends,
                    client=harness2.official_client,
                    group="group-456",
                    actor="requester-1",
                    text=f"改期提醒 {rem_row['id']} 10分钟后",
                    directed=True,
                    clock=harness2.clock,
                )
            )
            await harness2.drain()
            await runtime2.send_next()
            assert "已改期提醒" in harness2.event_sends[-1]["text"]

            harness2.clock.advance(610_000, runtime2)
            assert runtime2.tick_reminders() == 1
            notice_send = await runtime2.send_next()
            assert notice_send["state"] == "submitted"
            assert any("交周报与复盘" in str(x["chain"]) for x in harness2.context_sends)

            await plugin2.ingress_event(
                make_official_event(
                    "r-ack",
                    harness2.event_sends,
                    client=harness2.official_client,
                    group="group-456",
                    actor="requester-1",
                    text=f"确认收到提醒 {rem_row['id']}",
                    directed=True,
                    clock=harness2.clock,
                )
            )
            await harness2.drain()
            await runtime2.send_next()
            assert (
                db2.execute(
                    "SELECT state FROM yy_reminders WHERE id=?", (rem_row["id"],)
                ).fetchone()[0]
                == "acknowledged"
            )

            # 5. Draft cancel, TTL expiry, and source deletion
            await plugin2.ingress_event(
                make_official_event(
                    "r-cancel-src",
                    harness2.event_sends,
                    client=harness2.official_client,
                    group="group-456",
                    actor="requester-1",
                    text="两小时后提醒我买咖啡",
                    directed=True,
                    clock=harness2.clock,
                )
            )
            await plugin2.ingress_event(
                make_official_event(
                    "r-expire-src",
                    harness2.event_sends,
                    client=harness2.official_client,
                    group="group-456",
                    actor="requester-1",
                    text="明天下午2点提醒我拿快递",
                    directed=True,
                    clock=harness2.clock,
                )
            )
            await plugin2.ingress_event(
                make_official_event(
                    "r-tomb-src",
                    harness2.event_sends,
                    client=harness2.official_client,
                    group="group-456",
                    actor="requester-1",
                    text="后天上午10点半提醒我喂猫",
                    directed=True,
                    clock=harness2.clock,
                )
            )
            await harness2.drain()
            while await runtime2.send_next():
                pass
            draft_cancel = db2.execute(
                "SELECT id FROM yy_reminder_drafts WHERE body LIKE '%买咖啡%'"
            ).fetchone()["id"]
            draft_expire = db2.execute(
                "SELECT id FROM yy_reminder_drafts WHERE body LIKE '%拿快递%'"
            ).fetchone()["id"]
            draft_tomb = db2.execute(
                "SELECT id,source_evidence_id FROM yy_reminder_drafts WHERE body LIKE '%喂猫%'"
            ).fetchone()

            await plugin2.ingress_event(
                make_official_event(
                    "r-do-cancel",
                    harness2.event_sends,
                    client=harness2.official_client,
                    group="group-456",
                    actor="requester-1",
                    text=f"取消草稿 {draft_cancel}",
                    directed=True,
                    clock=harness2.clock,
                )
            )
            await harness2.drain()
            await runtime2.send_next()
            assert (
                db2.execute(
                    "SELECT state FROM yy_reminder_drafts WHERE id=?", (draft_cancel,)
                ).fetchone()["state"]
                == "cancelled"
            )

            ev_tomb = db2.execute(
                "SELECT revision FROM yy_evidence WHERE id=?",
                (draft_tomb["source_evidence_id"],),
            ).fetchone()["revision"]
            await runtime2.evidence.tombstone(
                command_id="tomb-draft",
                evidence_id=draft_tomb["source_evidence_id"],
                scope=grp,
                expected_revision=ev_tomb,
            )
            assert (
                db2.execute(
                    "SELECT state FROM yy_reminder_drafts WHERE id=?", (draft_tomb["id"],)
                ).fetchone()["state"]
                == "source_invalidated"
            )

            harness2.clock.advance(700_000, runtime2)
            await plugin2.ingress_event(
                make_official_event(
                    "r-confirm-expired",
                    harness2.event_sends,
                    client=harness2.official_client,
                    group="group-456",
                    actor="requester-1",
                    text=f"确认提醒 {draft_expire}",
                    directed=True,
                    clock=harness2.clock,
                )
            )
            await harness2.drain()
            await runtime2.send_next()
            assert "已过期" in harness2.event_sends[-1]["text"]
            assert db2.execute("SELECT COUNT(*) FROM yy_reminders").fetchone()[0] == 1

            # 6. Turning off card toggle rolls back cleanly while fixed commands keep working
            runtime2.release_profile = runtime2.release_profile.model_copy(
                update={"reminder_confirm_card_enabled": False}
            )
            await plugin2.ingress_event(
                make_official_event(
                    "r-fixed-ok",
                    harness2.event_sends,
                    client=harness2.official_client,
                    group="group-456",
                    actor="requester-1",
                    text="10分钟后提醒我伸懒腰",
                    directed=True,
                    clock=harness2.clock,
                )
            )
            await harness2.drain()
            await runtime2.send_next()
            await plugin2.ingress_event(
                make_official_event(
                    "r-fixed-fallback",
                    harness2.event_sends,
                    client=harness2.official_client,
                    group="group-456",
                    actor="requester-1",
                    text="明天提醒我买菜",
                    directed=True,
                    clock=harness2.clock,
                )
            )
            await harness2.drain()
            await runtime2.send_next()
            assert db2.execute("SELECT COUNT(*) FROM yy_reminders").fetchone()[0] == 2
            assert "请提供明确时间" in harness2.event_sends[-1]["text"]
        finally:
            await harness.close()
            if harness2 is not None:
                await harness2.close()

    asyncio.run(run())


def test_d16_memory_management_six_fields_duplicate_preview_audit_sync_and_rollback(tmp_path):
    async def run():
        fixture = load_fixture()
        harness = ReplayHarness(tmp_path / "d16", fixture)
        try:
            runtime, plugin = await harness.start(
                unlimited=True,
                memory_enabled=True,
                audience_isolation_enabled=True,
                rolling_summary_enabled=True,
                memory_management_view_enabled=True,
            )
            view = _attach_admin_capability(runtime)
            db = runtime.repository.connection
            scope = "official/app-123/group/group-456"
            other_scope = "official/app-123/group/group-789"

            # Seed source evidence, active rolling summary, projection, and claims (including legacy dict claim & duplicate candidate)
            harness.http.push_text("记下饮品偏好啦。")
            await plugin.ingress_event(
                make_official_event(
                    "m-src-1",
                    harness.event_sends,
                    client=harness.official_client,
                    group="group-456",
                    actor="user-a",
                    text="阿木平时喜欢喝冰美式，也经常吃抹茶蛋糕。",
                    directed=True,
                    clock=harness.clock,
                )
            )
            harness.http.push_text("群2也收到一条。")
            await plugin.ingress_event(
                make_official_event(
                    "m-src-other",
                    harness.event_sends,
                    client=harness.official_client,
                    group="group-789",
                    actor="user-a",
                    text="789群记一下阿木喜欢绿茶。",
                    directed=True,
                    clock=harness.clock,
                )
            )
            await harness.drain()
            while await runtime.send_next():
                pass
            ev1 = db.execute(
                "SELECT id, revision FROM yy_evidence WHERE scope=? AND external_id='m-src-1'",
                (scope,),
            ).fetchone()
            ev_other = db.execute(
                "SELECT id FROM yy_evidence WHERE scope=? AND external_id='m-src-other'",
                (other_scope,),
            ).fetchone()

            now = harness.clock.now_ms()
            with runtime.repository.transaction() as conn:
                # 1. Legacy dict-encoded claim without dynamics/audience
                conn.execute(
                    "INSERT INTO yy_claims VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                    (
                        "claim-legacy",
                        1,
                        now,
                        now,
                        scope,
                        "scope",
                        "official/app-123:user-a",
                        "饮食习惯",
                        "",
                        json.dumps("喜欢微糖", ensure_ascii=False),
                        "observed",
                        "active",
                        now,
                        None,
                        None,
                        1,
                        now,
                        60,
                    ),
                )
                conn.execute(
                    "INSERT OR IGNORE INTO yy_evidence_links VALUES('claim','claim-legacy',?,'source')",
                    (ev1["id"],),
                )
                # 2. Primary claim to be corrected + projection + rolling summary + vector
                conn.execute(
                    "INSERT INTO yy_claims VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                    (
                        "claim-coffee-1",
                        1,
                        now,
                        now,
                        scope,
                        "scope",
                        "official/app-123:user-a",
                        "常喝饮品",
                        "平时",
                        json.dumps("喜欢喝冰美式", ensure_ascii=False),
                        "observed",
                        "active",
                        now,
                        None,
                        None,
                        1,
                        now,
                        80,
                    ),
                )
                conn.execute(
                    "INSERT OR IGNORE INTO yy_evidence_links VALUES('claim','claim-coffee-1',?,'source')",
                    (ev1["id"],),
                )
                conn.execute(
                    "INSERT INTO yy_claim_spans VALUES('claim-coffee-1',?,?,0,'official/app-123:user-a','喜欢喝冰美式')",
                    (ev1["id"], ev1["revision"]),
                )
                # 3. Suspected duplicate claim in same scope (same subject + aspect + condition)
                conn.execute(
                    "INSERT INTO yy_claims VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                    (
                        "claim-coffee-dup",
                        1,
                        now,
                        now,
                        scope,
                        "scope",
                        "official/app-123:user-a",
                        "常喝饮品",
                        "平时",
                        json.dumps("经常点冰美式咖啡", ensure_ascii=False),
                        "reported",
                        "active",
                        now,
                        None,
                        None,
                        1,
                        now,
                        70,
                    ),
                )
                conn.execute(
                    "INSERT OR IGNORE INTO yy_evidence_links VALUES('claim','claim-coffee-dup',?,'source')",
                    (ev1["id"],),
                )
                # 4. Dependent projection and rolling summary
                conn.execute(
                    "INSERT INTO yy_projections VALUES('proj-coffee',1,?,?,'relationship',?,'scope','official/app-123:user-a','常喝饮品：喜欢喝冰美式',?,'dig',1,'active')",
                    (now, now, scope, ev1["id"]),
                )
                conn.execute(
                    "INSERT INTO yy_projection_dependencies VALUES('proj-coffee','claim','claim-coffee-1',1)"
                )
                conn.execute(
                    "INSERT INTO yy_rolling_summaries VALUES(?,?,?,?,?,?,?,?,?,?,?,?)",
                    (
                        scope,
                        1,
                        5,
                        "active",
                        "OK",
                        '{"topic":"饮品","background":"阿木喜欢冰美式","progress":"ok","todos":"","agreements":""}',
                        json.dumps([ev1["id"]]),
                        1,
                        now + 86_400_000,
                        None,
                        now,
                        now,
                    ),
                )
                # 5. Claim in other_scope to test member role / scope authorization
                conn.execute(
                    "INSERT INTO yy_claims VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                    (
                        "claim-other-group",
                        1,
                        now,
                        now,
                        other_scope,
                        "internal",
                        "official/app-123:user-a",
                        "秘密",
                        "",
                        json.dumps({"value": "789私密信息"}, ensure_ascii=False),
                        "observed",
                        "active",
                        now,
                        None,
                        None,
                        1,
                        now,
                        50,
                    ),
                )
                conn.execute(
                    "INSERT OR IGNORE INTO yy_evidence_links VALUES('claim','claim-other-group',?,'source')",
                    (ev_other["id"],),
                )

            # A. Role/audience access control & legacy readability & 6-field structure
            with pytest.raises(StoreError, match="SCOPE_DENIED"):
                read_managed_memories(runtime, scope=None, viewer_role="member")
            member_view = read_managed_memories(runtime, scope=other_scope, viewer_role="member")
            assert member_view == []  # internal visibility hidden from member when isolated
            admin_other = read_managed_memories(runtime, scope=other_scope, viewer_role="admin")
            assert admin_other[0]["fact"]["value"] == "789私密信息"

            admin_list = read_managed_memories(runtime, scope=scope, viewer_role="admin")
            assert len(admin_list) == 3
            legacy_entry = next(m for m in admin_list if m["fact"]["claim_id"] == "claim-legacy")
            assert legacy_entry["fact"]["value"] == "喜欢微糖"
            assert set(legacy_entry) == {
                "subject",
                "fact",
                "evidence_sources",
                "applicable_scope",
                "timeliness",
                "history",
            }
            assert legacy_entry["evidence_sources"][0]["evidence_id"] == ev1["id"]
            assert legacy_entry["history"] == []

            # B. Suspected duplicates give read-only preview and never auto-merge
            changes_before_preview = db.total_changes
            previews = preview_duplicate_memories(runtime, scope=scope)
            assert db.total_changes == changes_before_preview
            assert len(previews) == 1
            assert previews[0]["requires_manual_decision"] is True
            assert {c["claim_id"] for c in previews[0]["claims"]} == {
                "claim-coffee-1",
                "claim-coffee-dup",
            }

            # C. Auth/verification/CAS failure checks before mutating
            saved_cap = runtime.person_admin_capability
            runtime.person_admin_capability = None
            assert view.people_update(
                {
                    "op": "correct_claim",
                    "claim_id": "claim-coffee-1",
                    "expected_revision": 1,
                    "new_value": "改喝低因拿铁",
                    "verification_ref": "本人群内更正",
                }
            )["message"] == "ADMIN_CAPABILITY_REQUIRED"
            runtime.person_admin_capability = saved_cap

            assert view.people_update(
                {
                    "op": "correct_claim",
                    "claim_id": "claim-coffee-1",
                    "expected_revision": 99,
                    "new_value": "改喝低因拿铁",
                    "verification_ref": "本人群内更正",
                }
            )["message"] == "CLAIM_REVISION_CONFLICT"

            # D. Audited manual correction supersedes old claim, creates traceable active claim, syncs summary/projection/recall
            corr = apply_people_operation(
                runtime,
                {
                    "op": "correct_claim",
                    "claim_id": "claim-coffee-1",
                    "expected_revision": 1,
                    "new_value": "改喝低因拿铁",
                    "verification_ref": "阿木本人说明",
                },
            )
            new_id = corr["new_claim_id"]
            assert db.execute(
                "SELECT status FROM yy_claims WHERE id='claim-coffee-1'"
            ).fetchone()["status"] == "superseded"
            assert db.execute(
                "SELECT status,supersedes_id FROM yy_claims WHERE id=?", (new_id,)
            ).fetchone()[:] == ("active", "claim-coffee-1")
            assert db.execute(
                "SELECT status FROM yy_projections WHERE id='proj-coffee'"
            ).fetchone()["status"] == "stale"
            assert db.execute(
                "SELECT status,reason_code FROM yy_rolling_summaries WHERE scope=?",
                (scope,),
            ).fetchone()[:] == ("invalidated", "MEMORY_CORRECTED")

            # Append-only trigger blocks UPDATE/DELETE on audit table
            with pytest.raises(sqlite3.DatabaseError, match="append only"):
                db.execute("UPDATE yy_memory_management_audit SET verification_ref='tamper'")
            with pytest.raises(sqlite3.DatabaseError, match="append only"):
                db.execute("DELETE FROM yy_memory_management_audit")

            # Corrected claim carries provenance + audit history and is recalled in chat
            managed_after_corr = read_managed_memories(runtime, scope=scope, include_inactive=False)
            corr_entry = next(m for m in managed_after_corr if m["fact"]["claim_id"] == new_id)
            assert corr_entry["fact"]["value"] == "改喝低因拿铁"
            assert corr_entry["evidence_sources"][0]["evidence_id"] == ev1["id"]
            assert corr_entry["history"][0]["operation"] == "correct"
            assert corr_entry["history"][0]["old_value"] == "喜欢喝冰美式"

            recall = Recall(runtime.repository, runtime.context.count_tokens, runtime.clock)
            recalled_new = recall.recall(
                scope=scope, subject_ids=("official/app-123:user-a",), query="常喝饮品"
            )
            assert any(item["claim_id"] == new_id and item["value"] == "改喝低因拿铁" for item in recalled_new["items"])
            assert all(item["claim_id"] != "claim-coffee-1" for item in recalled_new["items"])

            # E. Audited revocation synchronously clears active list, people view, rolling summary, projections, and recall
            # Add a fresh projection dependency on new_id to confirm redaction cascade too
            with runtime.repository.transaction() as conn:
                conn.execute(
                    "INSERT INTO yy_projections VALUES('proj-coffee-v2',1,?,?,'relationship',?,'scope','official/app-123:user-a','常喝饮品：改喝低因拿铁',?,'dig2',2,'active')",
                    (now, now, scope, ev1["id"]),
                )
                conn.execute(
                    "INSERT INTO yy_projection_dependencies VALUES('proj-coffee-v2','claim',?,1)",
                    (new_id,),
                )
            rev = apply_people_operation(
                runtime,
                {
                    "op": "revoke_claim",
                    "claim_id": new_id,
                    "expected_revision": 1,
                    "verification_ref": "请求撤销误记",
                },
            )
            assert rev["status"] == "redacted"
            assert db.execute(
                "SELECT text,status FROM yy_projections WHERE id='proj-coffee-v2'"
            ).fetchone()[:] == ("", "redacted")
            active_ids_after_rev = {
                m["fact"]["claim_id"]
                for m in read_managed_memories(runtime, scope=scope, include_inactive=False)
            }
            assert new_id not in active_ids_after_rev
            assert new_id not in {c["id"] for c in read_people(runtime)["claims"]}
            recalled_after_rev = recall.recall(
                scope=scope, subject_ids=("official/app-123:user-a",), query="低因拿铁"
            )
            assert recalled_after_rev["items"] == []

            # F. PeopleView & read-only ActivityView check + toggle off rollback preserves audit history
            ppl = read_people(runtime)
            assert ppl["memory_management"]["enabled"] is True
            assert len(ppl["memory_management"]["management_audit"]) == 2
            assert len(ppl["memory_management"]["duplicate_previews"]) == 0  # claim-coffee-1 superseded

            changes_before_act = db.total_changes
            act = read_activity(runtime)
            diag = read_turn_diagnostics(runtime, limit=None)
            assert db.total_changes == changes_before_act
            assert act["turn_summary"] == diag["summary"]
            assert act["personalization_admin"]["memory_management_view_enabled"] is True
            assert act["personalization_admin"]["memory_audit_counts"] == {"correct": 1, "revoke": 1}

            runtime.release_profile = runtime.release_profile.model_copy(
                update={"memory_management_view_enabled": False}
            )
            assert read_people(runtime)["memory_management"] == {"enabled": False}
            assert db.execute("SELECT COUNT(*) FROM yy_memory_management_audit").fetchone()[0] == 2
        finally:
            await harness.close()

    asyncio.run(run())
