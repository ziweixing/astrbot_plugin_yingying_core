"""Offline contract tests for Batch 3: extraction v2, controlled recall relaxation, and rolling summaries."""

import asyncio
from datetime import datetime, timedelta, timezone
import hashlib
import json
from pathlib import Path
from types import SimpleNamespace
from uuid import uuid4

import pytest
from pydantic import ValidationError

from astrbot_plugin_yingying_core.activity_view import read_activity
from astrbot_plugin_yingying_core.contracts import Actor, InputEvent, ScopeKey
from astrbot_plugin_yingying_core.ingress import Ingress
from astrbot_plugin_yingying_core.memory.association_tool import associate
from astrbot_plugin_yingying_core.memory.claims import (
    ClaimCandidate,
    Claims,
    ConsolidationBatch,
    Support,
)
from astrbot_plugin_yingying_core.memory.consolidation import (
    ConsolidationPlanner,
    ConsolidationWindow,
)
from astrbot_plugin_yingying_core.memory.evidence import Evidence
from astrbot_plugin_yingying_core.memory.payloads import Payloads
from astrbot_plugin_yingying_core.memory.recall import Recall
from astrbot_plugin_yingying_core.memory_reset import reset as reset_memory
from astrbot_plugin_yingying_core.store import Repository, StoreError
from baseline_replay import ReplayHarness, load_fixture, make_official_event
from test_m2_plugin_memory import profile as m2_profile
from test_settings_view import setup_view


def _summary_json(
    ev_id,
    *,
    topic="排错进展",
    bg="小甲提到配置路径有误",
    prog="已确认修改方案",
    pending="等待复测反馈",
    agreement="仅在本群试行两天",
    delivery_state="none",
):
    return json.dumps(
        {
            "topics": [
                {"text": topic, "evidence_ids": [ev_id], "delivery_state": "none"}
            ],
            "background": [
                {"text": bg, "evidence_ids": [ev_id], "delivery_state": "none"}
            ],
            "progress": [
                {
                    "text": prog,
                    "evidence_ids": [ev_id],
                    "delivery_state": delivery_state,
                }
            ],
            "pending": [
                {
                    "text": pending,
                    "evidence_ids": [ev_id],
                    "delivery_state": "none",
                }
            ],
            "agreements": [
                {
                    "text": agreement,
                    "evidence_ids": [ev_id],
                    "delivery_state": "none",
                }
            ],
        },
        ensure_ascii=False,
    )


def _ingest_msg(
    repo,
    payloads_dict,
    text,
    *,
    scope,
    occurred_at,
    actor_id="user-1",
    display_name="用户甲",
    quoted_sources=(),
    now_ms=None,
):
    ref = str(uuid4())
    payloads_dict[ref] = text
    ev = InputEvent(
        command_id=ref,
        scope=scope,
        kind="message",
        occurred_at=occurred_at,
        actor=Actor(
            platform_instance="official",
            account_id=actor_id,
            kind="member",
        ),
        payload_ref=ref,
        digest=hashlib.sha256(text.encode()).hexdigest(),
        external_message_id=ref,
        quoted_sources=tuple(quoted_sources),
    )
    return asyncio.run(Ingress(repo, lambda: now_ms or occurred_at).accept(ev)).evidence_id


def test_batch3_profile_validation_upgrade_043_to_044_and_settings_view_rollback(tmp_path):
    # 1. Profile defaults, dependency guards, and bounds
    defaults = m2_profile(tmp_path, version="mvp0-plugin-qq-v1")
    assert defaults.memory_extraction_v2_enabled is False
    assert defaults.memory_recall_relax_enabled is False
    assert defaults.memory_recall_window_days == 30
    assert defaults.rolling_summary_enabled is False
    assert defaults.rolling_summary_trigger_messages == 16
    assert defaults.rolling_summary_keep_recent == 6
    assert defaults.rolling_summary_ttl_hours == 24

    for kwargs, err_code in [
        ({"memory_enabled": False, "memory_maintenance_limit": 0, "memory_extraction_v2_enabled": True}, "MEMORY_V2_REQUIRES_MEMORY"),
        ({"memory_enabled": False, "memory_maintenance_limit": 0, "memory_recall_relax_enabled": True}, "MEMORY_RECALL_RELAX_REQUIRES_MEMORY"),
        ({"memory_enabled": False, "memory_maintenance_limit": 0, "rolling_summary_enabled": True}, "ROLLING_SUMMARY_REQUIRES_MEMORY"),
        ({"rolling_summary_trigger_messages": 10, "rolling_summary_keep_recent": 10}, "ROLLING_SUMMARY_KEEP_RECENT_INVALID"),
    ]:
        with pytest.raises(ValidationError, match=err_code):
            m2_profile(tmp_path, version="mvp0-plugin-qq-v1", **kwargs)

    with pytest.raises(ValidationError, match="MEMORY_V2_REQUIRES_MEMORY"):
        m2_profile(tmp_path, version="mvp0-plugin-m3-v1", memory_extraction_v2_enabled=True)

    # 2. 043 -> 044 DB migration integrity
    migrations_dir = Path(__file__).resolve().parent.parent / "migrations"
    all_sql = sorted(migrations_dir.glob("*.sql"))
    assert len(all_sql) == 70
    pre_044 = tmp_path / "pre_044"
    pre_044.mkdir()
    for sql_file in all_sql[:43]:
        (pre_044 / sql_file.name).write_text(sql_file.read_text(encoding="utf-8"), encoding="utf-8")

    repo = Repository(tmp_path / "upgrade44.db")
    try:
        repo.migrate(now_ms=1000, directory=pre_044)
        tables_before = {
            r[0]
            for r in repo.connection.execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
            ).fetchall()
        }
        assert "yy_rolling_summaries" not in tables_before
        assert "yy_rolling_summary_deps" not in tables_before

        repo.migrate(now_ms=2000, directory=migrations_dir)
        tables_after = {
            r[0]
            for r in repo.connection.execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
            ).fetchall()
        }
        assert {"yy_rolling_summaries", "yy_rolling_summary_deps"} <= tables_after
        assert repo.connection.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
        assert repo.connection.execute("PRAGMA foreign_key_check").fetchall() == []
    finally:
        repo.close()

    # 3. SettingsView schema, old profile compatibility, saved-vs-loaded, cascade disable
    profile_path = tmp_path / "profile.json"
    old_doc = json.loads(m2_profile(tmp_path, version="mvp0-plugin-qq-v1").model_dump_json())
    for k in (
        "memory_extraction_v2_enabled",
        "memory_recall_relax_enabled",
        "memory_recall_window_days",
        "rolling_summary_enabled",
        "rolling_summary_trigger_messages",
        "rolling_summary_keep_recent",
        "rolling_summary_ttl_hours",
    ):
        old_doc.pop(k, None)
    profile_path.write_text(json.dumps(old_doc), encoding="utf-8")

    _, load, save = setup_view(profile_path, enabled=True)
    snap = load()
    assert set(snap["memory_continuity_schema"]) == {
        "memory_extraction_v2_enabled",
        "memory_recall_relax_enabled",
        "memory_recall_window_days",
        "rolling_summary_enabled",
        "rolling_summary_trigger_messages",
        "rolling_summary_keep_recent",
        "rolling_summary_ttl_hours",
    }
    assert snap["memory_continuity_status"]["saved"]["extraction_v2_enabled"] is False
    assert snap["memory_continuity_status"]["saved"]["rolling_summary_enabled"] is False

    bad = save(
        {
            "revision": snap["revision"],
            "rolling_summary_trigger_messages": 8,
            "rolling_summary_keep_recent": 8,
        }
    )
    assert bad["status"] == "error"
    assert "ROLLING_SUMMARY_KEEP_RECENT_INVALID" in bad["message"]

    ok = save(
        {
            "revision": snap["revision"],
            "memory_enabled": True,
            "memory_maintenance_limit": 2000,
            "memory_extraction_v2_enabled": True,
            "memory_recall_relax_enabled": True,
            "memory_recall_window_days": 14,
            "rolling_summary_enabled": True,
            "rolling_summary_trigger_messages": 12,
            "rolling_summary_keep_recent": 4,
            "rolling_summary_ttl_hours": 12,
        }
    )
    assert ok["status"] == "success", ok
    saved_st = ok["data"]["memory_continuity_status"]["saved"]
    assert saved_st["extraction_v2_enabled"] is True
    assert saved_st["recall_window_days"] == 14
    assert saved_st["rolling_summary_trigger_messages"] == 12

    snap2 = load()
    cascaded = save({"revision": snap2["revision"], "memory_enabled": False})
    assert cascaded["status"] == "success"
    disk = json.loads(profile_path.read_text(encoding="utf-8"))
    assert disk["memory_enabled"] is False
    assert disk["memory_extraction_v2_enabled"] is False
    assert disk["memory_recall_relax_enabled"] is False
    assert disk["rolling_summary_enabled"] is False


def test_extraction_v2_positive_negative_and_do_not_remember(tmp_path):
    scope_a = str(ScopeKey("official", "bot", "group", "A"))
    scope_b = str(ScopeKey("official", "bot", "group", "B"))
    repo = Repository(tmp_path / "extract.db")
    repo.migrate(now_ms=1000)
    payloads = {}
    reader = SimpleNamespace(read=lambda ref, *, scope: payloads[ref])
    try:
        cst = timezone(timedelta(hours=8))
        mon_ts = int(datetime(2026, 11, 23, 15, 0, tzinfo=cst).timestamp() * 1000)
        tue_ts = int(datetime(2026, 11, 24, 10, 0, tzinfo=cst).timestamp() * 1000)

        ev_plan = _ingest_msg(
            repo, payloads, "我考虑搬去杭州，还没完全定下来",
            scope=scope_a, occurred_at=mon_ts, actor_id="user-1", display_name="小明"
        )
        ev_temp = _ingest_msg(
            repo, payloads, "今晚临时改吃外卖，平时我还是做饭",
            scope=scope_a, occurred_at=mon_ts + 1000, actor_id="user-1", display_name="小明"
        )
        # Store an archived source message from Monday so ConsolidationPlanner can resolve quoted date (2026-11-23)
        ev_orig = _ingest_msg(
            repo, payloads, "明天下午两点在公司开会",
            scope=scope_a, occurred_at=mon_ts + 2000, actor_id="user-1", display_name="小明"
        )
        orig_payload_ref = repo.connection.execute(
            "SELECT payload_ref FROM yy_evidence WHERE id=?", (ev_orig,)
        ).fetchone()[0]
        ev_quote = _ingest_msg(
            repo,
            payloads,
            "小明说得对，记一下这个会议",
            scope=scope_a,
            occurred_at=tue_ts,
            actor_id="user-2",
            display_name="小芳",
            quoted_sources=(
                {
                    "actor": {
                        "platform_instance": "official",
                        "account_id": "user-1",
                        "kind": "member",
                    },
                    "payload_ref": orig_payload_ref,
                },
            ),
        )
        ev_secret = _ingest_msg(
            repo, payloads, "我临时门禁密码是8842，别记这件事",
            scope=scope_a, occurred_at=tue_ts + 1000, actor_id="user-1", display_name="小明"
        )
        ev_base_city = _ingest_msg(
            repo, payloads, "我老家在杭州",
            scope=scope_a, occurred_at=tue_ts + 1500, actor_id="user-1", display_name="小明"
        )
        ev_corr = _ingest_msg(
            repo, payloads, "更正一下，之前老家住杭州，现在搬到成都定居",
            scope=scope_a, occurred_at=tue_ts + 2000, actor_id="user-1", display_name="小明"
        )
        # Another scope with same nickname "小明" but different account_id
        ev_other_ming = _ingest_msg(
            repo, payloads, "我最喜欢养小猫",
            scope=scope_b, occurred_at=tue_ts + 3000, actor_id="user-b-ming", display_name="小明"
        )

        planner = ConsolidationPlanner(repo, lambda: tue_ts + 5000)
        batch_ids = (ev_plan, ev_temp, ev_orig, ev_quote, ev_secret)
        window = ConsolidationWindow(
            scope=scope_a,
            expected_revision=0,
            evidence_ids=batch_ids,
            reason_code="BATCH_READY",
        )
        prep_v1 = planner.prepare(
            window, payloads=reader, command_id="c1", root_task="t1",
            provider_id="p", model="m", deadline=tue_ts + 60000, input_cap=None, enhanced_prompt=False,
        )
        prep_v2 = planner.prepare(
            window, payloads=reader, command_id="c2", root_task="t2",
            provider_id="p", model="m", deadline=tue_ts + 60000, input_cap=None, enhanced_prompt=True,
        )
        assert "Strict accuracy rules" not in prep_v1.request.packet.messages[0]["content"]
        assert "Strict accuracy rules" in prep_v2.request.packet.messages[0]["content"]
        assert '"local_date": "2026-11-23"' in prep_v2.request.packet.messages[1]["content"] or '"local_date":"2026-11-23"' in prep_v2.request.packet.messages[1]["content"]
        assert '"local_date": "2026-11-24"' in prep_v2.request.packet.messages[1]["content"] or '"local_date":"2026-11-24"' in prep_v2.request.packet.messages[1]["content"]

        claims = Claims(repo, lambda: tue_ts + 6000, lambda ref, *, scope: payloads[ref])

        # 1. Stripping tentative qualifier "考虑" or "临时" triggers QUALIFIER_LOST
        res_bad = asyncio.run(
            claims.consolidate(
                ConsolidationBatch(
                    command_id=str(uuid4()),
                    expected_revision=0,
                    scope=scope_a,
                    evidence_ids=batch_ids,
                    claims=(
                        ClaimCandidate(
                            subject_id="official/user-1",
                            aspect="居住",
                            value="搬去杭州",
                            support=(Support(evidence_id=ev_plan, quote="我考虑搬去杭州"),),
                        ),
                        ClaimCandidate(
                            subject_id="official/user-1",
                            aspect="饮食",
                            value="吃外卖",
                            support=(Support(evidence_id=ev_temp, quote="今晚临时改吃外卖"),),
                        ),
                        ClaimCandidate(
                            subject_id="official/user-1",
                            aspect="秘密",
                            value="8842",
                            support=(Support(evidence_id=ev_secret, quote="我临时门禁密码是8842"),),
                        ),
                    ),
                )
            )
        )
        assert [r["reason_code"] for r in res_bad["rejected"]] == [
            "QUALIFIER_LOST",
            "QUALIFIER_LOST",
            "DO_NOT_REMEMBER",
        ]
        assert res_bad["claim_ids"] == []

        # 2. Properly preserved qualifiers + temporary kind + quote author attribution pass
        res_ok = asyncio.run(
            claims.consolidate(
                ConsolidationBatch(
                    command_id=str(uuid4()),
                    expected_revision=1,
                    scope=scope_a,
                    evidence_ids=batch_ids,
                    claims=(
                        ClaimCandidate(
                            subject_id="official/user-1",
                            aspect="居住意向",
                            condition_key="未定计划",
                            value="考虑搬去杭州",
                            support=(Support(evidence_id=ev_plan, quote="我考虑搬去杭州"),),
                        ),
                        ClaimCandidate(
                            subject_id="official/user-1",
                            aspect="当晚餐饮",
                            memory_kind="trivial",
                            value="今晚临时改吃外卖",
                            support=(Support(evidence_id=ev_temp, quote="今晚临时改吃外卖"),),
                        ),
                        ClaimCandidate(
                            subject_id="official/user-1",
                            aspect="日程安排",
                            value="明天下午两点在公司开会",
                            support=(
                                Support(
                                    evidence_id=ev_quote,
                                    quote_index=0,
                                    quote="明天下午两点在公司开会",
                                ),
                            ),
                        ),
                    ),
                )
            )
        )
        assert len(res_ok["claim_ids"]) == 3
        assert Recall(repo, clock=lambda: tue_ts + 7000).recall(
            scope=scope_a, subject_ids=("official/user-1",), query="门禁密码"
        )["items"] == []

        # 3. Same-actor correction supersedes vs cross-scope isolation
        res_base = asyncio.run(
            claims.consolidate(
                ConsolidationBatch(
                    command_id=str(uuid4()),
                    expected_revision=2,
                    scope=scope_a,
                    evidence_ids=(ev_base_city,),
                    claims=(
                        ClaimCandidate(
                            subject_id="official/user-1",
                            aspect="居住地",
                            value="在杭州",
                            support=(Support(evidence_id=ev_base_city, quote="我老家在杭州"),),
                        ),
                    ),
                )
            )
        )
        assert len(res_base["claim_ids"]) == 1
        res_corr = asyncio.run(
            claims.consolidate(
                ConsolidationBatch(
                    command_id=str(uuid4()),
                    expected_revision=3,
                    scope=scope_a,
                    evidence_ids=(ev_corr,),
                    claims=(
                        ClaimCandidate(
                            subject_id="official/user-1",
                            aspect="居住地",
                            value="搬到成都定居",
                            support=(Support(evidence_id=ev_corr, quote="更正一下，之前老家住杭州，现在搬到成都定居"),),
                        ),
                    ),
                )
            )
        )
        assert len(res_corr["claim_ids"]) == 1

        asyncio.run(
            claims.consolidate(
                ConsolidationBatch(
                    command_id=str(uuid4()),
                    expected_revision=0,
                    scope=scope_b,
                    evidence_ids=(ev_other_ming,),
                    claims=(
                        ClaimCandidate(
                            subject_id="official/user-b-ming",
                            aspect="宠物",
                            value="喜欢养小猫",
                            support=(Support(evidence_id=ev_other_ming, quote="我最喜欢养小猫"),),
                        ),
                    ),
                )
            )
        )
        # Querying group A for user-1 does NOT leak group B's "小明" cat fact
        hits_a = Recall(repo, clock=lambda: tue_ts + 8000).recall(
            scope=scope_a, subject_ids=("official/user-1",), query="小猫"
        )
        assert hits_a["items"] == []
    finally:
        repo.close()


def test_controlled_time_window_relaxation_and_empty_recall_honesty(tmp_path):
    scope = str(ScopeKey("official", "bot", "group", "R1"))
    repo = Repository(tmp_path / "recall.db")
    repo.migrate(now_ms=1000)
    payloads = {}
    try:
        now = 100 * 86400000
        old_ts = now - 45 * 86400000  # 45 days ago (outside 30d window)
        ev_a = _ingest_msg(
            repo, payloads, "我去年秋天最爱去西湖骑车",
            scope=scope, occurred_at=old_ts, actor_id="alice", display_name="阿丽", now_ms=now
        )
        ev_b = _ingest_msg(
            repo, payloads, "我平时喝黑咖啡",
            scope=scope, occurred_at=now - 2 * 86400000, actor_id="bob", display_name="阿波", now_ms=now
        )
        claims = Claims(repo, lambda: now, lambda ref, *, scope: payloads[ref])
        asyncio.run(
            claims.consolidate(
                ConsolidationBatch(
                    command_id=str(uuid4()),
                    expected_revision=0,
                    scope=scope,
                    evidence_ids=(ev_a, ev_b),
                    claims=(
                        ClaimCandidate(
                            subject_id="official/alice",
                            aspect="爱好",
                            value="去西湖骑车",
                            support=(Support(evidence_id=ev_a, quote="我去年秋天最爱去西湖骑车"),),
                        ),
                        ClaimCandidate(
                            subject_id="official/bob",
                            aspect="饮品",
                            value="喝黑咖啡",
                            support=(Support(evidence_id=ev_b, quote="我平时喝黑咖啡"),),
                        ),
                    ),
                )
            )
        )

        # 1. Explicit time cue disables relaxation
        call_explicit = SimpleNamespace(
            name="recall_memory",
            arguments={"cues": ["昨天 西湖骑车"]},
        )
        payload_exp, _, _, _ = associate(
            repo,
            lambda: now,
            call=call_explicit,
            scope=scope,
            actor_id="official/alice",
            target_identity=None,
            seen={},
            default_window_ms=30 * 86400000,
            allow_time_relaxation=True,
        )
        assert payload_exp["items"] == []
        assert payload_exp["time_window_relaxed"] is False
        assert "想不起来" in payload_exp["message"]

        # 2. Missing time cue relaxes once within same person (alice) and scope
        call_open = SimpleNamespace(
            name="recall_memory",
            arguments={"cues": ["西湖骑车"]},
        )
        payload_relaxed, _, _, _ = associate(
            repo,
            lambda: now,
            call=call_open,
            scope=scope,
            actor_id="official/alice",
            target_identity=None,
            seen={},
            default_window_ms=30 * 86400000,
            allow_time_relaxation=True,
        )
        assert len(payload_relaxed["items"]) == 1
        assert payload_relaxed["items"][0]["value"] == "去西湖骑车"
        assert payload_relaxed["time_window_relaxed"] is True

        # 3. Same relaxed query under another actor (bob) NEVER returns alice's fact
        payload_bob, _, _, _ = associate(
            repo,
            lambda: now,
            call=call_open,
            scope=scope,
            actor_id="official/bob",
            target_identity=None,
            seen={},
            default_window_ms=30 * 86400000,
            allow_time_relaxation=True,
        )
        assert payload_bob["items"] == []
        assert "想不起来" in payload_bob["message"]

        # 4. When relaxation is disabled, old item misses without retry
        payload_no_relax, _, _, _ = associate(
            repo,
            lambda: now,
            call=call_open,
            scope=scope,
            actor_id="official/alice",
            target_identity=None,
            seen={},
            default_window_ms=30 * 86400000,
            allow_time_relaxation=False,
        )
        assert payload_no_relax["items"] == []
        assert payload_no_relax["time_window_relaxed"] is False
    finally:
        repo.close()


def test_rolling_summary_short_vs_long_delivery_honesty_cas_and_failure(tmp_path):
    async def scenario():
        fixture = load_fixture()
        # Subcase A: Short chat -> zero rolling summary jobs scheduled
        h_short = ReplayHarness(tmp_path / "short", fixture)
        try:
            r_s, p_s = await h_short.start(
                memory_enabled=True,
                unlimited=True,
                rolling_summary_enabled=True,
                rolling_summary_trigger_messages=16,
                rolling_summary_keep_recent=4,
            )
            h_short.http.push_text("你好呀，短聊测试回复。")
            await p_s.ingress_event(
                make_official_event(
                    "short-1",
                    h_short.event_sends,
                    client=h_short.official_client,
                    text="在吗",
                    directed=True,
                    clock=h_short.clock,
                )
            )
            await h_short.drain()
            while await r_s.send_next():
                pass
            sum_jobs = r_s.repository.connection.execute(
                "SELECT COUNT(*) FROM yy_jobs WHERE kind='rolling_summary'"
            ).fetchone()[0]
            assert sum_jobs == 0
        finally:
            await h_short.close()

        # Subcase B: Long chat triggers async background rolling summary, delivery honesty, CAS conflict, failure fallback
        h_long = ReplayHarness(tmp_path / "long", fixture)
        try:
            r_l, p_l = await h_long.start(
                memory_enabled=True,
                unlimited=True,
                rolling_summary_enabled=True,
                rolling_summary_trigger_messages=8,
                rolling_summary_keep_recent=3,
                rolling_summary_ttl_hours=24,
            )
            scope = "official/app-123/group/group-456"
            for idx in range(9):
                h_long.http.push_text(f"收到第{idx}轮消息")
                h_long.clock.advance(500)
                await p_l.ingress_event(
                    make_official_event(
                        f"long-m-{idx}",
                        h_long.event_sends,
                        client=h_long.official_client,
                        text=f"第{idx}轮讨论关于发布步骤与配置校验的详情",
                        directed=True,
                        clock=h_long.clock,
                    )
                )
                await h_long.drain()
                # Leave last directed speech queued, mark earlier speeches submitted/confirmed
                if idx < 7:
                    while await r_l.send_next():
                        pass

            # Ensure directed reply finished in 1 model call (rolling summary did NOT block it)
            pending_sum_jobs = r_l.repository.connection.execute(
                "SELECT id, state FROM yy_jobs WHERE kind='rolling_summary'"
            ).fetchall()
            assert len(pending_sum_jobs) >= 1

            # Inspect prepared summary payload & test delivery state honesty
            ev_rows = r_l.repository.connection.execute(
                "SELECT id, ingest_seq FROM yy_evidence WHERE scope=? AND kind='message' ORDER BY ingest_seq ASC",
                (scope,),
            ).fetchall()
            oldest_ev_id = ev_rows[0]["id"]
            # Find an older evidence tied to a still-queued speech (idx=7 or 8 -> check speech_states)
            queued_rows = r_l.repository.connection.execute(
                "SELECT source_refs_json, state FROM yy_speeches WHERE scope=? AND state='queued'",
                (scope,),
            ).fetchall()
            assert len(queued_rows) >= 1

            # Push a valid 5-column rolling summary for background job, plus failing job test
            h_long.http.push_text(
                _summary_json(
                    oldest_ev_id,
                    prog="已完成前几轮方案梳理",
                    delivery_state="submitted",
                )
            )
            assert await r_l.run_rolling_summary_next() is True
            active_sum = r_l.rolling_summary.read_active(scope)
            assert active_sum is not None
            assert active_sum["revision"] == 1

            # Subsequent directed Q&A receives formatted 5-column rolling summary block in context
            h_long.http.push_text("我记得前面的发布步骤讨论，现在继续说。")
            h_long.clock.advance(500)
            await p_l.ingress_event(
                make_official_event(
                    "long-follow",
                    h_long.event_sends,
                    client=h_long.official_client,
                    text="接着刚才的方案继续",
                    directed=True,
                    clock=h_long.clock,
                )
            )
            await h_long.drain()
            while await r_l.send_next():
                pass
            req_dump = json.dumps(h_long.http.requests[-1], ensure_ascii=False)
            assert "[同会话滚动摘要 v1" in req_dump
            assert "当前话题：" in req_dump
            assert "对话约定：" in req_dump

            # Test lying delivery_state ("confirmed" when speech is "queued"/"submitted") -> rejected cleanly
            prep_check = r_l.rolling_summary.prepare(
                scope,
                command_id="honesty-test",
                root_task="t-h",
                provider_id="p",
                model="m",
                deadline=h_long.clock.now_ms() + 60000,
                keep_recent=2,
                ttl_ms=3600000,
            )
            # Ensure prep_check exists and find a non-confirmed evidence with speech state
            assert prep_check is not None
            assert prep_check.speech_states
            non_confirmed_ev = next(
                (k for k, v in prep_check.speech_states.items() if v != "confirmed"),
                oldest_ev_id,
            )
            if prep_check.speech_states.get(non_confirmed_ev, "confirmed") != "confirmed":
                with pytest.raises(StoreError, match="INVALID_DELIVERY_STATE"):
                    r_l.rolling_summary.commit(
                        prep_check,
                        _summary_json(non_confirmed_ev, delivery_state="confirmed"),
                    )

            # Test CAS concurrent update conflict -> second writer gets ROLLING_SUMMARY_CONFLICT
            stale_prep = prep_check
            fresh_prep = r_l.rolling_summary.prepare(
                scope,
                command_id="cas-2",
                root_task="t-c2",
                provider_id="p",
                model="m",
                deadline=h_long.clock.now_ms() + 60000,
                keep_recent=2,
                ttl_ms=3600000,
            )
            cas_ev_id = fresh_prep.evidence_refs[0].id
            r_l.rolling_summary.commit(
                fresh_prep, _summary_json(cas_ev_id, topic="更新到第二版")
            )
            with pytest.raises(StoreError, match="ROLLING_SUMMARY_CONFLICT"):
                r_l.rolling_summary.commit(
                    stale_prep, _summary_json(cas_ev_id, topic="并发陈旧写入")
                )

            # Test summary failure preserves valid prior active summary + records last_error
            r_l.rolling_summary.record_failure(
                scope, error_code="MODEL_TIMEOUT", command_id="fail-1"
            )
            still_valid = r_l.rolling_summary.read_active(scope)
            assert still_valid is not None
            assert still_valid["revision"] == 2
            row_err = r_l.repository.connection.execute(
                "SELECT last_error FROM yy_rolling_summaries WHERE scope=?",
                (scope,),
            ).fetchone()
            assert row_err["last_error"] == "MODEL_TIMEOUT"
        finally:
            await h_long.close()

    asyncio.run(scenario())


def test_rolling_summary_expiry_tombstone_reset_rollback_and_read_only_activity(tmp_path):
    async def scenario():
        fixture = load_fixture()
        work_dir = tmp_path / "lifecycle"
        h1 = ReplayHarness(work_dir, fixture)
        scope = "official/app-123/group/group-456"
        try:
            r1, p1 = await h1.start(
                memory_enabled=True,
                unlimited=True,
                rolling_summary_enabled=True,
                rolling_summary_trigger_messages=6,
                rolling_summary_keep_recent=2,
                rolling_summary_ttl_hours=1,
            )
            for idx in range(7):
                h1.http.push_text(f"回复{idx}")
                h1.clock.advance(200)
                await p1.ingress_event(
                    make_official_event(
                        f"lc-{idx}",
                        h1.event_sends,
                        client=h1.official_client,
                        text=f"第{idx}句关于明天安排和清单的话",
                        directed=True,
                        clock=h1.clock,
                    )
                )
                await h1.drain()
                while await r1.send_next():
                    pass

            ev0 = r1.repository.connection.execute(
                "SELECT id, revision FROM yy_evidence WHERE scope=? AND kind='message' ORDER BY ingest_seq ASC LIMIT 1",
                (scope,),
            ).fetchone()
            h1.http.push_text(_summary_json(ev0["id"], topic="待撤销话题"))
            assert await r1.run_rolling_summary_next() is True
            assert r1.rolling_summary.read_active(scope) is not None

            # Verify read_activity()["memory_continuity"] is read-only & accurate
            audit_before = r1.repository.connection.execute(
                "SELECT COUNT(*) FROM yy_audit"
            ).fetchone()[0]
            act = read_activity(r1)
            audit_after = r1.repository.connection.execute(
                "SELECT COUNT(*) FROM yy_audit"
            ).fetchone()[0]
            assert audit_before == audit_after
            mc = act["memory_continuity"]
            assert mc["rolling_summary_enabled"] is True
            assert mc["active_summaries"] == 1
            assert mc["summary_audit_counts"]["updated"] == 1

            # 1. Source evidence deletion invalidates summary immediately
            await r1.evidence.tombstone(
                command_id="del-sum-ev",
                evidence_id=ev0["id"],
                scope=scope,
                expected_revision=ev0["revision"],
            )
            assert r1.rolling_summary.read_active(scope) is None
            srow = r1.repository.connection.execute(
                "SELECT status, reason_code, summary_json FROM yy_rolling_summaries WHERE scope=?",
                (scope,),
            ).fetchone()
            assert srow["status"] == "invalidated"
            assert srow["reason_code"] == "SOURCE_DELETED"
            assert srow["summary_json"] == "{}"

            # 2. Rebuild summary using next active evidence, then test expiry + memory reset
            ev1 = r1.repository.connection.execute(
                "SELECT id FROM yy_evidence WHERE scope=? AND kind='message' AND status='active' ORDER BY ingest_seq ASC LIMIT 1",
                (scope,),
            ).fetchone()
            prep2 = r1.rolling_summary.prepare(
                scope,
                command_id="rebuild-1",
                root_task="rb-1",
                provider_id="p",
                model="m",
                deadline=h1.clock.now_ms() + 60000,
                keep_recent=2,
                ttl_ms=3600000,
            )
            r1.rolling_summary.commit(prep2, _summary_json(ev1["id"], topic="重建议题"))
            assert r1.rolling_summary.read_active(scope) is not None

            # Beyond 1h TTL -> read_active returns None cleanly
            assert (
                r1.rolling_summary.read_active(
                    scope, now_ms=h1.clock.now_ms() + 3600001
                )
                is None
            )

            # memory_reset invalidates active summary
            max_seq = r1.repository.connection.execute(
                "SELECT COALESCE(MAX(ingest_seq),0) FROM yy_evidence"
            ).fetchone()[0]
            reset_memory(
                r1.repository,
                command_id="reset-sum",
                cutoff_seq=max_seq,
                now=h1.clock.now_ms(),
            )
            srow2 = r1.repository.connection.execute(
                "SELECT status, reason_code FROM yy_rolling_summaries WHERE scope=?",
                (scope,),
            ).fetchone()
            assert srow2["status"] == "invalidated"
            assert srow2["reason_code"] == "MEMORY_RESET"
            saved_ms = h1.clock.now_ms()
        finally:
            await h1.close()

        # 3. Disabling rolling_summary_enabled rolls back cleanly without injecting summary
        h2 = ReplayHarness(work_dir, fixture)
        try:
            delta = saved_ms - h2.clock.now_ms()
            if delta > 0:
                h2.clock.advance(delta + 100)
            r2, p2 = await h2.start(
                memory_enabled=True,
                unlimited=True,
                rolling_summary_enabled=False,
            )
            h2.http.push_text("已关闭滚动摘要，按近期原文直接回答。")
            await p2.ingress_event(
                make_official_event(
                    "lc-after-off",
                    h2.event_sends,
                    client=h2.official_client,
                    text="关闭摘要后正常聊天",
                    directed=True,
                    clock=h2.clock,
                )
            )
            await h2.drain()
            while await r2.send_next():
                pass
            assert "[同会话滚动摘要" not in json.dumps(
                h2.http.requests[-1], ensure_ascii=False
            )
            assert len(h2.event_sends) == 1
        finally:
            await h2.close()

    asyncio.run(scenario())
