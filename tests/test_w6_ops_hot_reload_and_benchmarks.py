"""Offline tests for W6: Hot config apply, ring log buffer, DB self-check, waterfall diagnostics & benchmarks."""

from __future__ import annotations

import asyncio
import hashlib
import json
import sqlite3
from pathlib import Path
from types import SimpleNamespace
from uuid import uuid4

import pytest

from astrbot_plugin_yingying_core import mvp0
from astrbot_plugin_yingying_core.activity_view import (
    build_diagnostic_report,
    read_activity,
    read_prompt_cache_stats,
    read_turn_waterfall,
)
from astrbot_plugin_yingying_core.contracts import Actor, EvidenceRef, InputEvent
from astrbot_plugin_yingying_core.delivery import SpeechRequest
from astrbot_plugin_yingying_core.log_buffer import DEFAULT_LOG_CAPACITY, RingLogBuffer
from astrbot_plugin_yingying_core.media_review_jobs import has_media_review_tables
from astrbot_plugin_yingying_core.settings_view import (
    CONFIG_PRESETS,
    HOT_CONFIG_FIELDS,
    classify_profile_changes,
    probe_model_capabilities,
)
from astrbot_plugin_yingying_core.store import Repository, StoreError
from benchmarks.bench_group_scheduling import run_group_scheduling_benchmark
from benchmarks.bench_media_review import run_media_review_benchmark
from benchmarks.bench_memory_recall import run_memory_recall_benchmark
from test_m2_plugin_memory import profile as make_m2_profile
from test_m3x_qq_native import FAKE_CLIENT, SCOPE, construct, receive
from test_settings_view import setup_view


def test_w6_dead_capabilities_removed_and_060_migration_retained():
    assert not hasattr(mvp0, "CAPABILITIES")
    migrations_dir = Path(__file__).resolve().parent.parent / "migrations"
    all_sql = sorted(migrations_dir.glob("*.sql"))
    assert len(all_sql) >= 60
    assert all_sql[59].name == "060_w5_scheduling_and_breakers.sql"


def test_w6_hot_cold_config_classification_and_atomic_hot_apply_preserves_inflight_jobs(
    tmp_path, monkeypatch
):
    rt, binding, deletions, _, platform = construct(
        tmp_path,
        monkeypatch,
        groups=("group-456",),
        m4_groups=("group-456",),
        m5_enabled=True,
        unlimited=True,
    )

    async def start_rt():
        await rt.start(deletion_manifest=deletions, legacy_writers_stopped=True)

    asyncio.run(start_rt())
    try:
        path = tmp_path / "profile.json"
        core, load, save = setup_view(path, enabled=True)
        core.context.get_platform_inst = lambda _: platform
        core.runtime = rt

        assert has_media_review_tables(rt.repository.connection)
        pref = rt.payloads.stage(scope=SCOPE, text="video link")
        ev_mr = asyncio.run(
            rt.ingress.accept(
                InputEvent(
                    command_id="ing-mr-1",
                    scope=SCOPE,
                    kind="message",
                    occurred_at=rt.clock(),
                    actor=Actor(platform_instance="official", account_id="u1", kind="member"),
                    payload_ref=pref,
                    digest=hashlib.sha256(b"video link").hexdigest(),
                    external_message_id="ext-mr-1",
                )
            )
        )
        with rt.repository.transaction() as conn:
            conn.execute(
                "INSERT INTO yy_media_review_jobs(id,revision,scope,account_id,source_evidence_id,source_evidence_revision,media_platform,media_key,request_text,mode,status,dedup_key,notify_on_complete,created_at,updated_at) "
                "VALUES('mr-inflight',1,?,?,?,1,'bilibili','BV1xx','watch','full','running','mr-inflight-dedup',0,?,?)",
                (SCOPE, "u1", ev_mr.evidence_id, rt.clock(), rt.clock()),
            )

        snap = load()
        assert set(CONFIG_PRESETS) == {"steady_chat", "natural_companion", "full_exploration"}
        assert "expression_fast_path_enabled" in snap["config_hot_fields"]
        assert "models" not in snap["config_hot_fields"]
        assert snap["model_probe"]["text"]["supports_tools"] is True

        # Cold change classification stays pending=True
        prof_a = rt.release_profile
        prof_cold = prof_a.model_copy(update={"m4_enabled": False, "m4_groups": ()})
        cls_cold = classify_profile_changes(prof_a, prof_cold)
        assert cls_cold["can_hot_apply"] is False
        assert "m4_enabled" in cls_cold["cold_fields"]

        # Hot-only update atomically updates runtime without pending reload or interrupting mr-inflight
        res_hot = save(
            {
                "revision": snap["revision"],
                "scene_prompts_enabled": True,
                "scene_prompts": {"group": "热生效测试：{speaker_name}"},
                "expression_fast_path_enabled": True,
                "expression_fallback_to_main_enabled": True,
                "proactive_circuit_breaker_enabled": True,
            }
        )
        assert res_hot["status"] == "success"
        data = res_hot["data"]
        assert data["hot_reload"]["applied"] is True
        assert set(data["hot_reload"]["hot_fields"]) == {
            "scene_prompts_enabled",
            "scene_prompts",
            "expression_fast_path_enabled",
            "expression_fallback_to_main_enabled",
            "proactive_circuit_breaker_enabled",
        }
        assert data["pending"] is False
        assert rt.release_profile.expression_fast_path_enabled is True
        assert rt.delivery.proactive_breaker_enabled is True
        assert rt.scene_prompts.snapshot()["active"]["group"]["source"] == "custom"

        mr_row = rt.repository.connection.execute(
            "SELECT status FROM yy_media_review_jobs WHERE id='mr-inflight'"
        ).fetchone()
        assert mr_row["status"] == "running"

        audit_hot = rt.repository.connection.execute(
            "SELECT reason_code FROM yy_audit WHERE reason_code='HOT_CONFIG_APPLIED'"
        ).fetchall()
        assert len(audit_hot) == 1
    finally:
        asyncio.run(rt.close())


def test_w6_ring_log_buffer_routes_waterfall_diagnostics_and_prompt_cache_stats(
    tmp_path, monkeypatch
):
    buf = RingLogBuffer()
    assert buf.capacity == DEFAULT_LOG_CAPACITY
    for i in range(DEFAULT_LOG_CAPACITY + 50):
        buf.record(
            "ERROR" if i % 10 == 0 else "INFO",
            f"entry #{i}",
            source="test",
            scope=SCOPE if i % 2 == 0 else "other/scope",
            code="HOT_CONFIG_APPLIED" if i == DEFAULT_LOG_CAPACITY + 10 else None,
            timestamp_ms=1_000_000 + i,
        )
    all_q = buf.query(limit=500)
    assert all_q["total"] == DEFAULT_LOG_CAPACITY
    assert all_q["items"][0]["seq"] == DEFAULT_LOG_CAPACITY + 50
    err_q = buf.query(level="ERROR", scope=SCOPE, limit=200)
    assert all(item["level"] == "ERROR" and item["scope"] == SCOPE for item in err_q["items"])
    kw_q = buf.query(keyword="HOT_CONFIG_APPLIED", limit=10)
    assert len(kw_q["items"]) == 1

    rt, binding, deletions, _, platform = construct(
        tmp_path,
        monkeypatch,
        groups=("group-456",),
        m4_groups=("group-456",),
        unlimited=True,
    )
    asyncio.run(rt.start(deletion_manifest=deletions, legacy_writers_stopped=True))
    try:
        rt.log_buffer.record("INFO", "diagnostic log line", source="diag", scope=SCOPE)
        path = tmp_path / "profile.json"
        core, load, _ = setup_view(path, enabled=True)
        core.context.get_platform_inst = lambda _: platform
        core.runtime = rt
        view = core.context.register_web_api
        _ = view

        # Check SettingsView helper methods directly & async routes registered on context
        sv = None
        # Obtain registered SettingsView instance from test_settings_view helper
        handlers = {}
        ctx = SimpleNamespace(
            register_web_api=lambda route, handler, methods, _: handlers.update(
                {(route, methods[0]): handler}
            ),
            get_platform_inst=lambda _: platform,
            get_config=lambda: {},
        )
        from test_lifecycle import plugin_class

        core2 = plugin_class()(ctx, {"mvp0_profile_path": str(path), "enabled": True})
        core2.runtime = rt
        assert ("/astrbot_plugin_yingying_core/logs", "GET") in handlers
        assert ("/astrbot_plugin_yingying_core/diagnostics", "GET") in handlers
        sv = handlers[("/astrbot_plugin_yingying_core/logs", "GET")].__self__

        logs_res = asyncio.run(sv.logs())
        assert logs_res["status"] == "success"
        assert logs_res["data"]["items"][0]["message"] == "diagnostic log line"

        # Seed a model call + settled call attempt with cached_tokens for waterfall & cache metrics
        now = rt.clock()
        pref = rt.payloads.stage(scope=SCOPE, text="hello waterfall")
        ev_wf = asyncio.run(
            rt.ingress.accept(
                InputEvent(
                    command_id="ing-wf-1",
                    scope=SCOPE,
                    kind="message",
                    occurred_at=now,
                    actor=Actor(platform_instance="official", account_id="u1", kind="member"),
                    payload_ref=pref,
                    digest=hashlib.sha256(b"hello waterfall").hexdigest(),
                    external_message_id="ext-wf-1",
                )
            )
        )
        with rt.repository.transaction() as conn:
            conn.execute(
                "INSERT INTO yy_model_calls(id,revision,created_at,updated_at,root_task_id,purpose,profile,provider_id,model_requested,scope,request_digest,state,usage_json,started_at,ended_at) "
                "VALUES('mc-1',1,?,?,?,'chat','m2-chat-v1','provider','deepseek-flash',?,?,'completed','{}',?,?)",
                (now, now, ev_wf.job_id, SCOPE, "2" * 64, now, now + 120),
            )
            conn.execute(
                "INSERT INTO yy_reservations(id,revision,created_at,updated_at,bucket_refs_json,owner_id,amount,state,expires_at,settled_amount) "
                "VALUES('res-1',1,?,?,'[]','att-1',100,'settled',?,100)",
                (now, now, now + 60_000),
            )
            usage_json = json.dumps(
                {
                    "prompt_tokens": 1000,
                    "completion_tokens": 50,
                    "total_tokens": 1050,
                    "prompt_tokens_details": {"cached_tokens": 600},
                }
            )
            conn.execute(
                "INSERT INTO yy_call_attempts(id,revision,created_at,updated_at,call_id,attempt_no,state,reservation_id,request_digest,input_est,output_cap,actual_usage_json) "
                "VALUES('att-1',1,?,?,'mc-1',1,'settled','res-1',?,1000,128,?)",
                (now, now, "3" * 64, usage_json),
            )

        cache_stats = read_prompt_cache_stats(rt.repository.connection)
        assert cache_stats["sample_attempts"] == 1
        assert cache_stats["total_prompt_tokens"] == 1000
        assert cache_stats["cached_prompt_tokens"] == 600
        assert cache_stats["cache_hit_ratio"] == 0.6

        waterfalls = read_turn_waterfall(rt, job_id=ev_wf.job_id)
        assert len(waterfalls) == 1
        wf = waterfalls[0]
        assert wf["stages"]["ingress"]["evidence_id"] == ev_wf.evidence_id
        assert wf["stages"]["decision_and_model"]["model_calls"][0]["usage"]["cached_tokens"] == 600

        diag = build_diagnostic_report(rt)
        assert "现象：" in diag["text"]
        assert "账本证据：" in diag["text"]
        assert "建议调整：" in diag["text"]
        diag_res = asyncio.run(sv.diagnostics())
        assert diag_res["status"] == "success" and diag_res["data"]["report"] is not None

        # Verify read_activity remains strictly read-only
        ver_before = rt.repository.connection.execute("PRAGMA data_version").fetchone()[0]
        act = read_activity(rt)
        ver_after = rt.repository.connection.execute("PRAGMA data_version").fetchone()[0]
        assert ver_before == ver_after
        assert act["prompt_cache_stats"]["cache_hit_ratio"] == 0.6
        assert len(act["turn_waterfalls"]) >= 1
    finally:
        asyncio.run(rt.close())


def test_w6_db_health_corruption_read_only_lock_and_low_disk_maintenance_deferral(
    tmp_path, monkeypatch
):
    # 1. Corrupt DB detection -> mark_corrupt + PRAGMA query_only + DB_CORRUPT_READ_ONLY
    repo = Repository(tmp_path / "corrupt_test.sqlite3")
    repo.migrate(now_ms=1_000_000)
    try:
        health = repo.check_health(quick_check_fn=lambda _conn: ["*** in database main ***"])
        assert health["ok"] is False
        assert health["status"] == "corrupt"
        assert repo.corrupt is True
        with pytest.raises(StoreError, match="DB_CORRUPT_READ_ONLY"):
            with repo.transaction():
                pass
    finally:
        repo.close()

    # 2. Startup blocks when quick_check fails
    bad_dir = tmp_path / "rt_bad"
    bad_dir.mkdir(parents=True, exist_ok=True)
    rt_bad, _, deletions_bad, _, _ = construct(
        bad_dir,
        monkeypatch,
        groups=("group-456",),
        unlimited=True,
    )
    monkeypatch.setattr(
        rt_bad.repository,
        "check_health",
        lambda **_kwargs: (
            rt_bad.repository.mark_corrupt("simulated corruption")
            or {
                "ok": False,
                "status": "corrupt",
                "reason": "simulated corruption",
                "free_bytes": 10**9,
                "disk_low": False,
                "min_free_bytes": 50 * 1024 * 1024,
            }
        ),
    )
    with pytest.raises(StoreError, match="DB_CORRUPT_READ_ONLY"):
        asyncio.run(
            rt_bad.start(deletion_manifest=deletions_bad, legacy_writers_stopped=True)
        )
    assert rt_bad.state == "corrupt"
    rt_bad.repository.close()

    # 3. Low disk skips background maintenance safely with WARN log
    low_dir = tmp_path / "rt_low"
    low_dir.mkdir(parents=True, exist_ok=True)
    rt_low, _, deletions_low, _, _ = construct(
        low_dir,
        monkeypatch,
        groups=("group-456",),
        unlimited=True,
    )
    asyncio.run(rt_low.start(deletion_manifest=deletions_low, legacy_writers_stopped=True))
    try:
        monkeypatch.setattr(
            rt_low.repository,
            "check_health",
            lambda **_kwargs: {
                "ok": False,
                "status": "disk_low",
                "reason": "DISK_SPACE_LOW",
                "free_bytes": 1024,
                "disk_low": True,
                "min_free_bytes": 50 * 1024 * 1024,
            },
        )
        assert rt_low.schedule_maintenance() is None
        warns = rt_low.log_buffer.query(level="WARN", keyword="DISK_SPACE_LOW")
        assert len(warns["items"]) >= 1
    finally:
        asyncio.run(rt_low.close())


def test_w6_frontend_assets_and_three_benchmark_gates(tmp_path):
    settings_dir = Path(__file__).resolve().parents[1] / "views" / "盈盈面板"
    s_html = (settings_dir / "index.html").read_text(encoding="utf-8")
    s_js = (settings_dir / "settings.js").read_text(encoding="utf-8")
    for token in (
        "preset-steady_chat",
        "preset-natural_companion",
        "preset-full_exploration",
        "settings-search",
        "model-probe-summary",
        "prompt-cache-summary",
    ):
        assert token in s_html
    for token in (
        "data-preset",
        "settings-search",
        "model-probe-summary",
        "prompt-cache-summary",
    ):
        assert token in s_js
    assert "applyPresetValues" in s_js
    assert "filterSettingsByQuery" in s_js
    assert "hot_reload" in s_js

    act_dir = Path(__file__).resolve().parents[1] / "views" / "盈盈面板"
    a_html = (act_dir / "index.html").read_text(encoding="utf-8")
    a_js = (act_dir / "activity.js").read_text(encoding="utf-8")
    for token in ("db-health-alert", "turn-waterfall-section", "turn-waterfalls"):
        assert token in a_html
    for token in ("db-health-alert", "turn-waterfalls"):
        assert token in a_js

    # Run all 3 solidified offline benchmark gates
    mem_res = run_memory_recall_benchmark(tmp_path / "bench_mem")
    sched_res = run_group_scheduling_benchmark(tmp_path / "bench_sched")
    media_res = run_media_review_benchmark(tmp_path / "bench_media")
    for snap in (mem_res, sched_res, media_res):
        encoded = json.dumps(snap, ensure_ascii=False)
        assert encoded
        assert snap["passed"] is True, f"benchmark failed: {snap}"
