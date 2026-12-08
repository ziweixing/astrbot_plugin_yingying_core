"""Offline contract tests for Batch 0 baseline replay, diagnostics, and static risks."""

import asyncio
import json
from pathlib import Path

from astrbot_plugin_yingying_core.activity_view import (
    read_activity,
    read_turn_diagnostics,
)
from astrbot_plugin_yingying_core.delivery import Receipt
from astrbot_plugin_yingying_core.memory_reset import reset
from baseline_replay import (
    ReplayHarness,
    load_fixture,
    make_official_event,
    run_baseline_replay,
)


def test_activity_view_turn_diagnostics_is_read_only_and_distinguishes_all_outcomes(
    tmp_path,
):
    async def run():
        fixture = load_fixture()
        harness = ReplayHarness(tmp_path / "diag", fixture)
        try:
            runtime, plugin = await harness.start(
                m4_groups=("group-456",), m5_enabled=True
            )
            db = runtime.repository.connection

            # 1. Confirmed direct reply (receipt creates tool_result evidence + ingress job)
            harness.http.push_text("确认收到啦。")
            await plugin.ingress_event(
                make_official_event(
                    "d-confirmed",
                    harness.event_sends,
                    client=harness.official_client,
                    text="在吗",
                    directed=True,
                    clock=harness.clock,
                )
            )
            await harness.drain()
            send0 = await runtime.send_next()
            attempt0 = db.execute(
                "SELECT id FROM yy_delivery_attempts WHERE speech_id=?",
                (send0["id"],),
            ).fetchone()[0]
            await runtime.delivery.record_receipt(
                Receipt(
                    command_id="d-confirm-receipt",
                    attempt_id=attempt0,
                    scope="official/app-123/group/group-456",
                    kind="confirmed",
                    occurred_at=harness.clock.now_ms(),
                    platform_message_id="plat-d-1",
                )
            )

            # 2. Submitted direct reply
            harness.http.push_text("我看到你的问题了。")
            await plugin.ingress_event(
                make_official_event(
                    "d-submitted",
                    harness.event_sends,
                    client=harness.official_client,
                    text="下一件事怎么样了",
                    directed=True,
                    clock=harness.clock,
                )
            )
            await harness.drain()
            await runtime.send_next()

            # 3. Proactive silent
            harness.http.push_json({"speak": False, "text": "", "desire": None})
            await plugin.ingress_event(
                make_official_event(
                    "p-silent",
                    harness.event_sends,
                    client=harness.official_client,
                    text="今天天气真暖和",
                    directed=False,
                    clock=harness.clock,
                )
            )
            await harness.drain()

            # 4. Proactive speak -> submitted, then second proactive hit by PROACTIVE_CIRCUIT_OPEN
            harness.http.push_json(
                {"speak": True, "text": "是挺暖和的。", "desire": None}
            )
            await plugin.ingress_event(
                make_official_event(
                    "p-speak",
                    harness.event_sends,
                    client=harness.official_client,
                    text="大家下午去哪逛？",
                    directed=False,
                    clock=harness.clock,
                )
            )
            await harness.drain()
            await runtime.send_next()

            runtime.delivery.set_proactive_breaker_enabled(True)
            for _ in range(3):
                harness.clock.advance(1000, runtime)
                runtime.delivery.record_proactive_outcome(
                    "official/app-123/group/group-456",
                    succeeded=False,
                    reason="PROACTIVE_REJECTED",
                )
            harness.clock.advance(60_000, runtime)
            await plugin.ingress_event(
                make_official_event(
                    "p-cooldown",
                    harness.event_sends,
                    client=harness.official_client,
                    text="顺路去买点水果",
                    actor="other-member",
                    directed=False,
                    clock=harness.clock,
                )
            )
            await harness.drain()

            # 5. Model failure
            harness.http.push_http_status(500)
            await plugin.ingress_event(
                make_official_event(
                    "d-model-fail",
                    harness.event_sends,
                    client=harness.official_client,
                    text="帮忙查个状态",
                    directed=True,
                    clock=harness.clock,
                )
            )
            await harness.drain(catch_store_error=True)

            # 6. M5 local reminder + due notification
            await plugin.ingress_event(
                make_official_event(
                    "d-reminder",
                    harness.event_sends,
                    client=harness.official_client,
                    text="10分钟后提醒我喝水",
                    directed=True,
                    clock=harness.clock,
                )
            )
            await harness.drain()
            await runtime.send_next()
            harness.clock.advance(600_001, runtime)
            assert runtime.tick_reminders() == 1
            await runtime.send_next()

            # 7. Queued direct reply left unsent
            harness.http.push_text("这条待发送。")
            await plugin.ingress_event(
                make_official_event(
                    "d-queued",
                    harness.event_sends,
                    client=harness.official_client,
                    text="还有别的安排吗",
                    directed=True,
                    clock=harness.clock,
                )
            )
            await harness.drain()

            # Verify strictly read-only
            changes_before = db.total_changes
            activity = read_activity(runtime)
            diagnostics = read_turn_diagnostics(runtime, limit=None)
            assert db.total_changes == changes_before

            # Exclude receipt backfill tool_result rows from turns
            by_ext = {turn["external_id"]: turn for turn in diagnostics["turns"]}
            assert set(by_ext) == {
                "d-confirmed",
                "d-submitted",
                "p-silent",
                "p-speak",
                "p-cooldown",
                "d-model-fail",
                "d-reminder",
                "d-queued",
            }
            assert by_ext["d-confirmed"]["outcome"] == "confirmed"
            assert by_ext["d-submitted"]["outcome"] == "submitted"
            assert by_ext["p-silent"]["outcome"] == "proactive_silent"
            assert by_ext["p-silent"]["m4_decision"] == "silent"
            assert by_ext["p-speak"]["outcome"] == "submitted"
            assert by_ext["p-speak"]["m4_decision"] == "speak"
            assert by_ext["p-cooldown"]["outcome"] == "rate_limited"
            assert by_ext["p-cooldown"]["reason_code"] == "PROACTIVE_CIRCUIT_OPEN"
            assert by_ext["d-model-fail"]["outcome"] == "model_failed"
            assert by_ext["d-model-fail"]["reason_code"] == "MVP0_HTTP_REJECTED"
            assert by_ext["d-reminder"]["outcome"] == "submitted"
            assert by_ext["d-reminder"]["model_call_count"] == 0
            assert by_ext["d-queued"]["outcome"] == "queued"

            summary = activity["turn_summary"]
            assert summary["confirmed"] == 1
            assert summary["submitted"] == 3
            assert summary["proactive_silent"] == 1
            assert summary["rate_limited"] == 1
            assert summary["model_failed"] == 1
            assert summary["queued"] == 1
            assert summary["local_handled"] == 1
            assert summary["notification_submitted"] == 1
            assert len(activity["notifications"]) == 1

            # Ensure raw user message text does not appear in turns projection
            dumped = json.dumps(diagnostics, ensure_ascii=False)
            assert "今天天气真暖和" not in dumped
            assert "还有别的安排吗" not in dumped

            # Reset memory cutoff hides pre-reset turns & notifications, keeps post-reset
            max_seq = db.execute(
                "SELECT COALESCE(max(ingest_seq),0) FROM yy_evidence"
            ).fetchone()[0]
            reset(
                runtime.repository,
                command_id="diag-reset",
                cutoff_seq=max_seq,
                now=harness.clock.now_ms(),
            )
            after_reset = read_turn_diagnostics(runtime, limit=None)
            assert after_reset["turns"] == []
            assert after_reset["notifications"] == []
            assert after_reset["summary"]["total_turns"] == 0
        finally:
            await harness.close()

    asyncio.run(run())


def test_batch0_replay_runs_all_scenarios_and_is_deterministic(tmp_path):
    first = run_baseline_replay(tmp_path / "run_1")
    second = run_baseline_replay(tmp_path / "run_2")

    assert first["normalized_sha256"] == second["normalized_sha256"]
    assert first["normalized"] == second["normalized"]

    norm = first["normalized"]
    assert norm["scenario_count"] == 12
    assert norm["skipped_scenarios"] == []

    summary = norm["aggregate_turn_summary"]
    for key in (
        "proactive_silent",
        "rate_limited",
        "model_failed",
        "source_revoked",
        "queued",
        "submitted",
        "confirmed",
        "superseded",
        "uncertain",
        "stale",
        "local_handled",
        "notification_submitted",
    ):
        assert summary[key] >= 1, f"expected nonzero count for {key}"

    # Verify core baseline observations in S01, S06, S08, S09
    assert norm["scenarios"]["S01_private_chat"]["findings"] == {
        "pre_send_outcome": "queued",
        "first_send_state": "submitted",
        "first_confirmed_state": "confirmed",
        "second_send_state": "submitted",
        "round2_duplicated_current_in_recent": True,
    }
    assert norm["scenarios"]["S06_old_message_reply"]["findings"] == {
        "stored_reply_to": "s06-old-1",
        "stored_reply_to_self": False,
        "prompt_has_reply_marker": True,
        "outbound_uses_native_quote_segment": False,
    }
    assert norm["scenarios"]["S08_reminder"]["findings"]["zero_model_calls_for_m5"] is True
    assert norm["scenarios"]["S09_short_video"]["findings"] == {
        "timed_send_state": "submitted",
        "notrack_send_state": "submitted",
        "timed_prompt_has_subtitle": True,
        "notrack_prompt_has_no_track": True,
    }


def test_static_risk_1_qq_4096_limit_and_work_multi_segment_reproduction(tmp_path):
    result = run_baseline_replay(tmp_path / "risk1")
    findings = result["normalized"]["scenarios"]["S10_long_work_and_risk1"]["findings"]

    # 1A: Ordinary response > 4096 chars raises MVP0_RESPONSE_TOO_LARGE before enqueue
    assert findings["plain_4096_errors"] == ["MVP0_RESPONSE_TOO_LARGE"]
    assert findings["plain_4096_enqueued_speeches"] == 0

    # 1B: Work full-text > 4096 chars hits both release_speeches discard and event pop
    for key in ("official_work_two_segment_probe", "onebot_work_two_segment_probe"):
        probe = findings[key]
        assert probe["combined_chars"] > 4096
        assert len(probe["segment_chars"]) == 2
        assert probe["seg0_send_state"] == "submitted"
        assert probe["speech_still_in_release_speeches_after_seg0"] is False
        assert probe["event_still_in_registry_after_seg0"] is False
        assert probe["normal_seg1_send_next_result"] is None
        assert probe["seg1_state_after_normal_send_next"] == "queued"
        assert probe["isolated_seg1_send_state_after_event_pop"] == "uncertain"
        assert probe["isolated_seg1_segment_state"] == "failed"
        assert probe["final_speech_state_after_isolation_probe"] == "uncertain"


def test_static_risk_2_cross_session_work_isolation_and_legacy_reflections(tmp_path):
    result = run_baseline_replay(tmp_path / "risk2")
    findings = result["normalized"]["scenarios"]["S11_risk2_cross_session"]["findings"]

    assert findings["private_work_title_in_group_input"] is False
    assert findings["private_work_progress_in_group_input"] is False
    assert findings["private_work_body_in_group_input"] is False
    assert findings["private_work_body_in_group_output"] is False
    # This replay exercises legacy reflections with audience isolation disabled.
    assert findings["private_mood_in_group_input"] is True
    assert findings["private_view_in_group_input"] is True
    assert findings["private_source_scope_in_group_input"] is True

    # Confirmed isolation controls
    assert findings["control_private_speech_history_in_group_input"] is False
    assert findings["control_private_ungranted_claim_in_group_input"] is False


def test_legacy_profiles_and_old_db_copy_upgrade_compatibility(tmp_path):
    result = run_baseline_replay(tmp_path / "compat")
    findings = result["normalized"]["scenarios"]["S12_legacy_config_and_db_compat"][
        "findings"
    ]

    assert set(findings["validated_profile_versions"]) == {
        "mvp0-v1",
        "mvp0-plugin-v1",
        "mvp0-plugin-m2-v1",
        "mvp0-plugin-m3-v1",
        "mvp0-plugin-qq-v1",
    }
    assert findings["migration_manifest"]["count"] == 70
    assert findings["migration_manifest"]["last"] == "070_self_experience_audience.sql"
    assert findings["pre_yy_upgrade"] == {
        "integrity_check": "ok",
        "foreign_key_errors": 0,
        "legacy_row_preserved": True,
        "schema_count_and_max": [70, 70],
    }
    assert findings["partial_035_to_042_upgrade"] == {
        "schema_before": [35, 35],
        "schema_after": [70, 70],
        "integrity_check": "ok",
        "foreign_key_errors": 0,
        "read_activity_is_read_only": True,
        "legacy_turn_visible_after_upgrade": True,
    }
    assert findings["checksum_tamper_error"] == "MIGRATION_CHECKSUM_MISMATCH"
