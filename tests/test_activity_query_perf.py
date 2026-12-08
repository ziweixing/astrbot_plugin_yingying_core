"""Check diagnostic query cardinality, index use, and historical output semantics."""

from contextlib import closing
from types import SimpleNamespace

import pytest

from astrbot_plugin_yingying_core.activity_view import read_turn_diagnostics
from astrbot_plugin_yingying_core.store import Repository


INSERT_EVIDENCE = """
    INSERT INTO yy_evidence(
        id, revision, created_at, updated_at, kind, scope, visibility, actor_id,
        occurred_at, payload_ref, digest, status, source_type, ingest_seq,
        actor_json, quoted_sources_json
    ) VALUES (?, 1, 10, 10, 'message', ?, 'scope', 'actor', 10, '', '', ?, ?, ?, '{}', '[]')
"""
INSERT_JOB = """
    INSERT INTO yy_jobs(
        id, revision, created_at, updated_at, kind, scope, dedup_key, payload_ref,
        priority, state, due_at, reason_code
    ) VALUES (?, 1, ?, 10, ?, ?, ?, ?, 0, ?, 10, ?)
"""
INSERT_CALL = """
    INSERT INTO yy_model_calls(
        id, revision, created_at, updated_at, root_task_id, purpose, profile,
        provider_id, model_requested, state, usage_json, started_at, ended_at, failure_code
    ) VALUES (?, 1, 10, 10, ?, ?, 'profile', 'provider', 'model', ?, '{}', 10, 20, ?)
"""
INSERT_SPEECH = """
    INSERT INTO yy_speeches(
        id, revision, created_at, updated_at, scope, cause_id, purpose, text_ref,
        state, expected_context_revision, expires_at, source_refs_json
    ) VALUES (?, 1, ?, 10, ?, ?, ?, '', ?, 1, 1000, '[]')
"""


@pytest.fixture
def diagnostics_runtime(tmp_path):
    with closing(Repository(tmp_path / "diagnostics.db")) as repo:
        repo.migrate(now_ms=1)
        yield SimpleNamespace(repository=repo)


def test_recent_query_reads_details_only_after_limit_and_uses_lookup_index(diagnostics_runtime):
    repo = diagnostics_runtime.repository
    count = 30_252
    numbers = range(1, count + 1)
    with repo.transaction() as conn:
        conn.executemany(
            INSERT_EVIDENCE,
            ((f"e-{i}", "group-a", "active", "test", i) for i in numbers),
        )
        conn.executemany(
            INSERT_JOB,
            ((f"j-{i}", i, "ingress", "group-a", f"cause-{i}", f"e-{i}", "completed", None)
             for i in numbers),
        )
        conn.executemany(
            INSERT_CALL,
            ((f"call-{i}", f"j-{i}", "chat", "completed", None) for i in numbers),
        )
        conn.executemany(
            INSERT_SPEECH,
            ((f"speech-{i}", i, "group-a", f"cause-{i}", "reply", "queued") for i in numbers),
        )
        conn.executemany(
            INSERT_SPEECH,
            (
                (f"notice-{i}", i, "group-a", f"notice-{i}", "service_notification", "queued")
                for i in range(1, 26)
            ),
        )

    conn = repo.connection
    expected_summary = None
    for limit in (1, 20):
        statements = []
        conn.set_trace_callback(statements.append)
        try:
            result = read_turn_diagnostics(diagnostics_runtime, limit=limit)
        finally:
            conn.set_trace_callback(None)
        assert [turn["ingest_seq"] for turn in result["turns"]] == list(
            range(count, count - limit, -1)
        )
        assert result["summary"]["total_turns"] == count
        assert result["summary"]["total_model_calls"] == count
        assert result["summary"]["queued"] == count
        assert result["summary"]["notification_queued"] == 25
        assert len(result["notifications"]) == limit
        if expected_summary is None:
            expected_summary = result["summary"]
        assert result["summary"] == expected_summary

        for fragment, expected_count in (
            ("FROM yy_call_attempts a", limit),
            ("FROM yy_speech_segments WHERE speech_id=", limit * 2),
            ("FROM yy_outbox WHERE kind='speech'", limit * 2),
            ("FROM yy_delivery_attempts WHERE speech_id=", limit * 2),
            ("JOIN yy_delivery_receipts r", limit * 2),
            ("WHERE entity_kind='speech' AND entity_id=", limit * 2),
            ("FROM yy_run_requests WHERE job_id=", limit),
        ):
            assert sum(fragment in sql for sql in statements) == expected_count, fragment
        historical = [sql for sql in statements if "AS has_completed_chat" in sql]
        assert len(historical) == 1
        detail = next(sql for sql in statements if "FROM yy_call_attempts a" in sql)
        for sql in (historical[0], detail):
            plan = [row[3] for row in conn.execute("EXPLAIN QUERY PLAN " + sql)]
            assert any(
                "SEARCH c USING" in step
                and "idx_yy_model_calls_root_created_id (root_task_id=?)" in step
                for step in plan
            ), plan
        assert any("SEARCH a USING" in step and "(call_id=?)" in step for step in plan), plan
        assert all("TEMP B-TREE FOR ORDER BY" not in step for step in plan), plan


def test_summary_preserves_classification_priority_scope_reset_and_notification_counts(
    diagnostics_runtime,
):
    repo = diagnostics_runtime.repository
    with repo.transaction() as conn:
        conn.executemany(
            INSERT_EVIDENCE,
            (
                (f"e-{i}", "group-b" if i == 9 else "group-a", "redacted" if i == 4 else "active",
                 "test", i)
                for i in range(1, 10)
            ),
        )
        conn.executemany(
            INSERT_JOB,
            [
                ("old", 10, "ingress", "group-a", "old", "e-1", "completed", None),
                ("cutoff", 20, "ingress", "group-a", "cutoff", "e-2", "completed", None),
                ("silent", 30, "proactive", "group-a", "silent", "e-3", "completed", None),
                ("revoked", 40, "ingress", "group-a", "revoked", "e-4", "pending", None),
                ("timed-out", 50, "ingress", "group-a", "timeout", "e-5", "failed", None),
                ("limited", 60, "proactive", "group-a", "limited", "e-6", "completed", None),
                ("b-wait", 70, "proactive", "group-a", "wait", "e-7", "pending", "WAIT_PENDING_MATERIAL"),
                ("a-superseded", 70, "proactive", "group-a", "superseded", "e-7", "cancelled", "NEWER_OBSERVATION"),
                ("partial", 80, "ingress", "group-a", "partial", "e-8", "completed", None),
                ("other-scope", 90, "ingress", "group-b", "other", "e-9", "completed", None),
            ],
        )
        conn.executemany(
            INSERT_CALL,
            [
                ("call-silent", "silent", "chat", "completed", None),
                ("bad-code-1", "timed-out", "chat", "failed", "free text"),
                ("bad-code-2", "timed-out", "chat", "unknown", "MODEL_TIMEOUT"),
                ("bad-code-3", "timed-out", "summary", "failed", "LATER_FAILURE"),
                ("partial-b", "partial", "chat", "completed", None),
                ("partial-a", "partial", "summary", "completed", None),
            ],
        )
        conn.executemany(
            INSERT_SPEECH,
            [
                ("z-older", 100, "group-a", "limited", "reply", "queued"),
                ("a-latest", 100, "group-a", "limited", "proactive", "failed"),
                ("wrong-scope", 200, "group-b", "limited", "reply", "confirmed"),
                ("partial-speech", 100, "group-a", "partial", "reply", "uncertain"),
                ("other-speech", 100, "group-b", "other", "reply", "queued"),
                ("excluded-notification", 110, "group-a", "cutoff", "service_notification", "failed"),
                ("z-notification", 120, "group-a", "older", "service_notification", "queued"),
                ("a-notification", 120, "group-a", "latest", "service_notification", "submitted"),
                ("other-notification", 130, "group-b", "other", "service_notification", "confirmed"),
            ],
        )
        conn.executemany(
            "INSERT INTO yy_audit VALUES (?, '', ?, ?, NULL, NULL, ?, '', ?, '')",
            [
                ("z-rate", "speech", "a-latest", "SERVICE_RATE_LIMIT", 101),
                ("a-last", "speech", "a-latest", "DELIVERY_TERMINATED", 101),
                ("invalid", "speech", "a-latest", "free text", 102),
                ("ignored", "job", "partial-speech", "SERVICE_RATE_LIMIT", 103),
            ],
        )
        conn.executemany(
            """
            INSERT INTO yy_reminders(
                id, scope, requester_id, recipient_external_id, source_evidence_id,
                latest_evidence_id, body, due_at, timezone, revision, state, speech_id,
                created_at, updated_at
            ) VALUES (?, 'group-a', 'actor', 'recipient', 'e-8', 'e-8', '', ?, 'UTC', 1,
                      'submitted', 'a-notification', 130, 130)
            """,
            [("reminder-a", 150), ("reminder-b", 160)],
        )
        conn.executemany(
            "INSERT INTO yy_speech_segments VALUES ('partial-speech', ?, ?, ?)",
            [(0, "sent", "submitted"), (1, "unknown", "uncertain")],
        )
        conn.execute(
            """
            INSERT INTO yy_delivery_attempts(
                id, revision, created_at, updated_at, speech_id, attempt_no, segment_no,
                state, outbox_id, sent_at, message_id
            ) VALUES ('attempt', 1, 200, 200, 'partial-speech', 1, 0, 'submitted', '', 200, 'message')
            """
        )
        conn.execute("INSERT INTO yy_delivery_receipts VALUES ('receipt', 'attempt', 'e-8', 'submitted', 201)")
        conn.execute("INSERT INTO yy_input_routes VALUES ('e-8', 1)")
        conn.execute(
            "INSERT INTO yy_message_observations VALUES ('e-8', 'qq', 'test', NULL, 'target', 1, 0)"
        )
        conn.execute(
            "INSERT INTO yy_run_requests VALUES ('partial', 'group-a', ?, 'active')",
            ('{"packet":{"prompt_template_version":"v2","prompt_scene":"direct"}}',),
        )
        conn.execute("INSERT INTO yy_memory_reset VALUES (1, 'reset', 2, 110)")

    scoped = read_turn_diagnostics(diagnostics_runtime, scope="group-a", limit=None)
    turns = {turn["job_id"]: turn for turn in scoped["turns"]}
    assert list(turns) == ["partial", "b-wait", "a-superseded", "limited", "timed-out", "revoked", "silent"]
    assert {
        key: (turn["m4_decision"], turn["outcome"], turn["reason_code"])
        for key, turn in turns.items()
    } == {
        "partial": (None, "uncertain", None),
        "b-wait": ("wait", "waiting", "WAIT_PENDING_MATERIAL"),
        "a-superseded": ("superseded", "superseded", "NEWER_OBSERVATION"),
        "limited": ("speak", "rate_limited", "DELIVERY_TERMINATED"),
        "timed-out": (None, "model_failed", "MODEL_TIMEOUT"),
        "revoked": (None, "source_revoked", None),
        "silent": ("silent", "proactive_silent", None),
    }
    partial = turns["partial"]
    assert partial["directed"] is True
    assert partial["reply_target"]["reply_to"] == "target"
    assert partial["reply_target"]["reply_to_self"] is True
    assert [call["id"] for call in partial["model_calls"]] == ["partial-a", "partial-b"]
    assert partial["template_version"] == "v2"
    assert partial["prompt_scene"] == "direct"
    assert partial["first_visible_latency_ms"] == 190
    assert [segment["state"] for segment in partial["speech"]["segments"]] == ["submitted", "uncertain"]
    assert partial["speech"]["receipts"] == [{"kind": "submitted", "at": 201}]
    assert [item["speech_id"] for item in scoped["notifications"]] == [
        "a-notification", "a-notification", "z-notification",
    ]
    assert {item["reminder_id"] for item in scoped["notifications"]} == {"reminder-a", "reminder-b", None}
    assert {key: total for key, total in scoped["summary"].items() if total} == {
        "total_turns": 7,
        "direct_turns": 3,
        "proactive_turns": 4,
        "proactive_silent": 1,
        "rate_limited": 1,
        "superseded": 1,
        "model_failed": 1,
        "source_revoked": 1,
        "uncertain": 1,
        "local_handled": 1,
        "total_model_calls": 6,
        "notification_queued": 1,
        "notification_submitted": 2,
    }
    assert "waiting" not in scoped["summary"]

    for limit in (-1, 0, 1, 20, 2**64):
        limited = read_turn_diagnostics(diagnostics_runtime, scope="group-a", limit=limit)
        assert limited["summary"] == scoped["summary"]
        assert limited["turns"] == scoped["turns"][:max(0, limit)]
        assert limited["notifications"] == scoped["notifications"][:max(0, limit)]

    unscoped = read_turn_diagnostics(diagnostics_runtime, limit=1)
    assert unscoped["turns"][0]["job_id"] == "other-scope"
    assert unscoped["notifications"][0]["speech_id"] == "other-notification"
    assert unscoped["summary"]["total_turns"] == 8
    assert unscoped["summary"]["notification_confirmed"] == 1
