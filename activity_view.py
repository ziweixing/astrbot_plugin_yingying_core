"""A bounded read-only projection of the active runtime ledger for the Dashboard."""

import json
import re
import sqlite3


RECENT_LIMIT = 20

RATE_LIMIT_CODES = frozenset(
    {
        "PROACTIVE_COOLDOWN",
        "PROACTIVE_HOURLY_LIMIT",
        "PROACTIVE_DAILY_LIMIT",
        "PROACTIVE_UNANSWERED_BACKOFF",
        "PROACTIVE_CIRCUIT_OPEN",
        "SERVICE_RATE_LIMIT",
        "URGENT_RATE_LIMIT",
    }
)


def reason_code(value):
    return value if value and re.fullmatch(r"[A-Z][A-Z_0-9]{1,63}", value) else None


_VERIFICATION_TOOLS = (
    "search_chat_images",
    "inspect_image",
    "web_search",
    "web_open",
)


def _read_turn_verification(conn, job_id: str, request_json: str | None) -> dict:
    """Summarize mounted verification tools, executed tool events, and outcomes."""
    mounted_tools: list[str] = []
    if request_json:
        try:
            payload = json.loads(request_json)
            packet = payload.get("packet") or {}
            for tool in packet.get("tools") or ():
                if not isinstance(tool, dict):
                    continue
                name = (tool.get("function") or {}).get("name")
                if name in _VERIFICATION_TOOLS and name not in mounted_tools:
                    mounted_tools.append(name)
        except (TypeError, ValueError):
            pass

    events: list[dict] = []
    if _has_activity_table(conn, "yy_turn_tool_events"):
        for ev in conn.execute(
            "SELECT round_no, tool_name, status, source_kind, hit_count, duration_ms, detail_json "
            "FROM yy_turn_tool_events WHERE job_id=? ORDER BY created_at ASC, rowid ASC LIMIT 12",
            (job_id,),
        ):
            try:
                detail = json.loads(ev["detail_json"] or "{}")
                if not isinstance(detail, dict):
                    detail = {}
            except (TypeError, ValueError):
                detail = {}
            events.append(
                {
                    "round_no": int(ev["round_no"]),
                    "tool_name": ev["tool_name"],
                    "status": ev["status"],
                    "source_kind": ev["source_kind"],
                    "hit_count": int(ev["hit_count"] or 0),
                    "duration_ms": ev["duration_ms"],
                    "detail": detail,
                }
            )

    used_tools = list(dict.fromkeys(e["tool_name"] for e in events))

    img_events = [
        e for e in events if e["tool_name"] in ("search_chat_images", "inspect_image")
    ]
    if any(e["status"] == "vision_inspected" for e in img_events):
        image_search_status = "vision_inspected"
    elif any(e["status"] == "local_hit" for e in img_events):
        image_search_status = "local_hit"
    elif any(e["status"] == "unobserved_candidates" for e in img_events):
        image_search_status = "unobserved_candidates"
    elif img_events:
        image_search_status = "no_result"
    elif "search_chat_images" in mounted_tools or "inspect_image" in mounted_tools:
        image_search_status = "mounted_only"
    else:
        image_search_status = "not_mounted"

    web_events = [e for e in events if e["tool_name"] in ("web_search", "web_open")]
    if any(e["status"] == "page_opened" for e in web_events):
        web_status = "page_opened"
    elif any(e["status"] == "search_hit" for e in web_events):
        web_status = "search_hit"
    elif web_events:
        last_web = web_events[-1]["status"]
        web_status = (
            last_web
            if last_web in {"timeout", "unavailable", "error", "no_result"}
            else "no_result"
        )
    elif "web_search" in mounted_tools or "web_open" in mounted_tools:
        web_status = "mounted_only"
    else:
        web_status = "not_mounted"

    return {
        "mounted_tools": mounted_tools,
        "used_tools": used_tools,
        "image_search_status": image_search_status,
        "web_status": web_status,
        "events": events,
    }


def _read_turn_host_actions(conn, job_id: str) -> list[dict]:
    """Read host capability invocation summaries for one job from yy_host_capability_actions."""
    if not _has_activity_table(conn, "yy_host_capability_actions"):
        return []
    actions = []
    for row in conn.execute(
        "SELECT capability_kind, plugin_name, target_name, is_write_op, state, reason_code, "
        "plugin_replied, plugin_stopped, receipt_json, duration_ms "
        "FROM yy_host_capability_actions WHERE job_id=? ORDER BY created_at ASC, rowid ASC LIMIT 12",
        (job_id,),
    ):
        receipt = None
        if row["receipt_json"]:
            try:
                receipt = json.loads(row["receipt_json"])
            except (TypeError, ValueError):
                receipt = None
        actions.append(
            {
                "capability_kind": row["capability_kind"],
                "plugin_name": row["plugin_name"],
                "target_name": row["target_name"],
                "is_write_op": bool(row["is_write_op"]),
                "state": row["state"],
                "reason_code": reason_code(row["reason_code"]),
                "plugin_replied": bool(row["plugin_replied"]),
                "plugin_stopped": bool(row["plugin_stopped"]),
                "receipt": receipt,
                "duration_ms": int(row["duration_ms"] or 0),
            }
        )
    return actions


def _read_packet_prompt_meta(conn, job_id: str) -> tuple[str | None, str | None, str | None]:
    """Read template version and scene diagnostics from yy_run_requests without mutating DB."""
    row = conn.execute(
        "SELECT request_json FROM yy_run_requests WHERE job_id=?",
        (job_id,),
    ).fetchone()
    if row is None or not row["request_json"]:
        return None, None, None
    try:
        payload = json.loads(row["request_json"])
    except (TypeError, ValueError):
        return None, None, None
    packet = payload.get("packet")
    if not isinstance(packet, dict):
        return None, None, None
    return (
        packet.get("prompt_template_version"),
        packet.get("prompt_scene"),
        packet.get("prompt_fallback_error"),
    )


def _read_speech_receipts(conn, speech_id, *, include_attempt=False):
    attempt_columns = ", a.id AS attempt_id, a.segment_no, a.message_id AS platform_message_id" if include_attempt else ""
    return [
        dict(row)
        for row in conn.execute(
            f"SELECT r.kind, r.at{attempt_columns} FROM yy_delivery_attempts a "
            "JOIN yy_delivery_receipts r ON r.attempt_id=a.id "
            "WHERE a.speech_id=? ORDER BY r.at ASC, r.rowid ASC",
            (speech_id,),
        )
    ]


def _read_speech_delivery(conn, speech_row):
    """Collect bounded segment, outbox, attempt, receipt, and audit facts for one speech."""
    speech_id = speech_row["id"]
    segments = [
        dict(row)
        for row in conn.execute(
            "SELECT segment_no, length(text) AS chars, state "
            "FROM yy_speech_segments WHERE speech_id=? ORDER BY segment_no ASC",
            (speech_id,),
        )
    ]
    outbox = [
        dict(row)
        for row in conn.execute(
            "SELECT segment_no, state, attempt_count "
            "FROM yy_outbox WHERE kind='speech' AND payload_ref=? ORDER BY segment_no ASC",
            (speech_id,),
        )
    ]
    attempts = [
        dict(row)
        for row in conn.execute(
            "SELECT id, attempt_no, segment_no, state, sent_at, message_id "
            "FROM yy_delivery_attempts WHERE speech_id=? ORDER BY attempt_no ASC",
            (speech_id,),
        )
    ]
    receipts = _read_speech_receipts(conn, speech_id)
    audit_reasons = [
        code
        for row in conn.execute(
            "SELECT reason_code FROM yy_audit "
            "WHERE entity_kind='speech' AND entity_id=? ORDER BY at ASC, rowid ASC",
            (speech_id,),
        )
        if (code := reason_code(row["reason_code"])) is not None
    ]
    first_sent_at = min(
        (row["sent_at"] for row in attempts if row["sent_at"] is not None),
        default=None,
    )
    return {
        "speech_id": speech_id,
        "purpose": speech_row["purpose"],
        "state": speech_row["state"],
        "created_at": speech_row["created_at"],
        "updated_at": speech_row["updated_at"],
        "message_id": speech_row["message_id"],
        "segment_count": len(segments),
        "segments": segments,
        "outbox": outbox,
        "attempt_count": len(attempts),
        "attempts": attempts,
        "receipts": receipts,
        "audit_reasons": audit_reasons,
        "first_sent_at": first_sent_at,
    }


def _classify_turn(
    job, job_reason, *, has_model_failure, has_completed_chat, speech_state, speech_rate_limited
):
    """Derive the decision and outcome from the facts shared by summaries and details."""
    job_kind = job["job_kind"]
    job_state = job["job_state"]
    source_status = job["evidence_status"]
    m4_decision = None
    if job_kind == "proactive":
        if speech_state is not None:
            m4_decision = "speak"
        elif job_reason == "WAIT_PENDING_MATERIAL":
            m4_decision = "wait"
        elif job_reason in RATE_LIMIT_CODES:
            m4_decision = "rate_limited"
        elif job_state == "cancelled" and job_reason in {
            "NEWER_OBSERVATION",
            "DIRECT_INPUT_SUPERSEDED",
            "BATCH_COALESCED",
            "WAIT_TRIGGER_MERGED",
        }:
            m4_decision = (
                "preempted" if job_reason == "DIRECT_INPUT_SUPERSEDED" else "superseded"
            )
        elif job_state == "cancelled" and job_reason in {
            "PREEMPTED",
            "WAIT_CONSUMED_BY_DIRECT",
        }:
            m4_decision = "preempted"
        elif job_state == "cancelled" and job_reason in {
            "BATCH_SKIPPED_LOAD",
            "BATCH_SKIPPED_ACTIVE_WAIT",
            "BATCH_ALREADY_ADMITTED",
            "WAIT_TOPIC_CHANGED",
            "PASSIVE_WINDOW_EXPIRED",
            "GROUP_VIEW_SAMPLED_OUT",
            "GROUP_VIEW_DEBT_SKIPPED",
        }:
            m4_decision = "skipped"
        elif job_state == "failed" or has_model_failure:
            m4_decision = "model_failed"
        elif source_status != "active":
            m4_decision = "source_revoked"
        elif job_state == "completed" and has_completed_chat:
            m4_decision = "silent"
        elif job_state in {"pending", "claimed"}:
            m4_decision = "pending"
        else:
            m4_decision = "cancelled"

    if speech_state is not None:
        if speech_state == "failed":
            outcome = "rate_limited" if speech_rate_limited else "send_failed"
        elif speech_state in {"confirmed", "submitted", "queued", "uncertain", "stale"}:
            outcome = speech_state
        else:
            outcome = "send_failed"
    elif job_reason == "WAIT_PENDING_MATERIAL" and job_kind == "proactive":
        outcome = "waiting"
    elif job_reason in RATE_LIMIT_CODES:
        outcome = "rate_limited"
    elif job_state == "failed" or has_model_failure:
        outcome = "model_failed"
    elif job_state == "cancelled" and job_reason in {
        "NEWER_OBSERVATION",
        "DIRECT_INPUT_SUPERSEDED",
        "PREEMPTED",
        "BATCH_COALESCED",
        "WAIT_TRIGGER_MERGED",
        "WAIT_CONSUMED_BY_DIRECT",
    }:
        outcome = "superseded"
    elif source_status != "active":
        outcome = "source_revoked"
    elif job_kind == "proactive" and job_state == "completed" and has_completed_chat:
        outcome = "proactive_silent"
    elif job_state in {"pending", "claimed"}:
        outcome = "pending"
    else:
        outcome = "cancelled"

    return m4_decision, outcome


def _summarize_turns(conn, turn_filter, params, summary, check_deadline):
    rate_limit_codes = tuple(sorted(RATE_LIMIT_CODES))
    rate_limit_params = ",".join("?" for _ in rate_limit_codes)
    # Group by the job rowid so SQLite can aggregate in table scan order.
    facts = conn.execute(
        f"""
        SELECT j.kind AS job_kind, j.state AS job_state, j.reason_code,
               e.status AS evidence_status, s.state AS speech_state,
               a.entity_id IS NOT NULL AS speech_rate_limited,
               COUNT(c.rowid) AS model_call_count,
               MAX(c.state IN ('failed','unknown')) AS has_model_failure,
               MAX(c.purpose='chat' AND c.state='completed') AS has_completed_chat
        FROM yy_jobs j
        JOIN yy_evidence e ON e.id=j.payload_ref
        LEFT JOIN yy_speeches s ON s.rowid=(
            SELECT speech.rowid FROM yy_speeches speech
            WHERE speech.scope=j.scope AND speech.cause_id=j.dedup_key
            ORDER BY speech.created_at DESC, speech.rowid DESC LIMIT 1
        )
        LEFT JOIN (
            SELECT DISTINCT entity_id FROM yy_audit
            WHERE entity_kind='speech' AND reason_code IN ({rate_limit_params})
        ) a ON s.state='failed' AND a.entity_id=s.id
        LEFT JOIN yy_model_calls c ON c.root_task_id=j.id
        {turn_filter}
        GROUP BY j.rowid
        """,
        (*rate_limit_codes, *params),
    )
    for index, row in enumerate(facts):
        if check_deadline is not None and index % 256 == 0:
            check_deadline()
        _, outcome = _classify_turn(
            row,
            reason_code(row["reason_code"]),
            has_model_failure=row["has_model_failure"],
            has_completed_chat=row["has_completed_chat"],
            speech_state=row["speech_state"],
            speech_rate_limited=row["speech_rate_limited"],
        )
        summary["total_turns"] += 1
        if row["job_kind"] == "proactive":
            summary["proactive_turns"] += 1
        else:
            summary["direct_turns"] += 1
        if outcome in summary:
            summary[outcome] += 1
        summary["total_model_calls"] += row["model_call_count"]
        if row["speech_state"] is not None and row["model_call_count"] == 0:
            summary["local_handled"] += 1


def read_turn_diagnostics(
    runtime,
    *,
    limit: int | None = RECENT_LIMIT,
    scope: str | None = None,
    check_deadline=None,
) -> dict:
    """Read historical turn counts and the requested recent diagnostic details."""
    conn = runtime.repository.connection
    scope_clause = " AND j.scope=?" if scope is not None else ""
    params = (scope,) if scope is not None else ()
    turn_filter = f"""
        WHERE j.kind IN ('ingress','proactive')
          AND e.kind='message'
          AND e.ingest_seq>COALESCE((SELECT cutoff_seq FROM yy_memory_reset WHERE id=1),0)
          {scope_clause}
    """
    detail_limit = -1 if limit is None else max(0, min(limit, 2**63 - 1))

    summary = {
        "total_turns": 0,
        "direct_turns": 0,
        "proactive_turns": 0,
        "proactive_silent": 0,
        "rate_limited": 0,
        "superseded": 0,
        "model_failed": 0,
        "source_revoked": 0,
        "queued": 0,
        "submitted": 0,
        "confirmed": 0,
        "uncertain": 0,
        "stale": 0,
        "send_failed": 0,
        "pending": 0,
        "cancelled": 0,
        "local_handled": 0,
        "total_model_calls": 0,
        "notification_queued": 0,
        "notification_submitted": 0,
        "notification_confirmed": 0,
        "notification_uncertain": 0,
        "notification_failed": 0,
    }

    if check_deadline is not None:
        check_deadline()
    _summarize_turns(conn, turn_filter, params, summary, check_deadline)

    rows = conn.execute(
        f"""
        SELECT recent.*, r.directed, o.platform, o.adapter, o.reply_to, o.reply_to_self
        FROM (
            SELECT j.id AS job_id, j.kind AS job_kind, j.scope, j.dedup_key, j.state AS job_state,
                   j.reason_code, j.created_at AS job_created_at, e.id AS evidence_id,
                   e.external_id, e.actor_id, e.occurred_at, e.ingest_seq, e.status AS evidence_status
            FROM yy_jobs j
            JOIN yy_evidence e ON e.id=j.payload_ref
            {turn_filter}
            ORDER BY e.ingest_seq DESC, j.created_at DESC, j.id DESC
            LIMIT ?
        ) recent
        LEFT JOIN yy_input_routes r ON r.evidence_id=recent.evidence_id
        LEFT JOIN yy_message_observations o ON o.evidence_id=recent.evidence_id
        ORDER BY recent.ingest_seq DESC, recent.job_created_at DESC, recent.job_id DESC
        """,
        (*params, detail_limit),
    )
    turns = []
    for row in rows:
        if check_deadline is not None:
            check_deadline()
        model_calls = [
            {
                "id": call["id"],
                "purpose": call["purpose"],
                "profile": call["profile"],
                "provider_id": call["provider_id"],
                "model_requested": call["model_requested"],
                "state": call["state"],
                "failure_code": reason_code(call["failure_code"]),
                "attempts": call["attempts"],
                "started_at": call["started_at"],
                "ended_at": call["ended_at"],
                "duration_ms": (
                    call["ended_at"] - call["started_at"]
                    if call["started_at"] is not None and call["ended_at"] is not None
                    else None
                ),
            }
            for call in conn.execute(
                """
                SELECT c.id, c.purpose, c.profile, c.provider_id, c.model_requested,
                       c.state, c.failure_code, c.started_at, c.ended_at,
                       (SELECT COUNT(*) FROM yy_call_attempts a WHERE a.call_id=c.id) AS attempts
                FROM yy_model_calls c
                WHERE c.root_task_id=?
                ORDER BY c.created_at ASC, c.id ASC
                """,
                (row["job_id"],),
            )
        ]
        speech_row = conn.execute(
            "SELECT id, purpose, state, created_at, updated_at, message_id "
            "FROM yy_speeches WHERE scope=? AND cause_id=? "
            "ORDER BY created_at DESC, rowid DESC LIMIT 1",
            (row["scope"], row["dedup_key"]),
        ).fetchone()
        speech_info = _read_speech_delivery(conn, speech_row) if speech_row else None
        audit_reasons = speech_info["audit_reasons"] if speech_info else []
        job_reason = reason_code(row["reason_code"])
        failed_calls = [call for call in model_calls if call["state"] in {"failed", "unknown"}]
        m4_decision, outcome = _classify_turn(
            row,
            job_reason,
            has_model_failure=bool(failed_calls),
            has_completed_chat=any(
                call["purpose"] == "chat" and call["state"] == "completed" for call in model_calls
            ),
            speech_state=speech_info["state"] if speech_info else None,
            speech_rate_limited=not RATE_LIMIT_CODES.isdisjoint(audit_reasons),
        )
        primary_reason = job_reason or (audit_reasons[-1] if audit_reasons else None) or next(
            (call["failure_code"] for call in failed_calls if call["failure_code"] is not None),
            None,
        )

        first_sent_at = speech_info["first_sent_at"] if speech_info else None
        latency_ms = (
            first_sent_at - row["occurred_at"]
            if first_sent_at is not None and row["occurred_at"] is not None
            else None
        )
        prompt_profiles = list(dict.fromkeys(call["profile"] for call in model_calls))
        req_row = conn.execute(
            "SELECT request_json FROM yy_run_requests WHERE job_id=?",
            (row["job_id"],),
        ).fetchone()
        req_json = req_row["request_json"] if req_row else None
        template_version = prompt_scene = prompt_fallback_error = None
        if req_json:
            try:
                pkt = json.loads(req_json).get("packet")
                if isinstance(pkt, dict):
                    template_version = pkt.get("prompt_template_version")
                    prompt_scene = pkt.get("prompt_scene")
                    prompt_fallback_error = pkt.get("prompt_fallback_error")
            except (TypeError, ValueError):
                pass
        turn = {
            "job_id": row["job_id"],
            "job_kind": row["job_kind"],
            "job_state": row["job_state"],
            "scope": row["scope"],
            "evidence_id": row["evidence_id"],
            "external_id": row["external_id"],
            "ingest_seq": row["ingest_seq"],
            "occurred_at": row["occurred_at"],
            "directed": None if row["directed"] is None else bool(row["directed"]),
            "platform": row["platform"],
            "adapter": row["adapter"],
            "reply_target": {
                "scope": row["scope"],
                "actor_id": row["actor_id"],
                "external_id": row["external_id"],
                "reply_to": row["reply_to"],
                "reply_to_self": bool(row["reply_to_self"] or 0),
            },
            "m4_decision": m4_decision,
            "outcome": outcome,
            "reason_code": primary_reason,
            "template_version": template_version,
            "prompt_profiles": prompt_profiles,
            "model_call_count": len(model_calls),
            "model_calls": model_calls,
            "first_visible_latency_ms": latency_ms,
            "verification": _read_turn_verification(conn, row["job_id"], req_json),
            "host_actions": _read_turn_host_actions(conn, row["job_id"]),
            "speech": (
                {k: v for k, v in speech_info.items() if k != "first_sent_at"}
                if speech_info is not None
                else None
            ),
        }
        if template_version is not None:
            turn["prompt_scene"] = prompt_scene
            turn["prompt_fallback_error"] = prompt_fallback_error
        turns.append(turn)

    notifications = _read_notification_diagnostics(
        conn, detail_limit, scope, summary, check_deadline
    )
    if check_deadline is not None:
        check_deadline()
    return {
        "turns": turns,
        "notifications": notifications,
        "summary": summary,
    }


def _read_notification_diagnostics(conn, detail_limit, scope, summary, check_deadline):
    scope_clause = " AND s.scope=?" if scope is not None else ""
    params = (scope,) if scope is not None else ()
    source = f"""
        FROM yy_speeches s
        LEFT JOIN yy_reminders r ON r.speech_id=s.id
        WHERE s.purpose='service_notification'
          AND s.created_at>COALESCE((SELECT completed_at FROM yy_memory_reset WHERE id=1),0)
          {scope_clause}
    """
    if check_deadline is not None:
        check_deadline()
    # Preserve the old count of joined rows even when one speech has multiple reminders.
    for row in conn.execute(f"SELECT s.state, COUNT(*) AS total {source} GROUP BY s.state", params):
        key = "notification_" + row["state"]
        if key in summary:
            summary[key] = row["total"]

    rows = conn.execute(
        f"""
        SELECT s.id, s.purpose, s.state, s.scope, s.cause_id, s.created_at, s.updated_at,
               s.message_id, r.id AS reminder_id, r.due_at AS reminder_due_at,
               r.state AS reminder_state
        {source}
        ORDER BY s.created_at DESC, s.rowid DESC
        LIMIT ?
        """,
        (*params, detail_limit),
    )
    notifications = []
    for row in rows:
        if check_deadline is not None:
            check_deadline()
        speech_info = _read_speech_delivery(conn, row)
        notifications.append(
            {
                "speech_id": row["id"],
                "scope": row["scope"],
                "cause_id": row["cause_id"],
                "state": row["state"],
                "created_at": row["created_at"],
                "updated_at": row["updated_at"],
                "reminder_id": row["reminder_id"],
                "reminder_due_at": row["reminder_due_at"],
                "reminder_state": row["reminder_state"],
                "segments": speech_info["segments"],
                "outbox": speech_info["outbox"],
                "attempts": speech_info["attempts"],
                "receipts": speech_info["receipts"],
                "audit_reasons": speech_info["audit_reasons"],
            }
        )

    return notifications


def _read_channel_handoffs(conn, profile):
    if profile is None or not conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name='yy_channel_handoffs'"
    ).fetchone():
        return []
    result = []
    rows = conn.execute(
        "SELECT j.id,j.scope,j.state,j.reason_code,j.created_at,j.payload_ref,s.state AS origin_state "
        "FROM yy_jobs j JOIN yy_speeches s ON s.id=j.payload_ref AND s.scope=j.scope "
        "WHERE j.kind='channel_handoff' ORDER BY j.created_at DESC,j.id DESC LIMIT ?",
        (RECENT_LIMIT,),
    )
    for row in rows:
        if not profile.allows_scope(row["scope"]):
            continue
        item = {key: row[key] for key in ("id", "scope", "state", "origin_state", "created_at")}
        item["reason_code"] = reason_code(row["reason_code"])
        item["paths"] = [
            dict(path) for path in conn.execute(
                "SELECT h.kind,h.target_scope,h.origin_condition,s.state,"
                "(SELECT r.kind FROM yy_delivery_attempts a JOIN yy_delivery_receipts r ON r.attempt_id=a.id "
                "WHERE a.speech_id=h.speech_id ORDER BY r.at DESC,r.command_id DESC LIMIT 1) AS receipt "
                "FROM yy_channel_handoffs h JOIN yy_speeches s ON s.id=h.speech_id "
                "WHERE h.origin_speech_id=? ORDER BY h.created_at,h.kind",
                (row["payload_ref"],),
            ) if profile.allows_scope(path["target_scope"])
        ]
        result.append(item)
    return result


def read_activity(runtime):
    conn = runtime.repository.connection
    now = runtime.clock()
    profile = runtime.release_profile
    exploration = profile is not None and profile.memory_enabled
    cutoff = "COALESCE((SELECT cutoff_seq FROM yy_memory_reset WHERE id=1),0)"
    interests = [
        dict(row)
        for row in conn.execute(
            f"""
            SELECT d.id, substr(d.text,1,240) AS title, d.origin, d.state,
                   d.reason_code, d.updated_at, d.next_review_at,
                   (SELECT json_object('id',e.id,'kind',e.kind,'at',e.occurred_at)
                    FROM yy_evidence_links l JOIN yy_evidence e ON e.id=l.evidence_id
                    WHERE l.owner_kind='desire' AND l.owner_id=d.id AND l.relation='source'
                      AND e.status='active' AND e.ingest_seq>{cutoff}
                    ORDER BY e.ingest_seq LIMIT 1) AS source
            FROM (SELECT * FROM yy_desires WHERE source_invalidated=0
                  ORDER BY updated_at DESC,id DESC LIMIT ?) d
            ORDER BY d.updated_at DESC,d.id DESC
            """,
            (RECENT_LIMIT,),
        )
    ]
    for interest in interests:
        interest["reason_code"] = reason_code(interest["reason_code"])
        if interest["source"]:
            interest["source"] = json.loads(interest["source"])

    opportunities = [
        dict(row)
        for row in conn.execute(
            f"""
            SELECT j.id, j.state, j.due_at, j.updated_at, j.reason_code,
                   e.id AS source_id, e.kind AS source_kind, e.occurred_at AS source_at
            FROM yy_jobs j JOIN yy_evidence e ON e.id=j.payload_ref
            WHERE j.kind='life_opportunity' AND e.status='active' AND e.ingest_seq>{cutoff}
            ORDER BY j.created_at DESC,j.id DESC LIMIT ?
            """,
            (RECENT_LIMIT,),
        )
    ]
    for item in opportunities:
        item["reason_code"] = reason_code(item["reason_code"])

    tasks = [
        dict(row)
        for row in conn.execute(
            f"""
            SELECT t.id, t.state, t.updated_at, step.capability_id AS capability,
                   CASE WHEN t.origin='desire' THEN substr(t.goal,1,240) END AS title,
                   CASE WHEN step.capability_id='bilibili_visit' THEN 'configured'
                        ELSE t.origin END AS origin,
                   CASE WHEN t.origin='desire' THEN t.origin_id END AS interest_id,
                   step.operation_id, result.id AS result_id,
                   CASE WHEN result.id IS NOT NULL AND c.state='candidate'
                        THEN c.social_state END AS share_state,
                   CASE WHEN result.id IS NOT NULL
                        THEN COALESCE(visit_speech.state,share_speech.state) END AS delivery_state
            FROM (
                SELECT t.* FROM yy_tasks t LEFT JOIN yy_desires d
                  ON t.origin='desire' AND d.id=t.origin_id
                WHERE t.source_invalidated=0
                  AND (t.origin!='desire' OR d.source_invalidated=0)
                ORDER BY t.updated_at DESC,t.id DESC LIMIT ?
            ) t
            LEFT JOIN yy_task_steps step ON step.task_id=t.id AND step.step_no=0
            LEFT JOIN yy_task_candidates c ON c.task_id=t.id
            LEFT JOIN yy_bilibili_visits visit ON visit.task_id=t.id
            LEFT JOIN yy_evidence result ON result.id=COALESCE(visit.source_evidence_id,c.evidence_id,step.result_ref)
                 AND result.status='active' AND result.ingest_seq>{cutoff}
            LEFT JOIN yy_speeches visit_speech ON visit_speech.id=visit.speech_id
            LEFT JOIN yy_jobs share_job ON share_job.id=c.social_job_id
            LEFT JOIN yy_social_shares share ON share.job_id=c.social_job_id
            LEFT JOIN yy_speeches share_speech ON share_speech.purpose='proactive'
                 AND (share_speech.id=share.speech_id OR (share.speech_id IS NULL
                      AND share_speech.scope=share_job.scope AND share_speech.cause_id=share_job.dedup_key))
            ORDER BY t.updated_at DESC,t.id DESC
            """,
            (RECENT_LIMIT,),
        )
    ]
    visit_outcomes = {"keep", "keep_read_only", "keep_frames_unavailable", "comment"}
    for task in tasks:
        operation = task.pop("operation_id")
        task["outcome"] = operation if task["origin"] == "configured" and operation in visit_outcomes else None
        task["reason_code"] = reason_code(operation)

    works = [
        dict(row)
        for row in conn.execute(
            f"""
            SELECT w.work_id, w.version, w.scope, substr(w.title,1,120) AS title,
                   w.progress, substr(w.body,1,2000) AS body,
                   length(w.body) AS body_chars, w.created_at
            FROM (SELECT * FROM yy_work_versions ORDER BY created_at DESC,work_id DESC LIMIT 60) w
            JOIN yy_evidence e ON e.id=w.evidence_id
            WHERE e.status='active' AND e.ingest_seq>{cutoff}
              AND w.version=(SELECT max(v.version) FROM yy_work_versions v WHERE v.work_id=w.work_id)
            ORDER BY w.created_at DESC,w.work_id DESC LIMIT ?
            """,
            (10,),
        )
    ]

    review = conn.execute(
        "SELECT COUNT(*), MIN(next_review_at) FROM yy_desires WHERE "
        "state='later' AND source_invalidated=0 AND next_review_at IS NOT NULL"
    ).fetchone()
    running = conn.execute(
        "SELECT COUNT(*) FROM yy_tasks WHERE source_invalidated=0 AND "
        "state IN ('running','verifying','cancelling')"
    ).fetchone()[0]
    check_deadline = getattr(runtime, "check_deadline", None)
    diagnostics_issue = None
    try:
        diagnostics = read_turn_diagnostics(runtime, check_deadline=check_deadline)
    except sqlite3.OperationalError as error:
        if check_deadline is None or getattr(error, "sqlite_errorcode", None) != sqlite3.SQLITE_ERROR:
            raise
        # An unavailable diagnostics subquery need not hide the other ledger sections.
        diagnostics = {"turns": None, "notifications": None, "summary": None}
        diagnostics_issue = "ACTIVITY_LEDGER_UNAVAILABLE"
    scene_snapshot = (
        runtime.scene_prompts.snapshot()
        if hasattr(runtime, "scene_prompts")
        else {"active": {}, "recent_errors": []}
    )
    audit_errors = [
        {
            "scene": row["entity_id"],
            "code": row["reason_code"],
            "fallback_version": row["to_state"],
            "occurred_at": row["at"],
            "detail": row["payload_digest"],
        }
        for row in conn.execute(
            "SELECT entity_id, to_state, reason_code, at, payload_digest "
            "FROM yy_audit WHERE entity_kind='scene_prompt' "
            "ORDER BY rowid DESC LIMIT 10"
        )
    ]
    seen_errors: set[tuple] = set()
    recent_errors = []
    for item in [*scene_snapshot.get("recent_errors", ()), *audit_errors]:
        key = (item.get("scene"), item.get("code"), item.get("occurred_at"))
        if key in seen_errors:
            continue
        seen_errors.add(key)
        recent_errors.append(item)
    recent_shares = []
    for row in conn.execute(
        f"""
        SELECT j.id AS job_id, j.scope, j.state, j.reason_code, j.created_at
        FROM yy_jobs j
        LEFT JOIN yy_evidence e ON e.id=j.payload_ref
        WHERE (j.kind='social_share' OR EXISTS (
            SELECT 1 FROM yy_speeches s JOIN yy_conversation_shares n ON n.speech_id=s.id
            WHERE s.scope=j.scope AND s.cause_id=j.dedup_key
        )) AND (e.id IS NULL OR e.ingest_seq>{cutoff})
        ORDER BY j.created_at DESC, j.id DESC LIMIT ?
        """,
        (RECENT_LIMIT,),
    ):
        tpl_ver, _, fb_err = _read_packet_prompt_meta(conn, row["job_id"])
        recent_shares.append(
            {
                "job_id": row["job_id"],
                "scope": row["scope"],
                "state": row["state"],
                "reason_code": reason_code(row["reason_code"]),
                "template_version": tpl_ver,
                "prompt_fallback_error": fb_err,
                "created_at": row["created_at"],
            }
        )
    has_batches = bool(
        conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='yy_group_batches'"
        ).fetchone()
    )
    has_waits = bool(
        conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='yy_group_waits'"
        ).fetchone()
    )
    recent_batches = (
        [
            dict(row)
            for row in conn.execute(
                f"""
                SELECT id, scope, watermark_start_seq, watermark_end_seq,
                       message_count, anchor_evidence_id, job_id, state,
                       reason_code, created_at, updated_at
                FROM yy_group_batches
                WHERE watermark_end_seq>{cutoff}
                ORDER BY updated_at DESC, id DESC LIMIT ?
                """,
                (RECENT_LIMIT,),
            )
        ]
        if has_batches
        else []
    )
    recent_waits = (
        [
            dict(row)
            for row in conn.execute(
                f"""
                SELECT id, revision, scope, origin_job_id, anchor_evidence_id,
                       target_actor_id, source_watermark_seq, expected_kind,
                       deadline_at, reevaluated, trigger_evidence_id, reeval_job_id,
                       state, reason_code, created_at, updated_at
                FROM yy_group_waits
                WHERE source_watermark_seq>{cutoff}
                ORDER BY updated_at DESC, id DESC LIMIT ?
                """,
                (RECENT_LIMIT,),
            )
        ]
        if has_waits
        else []
    )
    active_waits = (
        conn.execute(
            f"SELECT COUNT(*) FROM yy_group_waits WHERE source_watermark_seq>{cutoff} AND state IN ('waiting','reevaluating')"
        ).fetchone()[0]
        if has_waits
        else 0
    )
    proactive_jobs = conn.execute(
        f"""
        SELECT j.state, j.reason_code
        FROM yy_jobs j
        JOIN yy_evidence e ON e.id=j.payload_ref
        WHERE j.kind='proactive' AND e.kind='message' AND e.ingest_seq>{cutoff}
        """
    ).fetchall()
    reason_counts = {
        "coalesced": 0,
        "skipped": 0,
        "silent": 0,
        "waiting": 0,
        "reevaluated": 0,
        "source_invalidated": 0,
        "preempted": 0,
        "rate_limited": 0,
    }
    for prow in proactive_jobs:
        rc = prow["reason_code"]
        if rc in {"BATCH_COALESCED", "WAIT_TRIGGER_MERGED", "NEWER_OBSERVATION"}:
            reason_counts["coalesced"] += 1
        elif rc in {
            "BATCH_SKIPPED_LOAD",
            "BATCH_SKIPPED_ACTIVE_WAIT",
            "BATCH_ALREADY_ADMITTED",
            "WAIT_TOPIC_CHANGED",
            "PASSIVE_WINDOW_EXPIRED",
        }:
            reason_counts["skipped"] += 1
        elif rc in {
            "PROACTIVE_SILENT",
            "WAIT_TIMEOUT_SILENT",
            "WAIT_REEVALUATED_SILENT",
            "WAIT_SECOND_WAIT_DENIED",
        }:
            reason_counts["silent"] += 1
        elif rc == "WAIT_PENDING_MATERIAL":
            reason_counts["waiting"] += 1
        elif rc == "SOURCE_DELETED":
            reason_counts["source_invalidated"] += 1
        elif rc in {"DIRECT_INPUT_SUPERSEDED", "PREEMPTED", "WAIT_CONSUMED_BY_DIRECT"}:
            reason_counts["preempted"] += 1
        elif rc in RATE_LIMIT_CODES or rc == "MVP0_PROBE_SEND_LIMIT":
            reason_counts["rate_limited"] += 1
    if has_batches:
        reason_counts["skipped"] += conn.execute(
            f"SELECT COUNT(*) FROM yy_group_batches WHERE watermark_end_seq>{cutoff} AND state='skipped'"
        ).fetchone()[0]
    if has_waits:
        reason_counts["reevaluated"] = conn.execute(
            f"SELECT COUNT(*) FROM yy_group_waits WHERE source_watermark_seq>{cutoff} AND reevaluated=1"
        ).fetchone()[0]
        reason_counts["silent"] += conn.execute(
            f"SELECT COUNT(*) FROM yy_group_waits WHERE source_watermark_seq>{cutoff} AND state='completed_silent' AND reason_code='COMPLETED'"
        ).fetchone()[0]
    has_summaries = bool(
        conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='yy_rolling_summaries'"
        ).fetchone()
    )
    recent_summaries = (
        [
            {
                "scope": row["scope"],
                "revision": row["revision"],
                "watermark_seq": row["watermark_seq"],
                "status": row["status"],
                "reason_code": row["reason_code"],
                "source_count": row["source_count"],
                "expires_at": row["expires_at"],
                "last_error": row["last_error"],
                "updated_at": row["updated_at"],
            }
            for row in conn.execute(
                "SELECT scope,revision,watermark_seq,status,reason_code,source_count,expires_at,last_error,updated_at "
                "FROM yy_rolling_summaries ORDER BY updated_at DESC LIMIT ?",
                (RECENT_LIMIT,),
            ).fetchall()
        ]
        if has_summaries
        else []
    )
    summary_audit_counts = {
        "updated": conn.execute(
            "SELECT COUNT(*) FROM yy_audit WHERE entity_kind='rolling_summary' AND reason_code='ROLLING_SUMMARY_UPDATED'"
        ).fetchone()[0],
        "failed": conn.execute(
            "SELECT COUNT(*) FROM yy_audit WHERE entity_kind='rolling_summary' AND reason_code='ROLLING_SUMMARY_UPDATE_FAILED'"
        ).fetchone()[0],
    }
    has_expressions = bool(
        conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='yy_speech_expression'"
        ).fetchone()
    )
    recent_expressions = (
        [
            {
                "speech_id": row["speech_id"],
                "scope": row["scope"],
                "adapter": row["adapter"],
                "quote_state": row["quote_state"],
                "split_mode": row["split_mode"],
                "segment_count": row["segment_count"],
                "delivery_mode": row["delivery_mode"],
                "media_kind": row["media_kind"],
                "media_state": row["media_state"],
                "media_fallback_reason": row["media_fallback_reason"],
                "typing_delay_ms": row["typing_delay_ms"],
                "file_name": row["file_name"],
                "attachment_chars": int(row["attachment_chars"] or 0),
                "speech_state": row["speech_state"],
                "updated_at": row["updated_at"],
            }
            for row in conn.execute(
                "SELECT x.speech_id, x.scope, x.adapter, x.quote_state, x.split_mode, "
                "x.segment_count, x.delivery_mode, x.media_kind, x.media_state, "
                "x.media_fallback_reason, x.typing_delay_ms, x.file_name, "
                "LENGTH(x.attachment_text) AS attachment_chars, s.state AS speech_state, x.updated_at "
                "FROM yy_speech_expression x JOIN yy_speeches s ON s.id=x.speech_id "
                "ORDER BY x.updated_at DESC, x.speech_id DESC LIMIT ?",
                (RECENT_LIMIT,),
            ).fetchall()
        ]
        if has_expressions
        else []
    )
    expression_counts = {
        "quoted": 0,
        "quote_fallback": 0,
        "casual_dual": 0,
        "long_multi": 0,
        "file_attachment": 0,
        "capacity_limited": 0,
        "emoji_submitted": 0,
        "voice_submitted": 0,
        "media_fallback_text": 0,
        "partial_uncertain": 0,
    }
    if has_expressions:
        for erow in conn.execute(
            "SELECT x.quote_state, x.split_mode, x.media_kind, x.media_state, s.state "
            "FROM yy_speech_expression x JOIN yy_speeches s ON s.id=x.speech_id"
        ).fetchall():
            if erow["quote_state"] == "quoted":
                expression_counts["quoted"] += 1
            elif erow["quote_state"] in ("fallback_no_capability", "fallback_anchor_invalid"):
                expression_counts["quote_fallback"] += 1
            if erow["split_mode"] in ("casual_dual", "long_multi", "file_attachment", "capacity_limited"):
                expression_counts[erow["split_mode"]] += 1
            if erow["media_kind"] == "emoji" and erow["media_state"] == "submitted":
                expression_counts["emoji_submitted"] += 1
            elif erow["media_kind"] == "voice" and erow["media_state"] == "submitted":
                expression_counts["voice_submitted"] += 1
            if erow["media_state"] == "fallback_text":
                expression_counts["media_fallback_text"] += 1
            if erow["state"] == "uncertain":
                expression_counts["partial_uncertain"] += 1
    has_pubs = bool(
        conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='yy_work_publications'"
        ).fetchone()
    )
    has_followups = bool(
        conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='yy_share_followups'"
        ).fetchone()
    )
    publications = (
        [
            dict(row)
            for row in conn.execute(
                "SELECT work_id, version, target_scope, status, published_at, revoked_at, revision "
                "FROM yy_work_publications ORDER BY published_at DESC LIMIT ?",
                (RECENT_LIMIT,),
            ).fetchall()
        ]
        if has_pubs
        else []
    )
    followups = (
        [
            dict(row)
            for row in conn.execute(
                "SELECT speech_id, task_id, source_evidence_id, source_version, scope, mode, "
                "state, reason_code, expires_at, created_at, updated_at "
                "FROM yy_share_followups ORDER BY updated_at DESC, speech_id DESC LIMIT ?",
                (RECENT_LIMIT,),
            ).fetchall()
        ]
        if has_followups
        else []
    )
    followup_counts = {
        "awaiting_reply": 0,
        "engaged": 0,
        "closed_no_followup": 0,
        "closed_revoked": 0,
        "closed_expired": 0,
    }
    if has_followups:
        for frow in conn.execute("SELECT state FROM yy_share_followups").fetchall():
            if frow["state"] in followup_counts:
                followup_counts[frow["state"]] += 1
    preread_tasks = [
        dict(row)
        for row in conn.execute(
            "SELECT j.id AS job_id, j.scope, j.state, j.reason_code, t.state AS task_state, j.updated_at "
            "FROM yy_jobs j LEFT JOIN yy_tasks t ON t.id=j.payload_ref "
            "WHERE j.kind='bilibili_share_visit' ORDER BY j.updated_at DESC LIMIT ?",
            (RECENT_LIMIT,),
        ).fetchall()
    ]
    has_group_expr = bool(
        conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='yy_group_expressions'"
        ).fetchone()
    )
    has_reminder_drafts = bool(
        conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='yy_reminder_drafts'"
        ).fetchone()
    )
    has_mgmt_audit = bool(
        conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='yy_memory_management_audit'"
        ).fetchone()
    )
    active_group_expressions = (
        conn.execute(
            "SELECT COUNT(*) FROM yy_group_expressions WHERE status='active'"
        ).fetchone()[0]
        if has_group_expr
        else 0
    )
    reminder_draft_counts = {
        "awaiting_time": 0,
        "pending_confirm": 0,
        "confirmed": 0,
        "cancelled": 0,
        "expired": 0,
        "source_invalidated": 0,
    }
    if has_reminder_drafts:
        for drow in conn.execute("SELECT state FROM yy_reminder_drafts").fetchall():
            if drow["state"] in reminder_draft_counts:
                reminder_draft_counts[drow["state"]] += 1
    memory_audit_counts = {"correct": 0, "revoke": 0}
    if has_mgmt_audit:
        for arow in conn.execute("SELECT operation FROM yy_memory_management_audit").fetchall():
            if arow["operation"] in memory_audit_counts:
                memory_audit_counts[arow["operation"]] += 1
    has_interest_opps = bool(
        conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='yy_interest_opportunities'"
        ).fetchone()
    )
    has_interest_revisits = bool(
        conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='yy_interest_revisits'"
        ).fetchone()
    )
    opportunity_counts = {
        "pending": 0,
        "empty": 0,
        "new_interest": 0,
        "continued_interest": 0,
        "skipped_no_material": 0,
        "cancelled": 0,
        "failed": 0,
    }
    recent_opportunities = []
    if has_interest_opps:
        for orow in conn.execute(
            "SELECT outcome FROM yy_interest_opportunities"
        ).fetchall():
            if orow["outcome"] in opportunity_counts:
                opportunity_counts[orow["outcome"]] += 1
        recent_opportunities = [
            {
                **dict(row),
                "selected_evidence_ids": json.loads(
                    row["selected_evidence_ids_json"] or "[]"
                ),
                "context_evidence_ids": json.loads(
                    row["context_evidence_ids_json"] or "[]"
                ),
            }
            for row in conn.execute(
                "SELECT id,scope,trigger_mode,slot_index,job_id,anchor_evidence_id,"
                "selected_evidence_ids_json,context_evidence_ids_json,outcome,desire_id,"
                "reason_code,created_at,updated_at "
                "FROM yy_interest_opportunities ORDER BY updated_at DESC, id DESC LIMIT ?",
                (RECENT_LIMIT,),
            ).fetchall()
        ]
    recent_revisits = []
    if has_interest_revisits:
        has_rev_sources = bool(
            conn.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='yy_interest_revisit_sources'"
            ).fetchone()
        )
        for rrow in conn.execute(
            "SELECT id,desire_id,scope,opportunity_id,trigger_kind,action_kind,"
            "note,question,status,created_at,updated_at "
            "FROM yy_interest_revisits ORDER BY created_at DESC, id DESC LIMIT ?",
            (RECENT_LIMIT,),
        ).fetchall():
            entry = dict(rrow)
            entry["support_evidence_ids"] = (
                [
                    srow["evidence_id"]
                    for srow in conn.execute(
                        "SELECT evidence_id FROM yy_interest_revisit_sources WHERE revisit_id=? ORDER BY evidence_id",
                        (rrow["id"],),
                    ).fetchall()
                ]
                if has_rev_sources
                else []
            )
            recent_revisits.append(entry)
    has_help_requests = bool(
        conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='yy_interest_help_requests'"
        ).fetchone()
    )
    has_result_returns = bool(
        conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='yy_interest_result_returns'"
        ).fetchone()
    )
    waiting_desires = []
    for drow in conn.execute(
        "SELECT id,scope,text,conditions_json,next_review_at,updated_at FROM yy_desires "
        "WHERE state='later' AND source_invalidated=0 ORDER BY updated_at DESC, id DESC LIMIT ?",
        (RECENT_LIMIT,),
    ).fetchall():
        try:
            vals = json.loads(drow["conditions_json"]).get("values") or {}
        except (TypeError, ValueError):
            vals = {}
        if vals.get("wait_reason"):
            waiting_desires.append(
                {
                    "id": drow["id"],
                    "scope": drow["scope"],
                    "text": drow["text"],
                    "wait_reason": vals.get("wait_reason", ""),
                    "capability_hint": vals.get("capability_hint", ""),
                    "revisable_view": vals.get("revisable_view", ""),
                    "next_review_at": drow["next_review_at"],
                    "updated_at": drow["updated_at"],
                }
            )
    help_request_counts = {
        "pending_send": 0,
        "deferred_for_next_chat": 0,
        "submitted": 0,
        "delivered": 0,
        "answered": 0,
        "resolved": 0,
        "cancelled": 0,
        "source_invalidated": 0,
    }
    recent_help_requests = []
    if has_help_requests:
        for hrow in conn.execute("SELECT state FROM yy_interest_help_requests").fetchall():
            if hrow["state"] in help_request_counts:
                help_request_counts[hrow["state"]] += 1
        recent_help_requests = [
            dict(row)
            for row in conn.execute(
                "SELECT id,desire_id,source_scope,target_scope,request_kind,question_text,capability_hint,"
                "state,speech_id,reply_evidence_id,reply_summary,created_at,updated_at "
                "FROM yy_interest_help_requests ORDER BY updated_at DESC, id DESC LIMIT ?",
                (RECENT_LIMIT,),
            ).fetchall()
        ]
    recent_result_returns = []
    if has_result_returns:
        recent_result_returns = [
            dict(row)
            for row in conn.execute(
                "SELECT id,desire_id,scope,task_id,evidence_id,help_request_id,"
                "experience_summary,revisable_view,interest_effect,updated_question,"
                "projection_id,status,created_at "
                "FROM yy_interest_result_returns WHERE status='active' ORDER BY created_at DESC, id DESC LIMIT ?",
                (RECENT_LIMIT,),
            ).fetchall()
        ]
    has_preferences = bool(
        conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='yy_interest_preferences'"
        ).fetchone()
    )
    preference_counts = {
        "forming": 0,
        "active": 0,
        "paused": 0,
        "retired": 0,
        "source_invalidated": 0,
    }
    preferences = []
    preference_history = []
    if has_preferences:
        has_pref_sups = bool(
            conn.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='yy_interest_preference_supports'"
            ).fetchone()
        )
        has_pref_hist = bool(
            conn.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='yy_interest_preference_history'"
            ).fetchone()
        )
        has_revisits_tbl = bool(
            conn.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='yy_interest_revisits'"
            ).fetchone()
        )
        for prow in conn.execute("SELECT status FROM yy_interest_preferences").fetchall():
            if prow["status"] in preference_counts:
                preference_counts[prow["status"]] += 1
        revisit_cache: dict[str, dict[str, Any]] = {}
        for prow in conn.execute(
            "SELECT id,revision,scope,topic_key,statement,status,desire_id,"
            "distinct_choices,distinct_sources,distinct_days,reason_code,created_at,updated_at "
            "FROM yy_interest_preferences ORDER BY updated_at DESC, id DESC LIMIT ?",
            (RECENT_LIMIT,),
        ).fetchall():
            item = dict(prow)
            if has_pref_sups:
                sups = conn.execute(
                    "SELECT revisit_id,evidence_id,origin_source_key,choice_day "
                    "FROM yy_interest_preference_supports WHERE preference_id=? ORDER BY choice_day, revisit_id, evidence_id",
                    (prow["id"],),
                ).fetchall()
                item["support_revisit_ids"] = list(dict.fromkeys(s["revisit_id"] for s in sups))
                item["support_evidence_ids"] = list(dict.fromkeys(s["evidence_id"] for s in sups))
            else:
                item["support_revisit_ids"] = []
                item["support_evidence_ids"] = []
            support_revisits = []
            if has_revisits_tbl and item["support_revisit_ids"]:
                for rev_id in item["support_revisit_ids"]:
                    cached = revisit_cache.get(rev_id)
                    if cached is None:
                        rev_row = conn.execute(
                            "SELECT id,trigger_kind,action_kind,note,question,created_at "
                            "FROM yy_interest_revisits WHERE id=?",
                            (rev_id,),
                        ).fetchone()
                        if rev_row is not None:
                            cached = dict(rev_row)
                            revisit_cache[rev_id] = cached
                    if cached is not None:
                        support_revisits.append(cached)
                support_revisits.sort(key=lambda r: (r["created_at"], r["id"]))
            item["support_revisits"] = support_revisits
            preferences.append(item)
        if has_pref_hist:
            for row in conn.execute(
                "SELECT h.id,h.preference_id,p.topic_key,h.revision,h.from_status,h.to_status,"
                "h.statement,h.reason_code,h.created_at "
                "FROM yy_interest_preference_history h "
                "LEFT JOIN yy_interest_preferences p ON p.id=h.preference_id "
                "ORDER BY h.created_at DESC, h.revision DESC, h.id DESC LIMIT ?",
                (RECENT_LIMIT,),
            ).fetchall():
                entry = dict(row)
                trig = None
                is_invalidation = (
                    entry["reason_code"]
                    in ("SOURCE_LOSS_DEMOTED", "SOURCE_INVALIDATED", "MEMORY_RESET")
                    or entry["to_status"] == "source_invalidated"
                )
                if has_pref_sups and has_revisits_tbl and not is_invalidation:
                    trig = conn.execute(
                        "SELECT r.id,r.trigger_kind,r.action_kind,r.note,r.question,r.created_at "
                        "FROM yy_interest_preference_supports s "
                        "JOIN yy_interest_revisits r ON r.id=s.revisit_id "
                        "WHERE s.preference_id=? AND r.status='active' AND r.created_at <= ? "
                        "ORDER BY r.created_at DESC, r.id DESC LIMIT 1",
                        (entry["preference_id"], entry["created_at"]),
                    ).fetchone()
                entry["trigger_revisit_id"] = trig["id"] if trig is not None else None
                entry["trigger_revisit_summary"] = (
                    (trig["note"] or "").strip()
                    or (trig["question"] or "").strip()
                    or trig["trigger_kind"]
                ) if trig is not None else ""
                preference_history.append(entry)
    has_media_reviews = bool(
        conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='yy_media_review_jobs'"
        ).fetchone()
    )
    media_review_status_counts = {
        "queued": 0,
        "running": 0,
        "paused": 0,
        "complete": 0,
        "partial": 0,
        "failed": 0,
        "cancelled": 0,
        "source_invalidated": 0,
    }
    recent_media_reviews = []
    if has_media_reviews:
        for mrow in conn.execute("SELECT status FROM yy_media_review_jobs").fetchall():
            if mrow["status"] in media_review_status_counts:
                media_review_status_counts[mrow["status"]] += 1
        job_cols = {
            col[1] for col in conn.execute("PRAGMA table_info(yy_media_review_jobs)").fetchall()
        }
        has_desire_col = "desire_id" in job_cols
        has_obs_table = bool(
            conn.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='yy_media_review_observations'"
            ).fetchone()
        )
        desire_select = ",desire_id" if has_desire_col else ""
        for mrow in conn.execute(
            f"SELECT id,revision,scope,account_id,source_evidence_id,media_platform,media_key,"
            f"request_text,mode,target_start_ms,target_end_ms,duration_ms,status,reason_code,"
            f"coverage_json,synthesis_json,notify_on_complete,notified_speech_id,created_at,updated_at{desire_select} "
            f"FROM yy_media_review_jobs ORDER BY updated_at DESC, id DESC LIMIT ?",
            (RECENT_LIMIT,),
        ).fetchall():
            from .media_review_synthesis import format_review_status_text

            seg_rows = conn.execute(
                "SELECT status,result_json FROM yy_media_review_segments WHERE review_id=?",
                (mrow["id"],),
            ).fetchall()
            seg_total = len(seg_rows)
            seg_done = sum(1 for s in seg_rows if s["status"] == "observed")
            attempted_routes: list[str] = []
            seen_routes: set[str] = set()
            if mrow["status"] != "source_invalidated":
                for s in seg_rows:
                    if s["result_json"]:
                        try:
                            sr = json.loads(s["result_json"])
                        except (TypeError, ValueError):
                            sr = {}
                        for rname in sr.get("attempted_routes") or ():
                            if isinstance(rname, str) and rname and rname not in seen_routes:
                                seen_routes.add(rname)
                                attempted_routes.append(rname)
                        vis_mode = ((sr.get("visual") or {}).get("visual_mode") or "").strip()
                        if vis_mode and vis_mode not in seen_routes:
                            seen_routes.add(vis_mode)
                            attempted_routes.append(vis_mode)
            supplemental_count = 0
            if has_obs_table and mrow["status"] != "source_invalidated":
                obs_rows = conn.execute(
                    "SELECT visual_mode FROM yy_media_review_observations WHERE review_id=? AND status='observed'",
                    (mrow["id"],),
                ).fetchall()
                supplemental_count = len(obs_rows)
                for orow in obs_rows:
                    vm = (orow["visual_mode"] or "").strip()
                    if vm and vm not in seen_routes:
                        seen_routes.add(vm)
                        attempted_routes.append(vm)
            cov_dict = json.loads(mrow["coverage_json"] or "{}")
            st = mrow["status"]
            if st in ("queued", "running"):
                next_step = "继续按段审阅"
                blocking_reason = ""
            elif st == "partial":
                next_step = "等待重试或按线索补看缺口"
                blocking_reason = mrow["reason_code"] or "存在未完成轨道或区间"
            elif st == "paused":
                next_step = "等待恢复继续审阅"
                blocking_reason = mrow["reason_code"] or "任务已暂停"
            elif st == "failed":
                next_step = "需排查阻塞原因或换路线重试"
                blocking_reason = mrow["reason_code"] or "审阅失败"
            elif st == "cancelled":
                next_step = "已取消，不再后台推进"
                blocking_reason = ""
            elif st == "source_invalidated":
                next_step = "来源已作废，结果已清理"
                blocking_reason = mrow["reason_code"] or "SOURCE_DELETED"
            else:
                next_step = "已完成，可按线索回看"
                blocking_reason = ""
            synth = (
                json.loads(mrow["synthesis_json"])
                if mrow["synthesis_json"] and mrow["status"] != "source_invalidated"
                else None
            )
            m_item = {
                "id": mrow["id"],
                "revision": mrow["revision"],
                "scope": mrow["scope"],
                "account_id": mrow["account_id"],
                "source_evidence_id": mrow["source_evidence_id"],
                "desire_id": mrow["desire_id"] if has_desire_col else None,
                "media_platform": mrow["media_platform"],
                "media_key": mrow["media_key"],
                "request_text": mrow["request_text"],
                "mode": mrow["mode"],
                "target_start_ms": mrow["target_start_ms"],
                "target_end_ms": mrow["target_end_ms"],
                "duration_ms": mrow["duration_ms"],
                "status": mrow["status"],
                "reason_code": mrow["reason_code"],
                "coverage": cov_dict,
                "attempted_routes": attempted_routes,
                "supplemental_count": supplemental_count,
                "next_step": next_step,
                "blocking_reason": blocking_reason,
                "notify_on_complete": bool(mrow["notify_on_complete"]),
                "notified_speech_id": mrow["notified_speech_id"],
                "synthesis_summary": (
                    str(synth.get("overall_summary") or "").strip()[:300]
                    if synth
                    else ""
                ),
                "ending_twist": (
                    str(synth.get("ending_twist") or "").strip()[:200]
                    if synth
                    else ""
                ),
                "total_segments": int(seg_total or 0),
                "completed_segments": int(seg_done or 0),
                "created_at": mrow["created_at"],
                "updated_at": mrow["updated_at"],
            }
            m_item["status_text"] = format_review_status_text(
                {
                    **m_item,
                    "observed_segments": m_item["completed_segments"],
                }
            )
            recent_media_reviews.append(m_item)
    if check_deadline is not None:
        check_deadline()
    cache_stats = read_prompt_cache_stats(conn)
    return {
        "observed_at": now,
        "exploration_enabled": exploration,
        "web_available": runtime.web_reading is not None,
        "next_review_at": review[1] if exploration else None,
        "waiting_reviews": review[0],
        "running_tasks": running,
        "interests": interests,
        "tasks": tasks,
        "opportunities": opportunities,
        "works": works,
        "turns": diagnostics["turns"],
        "notifications": diagnostics["notifications"],
        "channel_handoffs": _read_channel_handoffs(conn, profile),
        "turn_summary": diagnostics["summary"],
        **({"turn_diagnostics_issue": diagnostics_issue} if diagnostics_issue else {}),
        "scene_prompts": {
            "enabled": bool(profile and profile.scene_prompts_enabled),
            "active": scene_snapshot.get("active", {}),
            "recent_errors": recent_errors[:10],
            "recent_shares": recent_shares,
        },
        "group_observation": {
            "batch_enabled": bool(
                profile and profile.m4_enabled and profile.m4_batch_enabled
            ),
            "wait_enabled": bool(
                profile
                and profile.m4_enabled
                and profile.m4_batch_enabled
                and profile.m4_wait_enabled
            ),
            "active_waits": active_waits,
            "recent_batches": recent_batches,
            "recent_waits": recent_waits,
            "reason_counts": reason_counts,
        },
        "memory_continuity": {
            "extraction_v2_enabled": bool(
                profile
                and profile.memory_enabled
                and profile.memory_extraction_v2_enabled
            ),
            "recall_relax_enabled": bool(
                profile
                and profile.memory_enabled
                and profile.memory_recall_relax_enabled
            ),
            "rolling_summary_enabled": bool(
                profile
                and profile.memory_enabled
                and profile.rolling_summary_enabled
            ),
            "active_summaries": sum(
                1 for row in recent_summaries if row["status"] == "active"
            ),
            "recent_summaries": recent_summaries,
            "summary_audit_counts": summary_audit_counts,
        },
        "qq_expression": {
            "quote_enabled": bool(profile and profile.qq_quote_enabled),
            "multi_segment_enabled": bool(
                profile and profile.multi_segment_delivery_enabled
            ),
            "casual_bubble_enabled": bool(
                profile
                and profile.multi_segment_delivery_enabled
                and profile.casual_bubble_split_enabled
            ),
            "typing_simulation_enabled": bool(
                profile and profile.typing_simulation_enabled
            ),
            "emoji_enabled": bool(profile and profile.qq_emoji_enabled),
            "voice_enabled": bool(profile and profile.qq_voice_enabled),
            "counts": expression_counts,
            "recent_expressions": recent_expressions,
        },
        "autonomous_sharing": {
            "audience_isolation_enabled": bool(
                profile and profile.audience_isolation_enabled
            ),
            "link_preread_enabled": bool(profile and profile.link_preread_enabled),
            "autonomous_share_mode": (
                profile.autonomous_share_mode if profile else "legacy"
            ),
            "publications": publications,
            "share_followups": followups,
            "followup_counts": followup_counts,
            "preread_tasks": preread_tasks,
        },
        "personalization_admin": {
            "group_expression_enabled": bool(
                profile and profile.group_expression_enabled
            ),
            "reminder_confirm_card_enabled": bool(
                profile and profile.reminder_confirm_card_enabled
            ),
            "memory_management_view_enabled": bool(
                profile and profile.memory_management_view_enabled
            ),
            "active_group_expressions": active_group_expressions,
            "reminder_draft_counts": reminder_draft_counts,
            "memory_audit_counts": memory_audit_counts,
        },
        "autonomous_interest": {
            "enabled": bool(
                profile
                and profile.version == "mvp0-plugin-qq-v1"
                and profile.memory_enabled
                and profile.autonomous_interest_v1_enabled
            ),
            "help_scope": (
                profile.autonomous_interest_help_scope
                if profile is not None
                and hasattr(profile, "autonomous_interest_help_scope")
                else None
            ),
            "opportunity_counts": opportunity_counts,
            "recent_opportunities": recent_opportunities,
            "recent_revisits": recent_revisits,
            "waiting_desires": waiting_desires,
            "help_request_counts": help_request_counts,
            "recent_help_requests": recent_help_requests,
            "recent_result_returns": recent_result_returns,
            "preference_counts": preference_counts,
            "preferences": preferences,
            "preference_history": preference_history,
        },
        "media_full_review": {
            "enabled": bool(
                profile
                and profile.version == "mvp0-plugin-qq-v1"
                and getattr(profile, "media_full_review_enabled", False)
            ),
            "on_share": bool(
                profile
                and profile.version == "mvp0-plugin-qq-v1"
                and getattr(profile, "media_full_review_enabled", False)
                and getattr(profile, "media_full_review_on_share", False)
            ),
            "route_mode": (
                getattr(profile, "media_review_route_mode", "legacy")
                if profile is not None
                else "legacy"
            ),
            "status_counts": media_review_status_counts,
            "recent_reviews": recent_media_reviews,
            "w4": _read_media_w4_activity(conn, profile),
        },
        "memory_v2": _read_memory_v2_activity(conn, profile),
        "social_affect": _read_social_affect_activity(conn, profile),
        "w5_optimization": _read_w5_optimization_activity(conn, profile, now),
        "turn_waterfalls": read_turn_waterfall(runtime, limit=RECENT_LIMIT),
        "prompt_cache_stats": cache_stats,
        "db_health": (
            dict(runtime.repository.last_health_check)
            if getattr(runtime.repository, "last_health_check", None) is not None
            else None
        ),
        "ownership": (
            runtime.ownership_status()
            if callable(getattr(runtime, "ownership_status", None))
            else None
        ),
        "diagnostic_summary": build_diagnostic_report(runtime, limit=10, cache_stats=cache_stats),
        "limit": RECENT_LIMIT,
    }


def _read_memory_v2_activity(conn, profile) -> dict:
    mem_on = bool(profile and getattr(profile, "memory_enabled", False))
    emb_count = conn.execute("SELECT COUNT(*) FROM yy_embeddings").fetchone()[0]
    active_claims = conn.execute(
        "SELECT COUNT(*) FROM yy_claims WHERE status='active'"
    ).fetchone()[0]
    active_exps = (
        conn.execute(
            "SELECT COUNT(*) FROM yy_self_experiences WHERE status='active'"
        ).fetchone()[0]
        if conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='yy_self_experiences'"
        ).fetchone()
        else 0
    )
    weight_count = (
        conn.execute("SELECT COUNT(*) FROM yy_person_weights").fetchone()[0]
        if conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='yy_person_weights'"
        ).fetchone()
        else 0
    )
    drain_row = (
        conn.execute(
            "SELECT last_run_at, last_scope, rotated_count FROM yy_maintenance_drain_state WHERE id=1"
        ).fetchone()
        if conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='yy_maintenance_drain_state'"
        ).fetchone()
        else None
    )
    return {
        "vector_enabled": bool(
            mem_on and getattr(profile, "memory_vector_enabled", False)
        ),
        "humanization_enabled": bool(
            mem_on and getattr(profile, "memory_humanization_enabled", False)
        ),
        "person_card_enabled": bool(
            mem_on and getattr(profile, "person_card_enabled", False)
        ),
        "self_experience_enabled": bool(
            mem_on and getattr(profile, "self_experience_enabled", False)
        ),
        "drain_enabled": bool(
            mem_on and getattr(profile, "memory_drain_enabled", False)
        ),
        "embedding_count": emb_count,
        "active_claim_count": active_claims,
        "vector_coverage_ratio": (
            round(emb_count / active_claims, 3) if active_claims else 0.0
        ),
        "active_self_experiences": active_exps,
        "person_weight_count": weight_count,
        "drain_state": {
            "last_run_at": drain_row["last_run_at"] if drain_row else 0,
            "last_scope": drain_row["last_scope"] if drain_row else None,
            "rotated_count": drain_row["rotated_count"] if drain_row else 0,
        },
    }


def _has_activity_table(conn, name: str) -> bool:
    return bool(
        conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (name,)
        ).fetchone()
    )


def _read_media_w4_activity(conn, profile) -> dict:
    full_on = bool(
        profile
        and getattr(profile, "version", "") == "mvp0-plugin-qq-v1"
        and getattr(profile, "media_full_review_enabled", False)
    )
    chapter_entity_count = 0
    protected_chapter_count = 0
    if _has_activity_table(conn, "yy_media_review_chapters"):
        cols = {
            r["name"]
            for r in conn.execute("PRAGMA table_info(yy_media_review_chapters)").fetchall()
        }
        if "entities_json" in cols:
            for r in conn.execute(
                "SELECT entities_json, preserve_priority FROM yy_media_review_chapters"
            ).fetchall():
                try:
                    parsed = json.loads(r["entities_json"] or "[]")
                    if isinstance(parsed, list):
                        chapter_entity_count += len(parsed)
                except ValueError:
                    pass
                if r["preserve_priority"]:
                    protected_chapter_count += 1
    return {
        "chapter_entities_enabled": bool(
            full_on and getattr(profile, "media_chapter_entities_enabled", False)
        ),
        "segment_parallel_tracks_enabled": bool(
            full_on and getattr(profile, "media_segment_parallel_tracks_enabled", False)
        ),
        "chapter_entity_count": chapter_entity_count,
        "protected_chapter_count": protected_chapter_count,
    }


def _read_social_affect_activity(conn, profile) -> dict:
    qq_mode = bool(profile and getattr(profile, "version", "") == "mvp0-plugin-qq-v1")
    group_moods: list[dict] = []
    if _has_activity_table(conn, "yy_group_mood_snapshots"):
        rows = conn.execute(
            "SELECT scope, mood, social_tension, sample_count, updated_at "
            "FROM yy_group_mood_snapshots ORDER BY updated_at DESC LIMIT ?",
            (RECENT_LIMIT,),
        ).fetchall()
        group_moods = [
            {
                "scope": r["scope"],
                "mood": r["mood"],
                "social_tension": float(r["social_tension"]),
                "sample_count": int(r["sample_count"]),
                "updated_at": int(r["updated_at"]),
            }
            for r in rows
        ]
    active_do_not_joke_count = (
        conn.execute(
            "SELECT COUNT(*) FROM yy_joke_boundaries WHERE do_not_joke=1"
        ).fetchone()[0]
        if _has_activity_table(conn, "yy_joke_boundaries")
        else 0
    )
    private_burst_merge_count = (
        conn.execute("SELECT COUNT(*) FROM yy_private_burst_merges").fetchone()[0]
        if _has_activity_table(conn, "yy_private_burst_merges")
        else 0
    )
    pending_expression_candidates = (
        conn.execute(
            "SELECT COUNT(*) FROM yy_group_expression_candidates WHERE status='pending_review'"
        ).fetchone()[0]
        if _has_activity_table(conn, "yy_group_expression_candidates")
        else 0
    )
    return {
        "group_mood_enabled": bool(
            qq_mode and getattr(profile, "group_mood_enabled", False)
        ),
        "joke_boundary_enabled": bool(
            qq_mode and getattr(profile, "joke_boundary_enabled", False)
        ),
        "reply_temperature_enabled": bool(
            qq_mode and getattr(profile, "reply_temperature_enabled", False)
        ),
        "private_burst_merge_enabled": bool(
            qq_mode and getattr(profile, "private_burst_merge_enabled", False)
        ),
        "group_expression_auto_candidates_enabled": bool(
            qq_mode
            and getattr(profile, "group_expression_enabled", False)
            and getattr(profile, "group_expression_auto_candidates_enabled", False)
        ),
        "group_moods": group_moods,
        "active_do_not_joke_count": int(active_do_not_joke_count),
        "private_burst_merge_count": int(private_burst_merge_count),
        "pending_expression_candidates": int(pending_expression_candidates),
    }


def _read_w5_optimization_activity(conn, profile, now_ms: int) -> dict:
    qq_mode = bool(profile and getattr(profile, "version", "") == "mvp0-plugin-qq-v1")
    m4_on = bool(qq_mode and getattr(profile, "m4_enabled", False))
    fast_path_count = conn.execute(
        "SELECT COUNT(*) FROM yy_audit WHERE reason_code='EXPRESSION_FAST_PATH'"
    ).fetchone()[0]
    fallback_to_main_count = conn.execute(
        "SELECT COUNT(*) FROM yy_audit WHERE reason_code='EXPRESSION_FALLBACK_TO_MAIN'"
    ).fetchone()[0]
    proactive_breakers: list[dict] = []
    if _has_activity_table(conn, "yy_proactive_circuit_breakers"):
        rows = conn.execute(
            "SELECT scope, consecutive_rejections, trip_count, suspended_until, last_reason, last_rejected_at, last_succeeded_at, updated_at "
            "FROM yy_proactive_circuit_breakers ORDER BY suspended_until DESC, updated_at DESC LIMIT ?",
            (RECENT_LIMIT,),
        ).fetchall()
        for r in rows:
            suspended_until = int(r["suspended_until"])
            consecutive = int(r["consecutive_rejections"])
            is_open = suspended_until > now_ms
            proactive_breakers.append(
                {
                    "scope": r["scope"],
                    "consecutive_rejections": consecutive,
                    "trip_count": int(r["trip_count"]),
                    "suspended_until": suspended_until,
                    "is_open": is_open,
                    "alert_level": "red" if is_open else ("warn" if consecutive > 0 else "ok"),
                    "last_reason": r["last_reason"],
                    "last_rejected_at": r["last_rejected_at"],
                    "last_succeeded_at": r["last_succeeded_at"],
                    "updated_at": int(r["updated_at"]),
                }
            )
    open_count = sum(1 for item in proactive_breakers if item["is_open"])
    return {
        "expression_fallback_to_main_enabled": bool(
            qq_mode and getattr(profile, "expression_fallback_to_main_enabled", False)
        ),
        "expression_fast_path_enabled": bool(
            qq_mode and getattr(profile, "expression_fast_path_enabled", False)
        ),
        "qq_semantic_emoji_enabled": bool(
            qq_mode
            and getattr(profile, "qq_emoji_enabled", False)
            and getattr(profile, "qq_semantic_emoji_enabled", False)
        ),
        "proactive_circuit_breaker_enabled": bool(
            m4_on and getattr(profile, "proactive_circuit_breaker_enabled", False)
        ),
        "expression_routing_counts": {
            "fast_path": int(fast_path_count),
            "fallback_to_main": int(fallback_to_main_count),
        },
        "proactive_circuit_breakers": proactive_breakers,
        "open_circuit_breaker_count": open_count,
    }


def _extract_attempt_usage(actual_usage_json: str | None) -> dict:
    """Parse prompt, cached, completion, and total token counts from yy_call_attempts usage JSON."""
    if not actual_usage_json:
        return {
            "prompt_tokens": 0,
            "cached_tokens": 0,
            "completion_tokens": 0,
            "total_tokens": 0,
        }
    try:
        payload = json.loads(actual_usage_json)
    except (TypeError, ValueError):
        return {
            "prompt_tokens": 0,
            "cached_tokens": 0,
            "completion_tokens": 0,
            "total_tokens": 0,
        }
    if not isinstance(payload, dict):
        return {
            "prompt_tokens": 0,
            "cached_tokens": 0,
            "completion_tokens": 0,
            "total_tokens": 0,
        }
    prompt_tokens = int(payload.get("prompt_tokens") or payload.get("input_tokens") or 0)
    completion_tokens = int(
        payload.get("completion_tokens") or payload.get("output_tokens") or 0
    )
    total_tokens = int(payload.get("total_tokens") or (prompt_tokens + completion_tokens))
    details = payload.get("prompt_tokens_details")
    cached_tokens = 0
    if isinstance(details, dict):
        cached_tokens = int(details.get("cached_tokens") or 0)
    if not cached_tokens:
        cached_tokens = int(
            payload.get("prompt_cache_hit_tokens")
            or payload.get("cache_read_input_tokens")
            or payload.get("cached_tokens")
            or 0
        )
    return {
        "prompt_tokens": max(0, prompt_tokens),
        "cached_tokens": max(0, cached_tokens),
        "completion_tokens": max(0, completion_tokens),
        "total_tokens": max(0, total_tokens),
    }


def read_prompt_cache_stats(conn) -> dict:
    """Aggregate recent prompt-cache hit ratio strictly read-only from yy_call_attempts."""
    if conn is None or not _has_activity_table(conn, "yy_call_attempts"):
        return {
            "sample_attempts": 0,
            "total_prompt_tokens": 0,
            "cached_prompt_tokens": 0,
            "cache_hit_ratio": 0.0,
        }
    rows = conn.execute(
        "SELECT actual_usage_json FROM yy_call_attempts "
        "WHERE state='settled' AND actual_usage_json IS NOT NULL "
        "ORDER BY created_at DESC LIMIT 500"
    ).fetchall()
    total_prompt = 0
    total_cached = 0
    counted = 0
    for row in rows:
        usage = _extract_attempt_usage(row["actual_usage_json"])
        if usage["prompt_tokens"] > 0 or usage["cached_tokens"] > 0:
            total_prompt += usage["prompt_tokens"]
            total_cached += usage["cached_tokens"]
            counted += 1
    ratio = round(total_cached / total_prompt, 4) if total_prompt > 0 else 0.0
    return {
        "sample_attempts": counted,
        "total_prompt_tokens": total_prompt,
        "cached_prompt_tokens": total_cached,
        "cache_hit_ratio": ratio,
    }


def _waterfall_outcome(row, *, decision, gate_reason, member_role, delivery, model_failed):
    reason = row["reason_code"]
    state = row["job_state"]
    if delivery is not None:
        if delivery["state"] == "failed":
            if any(receipt["kind"] == "not_applied" for receipt in delivery["receipts"]):
                return "not_applied"
            return "send_failed"
        return delivery["state"]
    if row["evidence_status"] != "active" or reason in {"SOURCE_DELETED", "MVP0_EVIDENCE_UNAVAILABLE"}:
        return "source_revoked"
    if member_role == "merged":
        return "batch_merged"
    if reason == "WAIT_TRIGGER_MERGED":
        return "wait_merged"
    if state == "expired" or reason == "PASSIVE_WINDOW_EXPIRED":
        return "expired"
    if reason in RATE_LIMIT_CODES or gate_reason in RATE_LIMIT_CODES:
        return "rate_limited"
    if decision == "wait":
        return "waiting"
    if decision == "silent":
        return "proactive_silent" if row["job_kind"] == "proactive" else "direct_silent"
    if state in {"pending", "claimed"}:
        return "pending"
    if model_failed:
        return "model_failed"
    if reason == "EXPRESSION_NO_CONTENT":
        return "no_content"
    if reason in {"BATCH_COALESCED", "DIRECT_INPUT_SUPERSEDED", "NEWER_OBSERVATION", "PREEMPTED"}:
        return "superseded"
    if state == "cancelled" and reason not in {None, "WAIT_CONSUMED_BY_DIRECT", "WAIT_TOPIC_CHANGED"}:
        return "skipped"
    return state


def read_turn_waterfall(
    runtime, *, job_id: str | None = None, scope: str | None = None, limit: int = RECENT_LIMIT
) -> list[dict]:
    """Build read-only 5-stage end-to-end turn waterfalls (ingress -> batch -> context -> model -> delivery)."""
    conn = runtime.repository.connection
    cutoff_sql = "COALESCE((SELECT cutoff_seq FROM yy_memory_reset WHERE id=1),0)"
    clauses = ["j.kind IN ('ingress','proactive')", "e.kind='message'", f"e.ingest_seq>{cutoff_sql}"]
    params: list = []
    if job_id is not None:
        clauses.append("j.id=?")
        params.append(job_id)
    if scope is not None:
        clauses.append("j.scope=?")
        params.append(scope)
    params.append(max(1, min(100, int(limit))))

    rows = conn.execute(
        f"""
        SELECT j.id AS job_id, j.kind AS job_kind, j.scope, j.dedup_key, j.state AS job_state,
               j.reason_code, j.created_at, j.updated_at,
               e.id AS evidence_id, e.external_id, e.actor_id, e.occurred_at, e.ingest_seq,
               e.status AS evidence_status, r.directed
        FROM yy_jobs j
        JOIN yy_evidence e ON e.id=j.payload_ref AND e.scope=j.scope
        LEFT JOIN yy_input_routes r ON r.evidence_id=e.id
        WHERE {' AND '.join(clauses)}
        ORDER BY e.ingest_seq DESC, j.created_at DESC LIMIT ?
        """,
        tuple(params),
    ).fetchall()

    has_batches = _has_activity_table(conn, "yy_group_batches")
    has_group_inputs = _has_activity_table(conn, "yy_group_turn_inputs")
    has_waits = _has_activity_table(conn, "yy_group_waits")
    has_expr = _has_activity_table(conn, "yy_speech_expression")
    check_deadline = getattr(runtime, "check_deadline", None)
    waterfalls: list[dict] = []
    for row in rows:
        if check_deadline is not None:
            check_deadline()
        group_input = conn.execute(
            "SELECT * FROM yy_group_turn_inputs WHERE job_id=?", (row["job_id"],)
        ).fetchone() if has_group_inputs else None
        batch_row = None
        if has_batches:
            if group_input and group_input["batch_id"]:
                batch_row = conn.execute(
                    "SELECT * FROM yy_group_batches WHERE id=? AND scope=?",
                    (group_input["batch_id"], row["scope"]),
                ).fetchone()
            else:
                # Older ledgers kept the anchor but no list of member messages.
                batch_row = conn.execute(
                    "SELECT * FROM yy_group_batches WHERE job_id=? AND scope=?",
                    (row["job_id"], row["scope"]),
                ).fetchone()
        member_role = None
        members = []
        if batch_row is not None:
            member_role = "anchor" if batch_row["job_id"] == row["job_id"] else "merged"
            if member_role == "anchor" and has_group_inputs:
                members = [dict(member) for member in conn.execute(
                    "SELECT e.id AS evidence_id,e.external_id,e.ingest_seq "
                    "FROM yy_group_turn_inputs i JOIN yy_jobs j ON j.id=i.job_id "
                    "JOIN yy_evidence e ON e.id=j.payload_ref AND e.scope=j.scope "
                    "WHERE i.batch_id=? AND e.scope=? AND e.kind='message' "
                    f"AND e.status='active' AND e.ingest_seq>{cutoff_sql} "
                    "ORDER BY e.ingest_seq LIMIT 100",
                    (batch_row["id"], row["scope"]),
                )]
        wait_job_id = group_input["wait_job_id"] if group_input else None
        if wait_job_id is None and has_waits:
            wait = conn.execute(
                "SELECT reeval_job_id FROM yy_group_waits WHERE origin_job_id=? AND scope=?",
                (row["job_id"], row["scope"]),
            ).fetchone()
            wait_job_id = wait["reeval_job_id"] if wait else None
        req_row = conn.execute(
            "SELECT request_json FROM yy_run_requests WHERE job_id=?", (row["job_id"],)
        ).fetchone()
        token_breakdown: dict = {}
        prompt_scene = None
        if req_row and req_row["request_json"]:
            try:
                pkt = json.loads(req_row["request_json"]).get("packet") or {}
                if isinstance(pkt, dict):
                    prompt_scene = pkt.get("prompt_scene")
                    tb = pkt.get("token_breakdown")
                    if isinstance(tb, dict):
                        token_breakdown = {str(k): int(v) for k, v in tb.items() if isinstance(v, (int, float))}
            except (TypeError, ValueError):
                pass
        calls = []
        first_call_at = None
        for c in conn.execute(
            "SELECT id, purpose, profile, model_requested, state, failure_code, started_at, ended_at "
            "FROM yy_model_calls WHERE root_task_id=? ORDER BY created_at ASC, id ASC",
            (row["job_id"],),
        ):
            if c["started_at"] is not None and (first_call_at is None or c["started_at"] < first_call_at):
                first_call_at = c["started_at"]
            usage_totals = {"prompt_tokens": 0, "cached_tokens": 0, "completion_tokens": 0, "total_tokens": 0}
            for att in conn.execute(
                "SELECT actual_usage_json FROM yy_call_attempts WHERE call_id=? ORDER BY attempt_no ASC",
                (c["id"],),
            ):
                if check_deadline is not None:
                    check_deadline()
                u = _extract_attempt_usage(att["actual_usage_json"])
                for k in usage_totals:
                    usage_totals[k] += u[k]
            calls.append(
                {
                    "id": c["id"],
                    "purpose": c["purpose"],
                    "profile": c["profile"],
                    "model": c["model_requested"],
                    "state": c["state"],
                    "failure_code": reason_code(c["failure_code"]),
                    "duration_ms": (
                        c["ended_at"] - c["started_at"]
                        if c["started_at"] is not None and c["ended_at"] is not None
                        else None
                    ),
                    "usage": usage_totals,
                }
            )
        route_audits = [
            r["reason_code"]
            for r in conn.execute(
                "SELECT reason_code FROM yy_audit WHERE entity_kind='job' AND entity_id=? ORDER BY at ASC",
                (row["job_id"],),
            )
            if r["reason_code"]
        ]
        speech = conn.execute(
            "SELECT id, purpose, state, updated_at FROM yy_speeches WHERE scope=? AND cause_id=? ORDER BY created_at DESC LIMIT 1",
            (row["scope"], row["dedup_key"]),
        ).fetchone()
        expr_info = (
            conn.execute(
                "SELECT split_mode, segment_count, delivery_mode, media_kind, media_ref, media_state "
                "FROM yy_speech_expression WHERE speech_id=?",
                (speech["id"],),
            ).fetchone()
            if (speech is not None and has_expr)
            else None
        )
        delivery = None
        if speech is not None:
            speech_id = speech["id"]
            segments = [dict(segment) for segment in conn.execute(
                "SELECT segment_no,state FROM yy_speech_segments WHERE speech_id=? ORDER BY segment_no",
                (speech_id,),
            )]
            first_sent_at = conn.execute(
                "SELECT MIN(sent_at) FROM yy_delivery_attempts WHERE speech_id=?", (speech_id,)
            ).fetchone()[0]
            delivery = {
                "speech_id": speech_id,
                "purpose": speech["purpose"],
                "state": speech["state"],
                "split_mode": expr_info["split_mode"] if expr_info else "single",
                "segment_count": len(segments),
                "delivery_mode": expr_info["delivery_mode"] if expr_info else "text",
                "media_kind": expr_info["media_kind"] if expr_info else "none",
                "media_ref": expr_info["media_ref"] if expr_info else None,
                "media_state": expr_info["media_state"] if expr_info else "none",
                "segments": segments,
                "receipts": _read_speech_receipts(conn, speech_id, include_attempt=True),
                "first_send_latency_ms": (
                    max(0, first_sent_at - row["occurred_at"]) if first_sent_at is not None else None
                ),
            }
        reason = row["reason_code"]
        gate_reason = reason_code(batch_row["reason_code"] if batch_row else reason)
        decision = None
        if delivery is not None or (group_input and group_input["decision_to_speak"]):
            decision = "speak"
        elif reason == "WAIT_PENDING_MATERIAL":
            decision = "wait"
        elif reason in {"PROACTIVE_SILENT", "DIRECT_REPLY_SILENT", "WAIT_REEVALUATED_SILENT", "WAIT_TIMEOUT_SILENT"}:
            decision = "silent"
        waterfalls.append(
            {
                "job_id": row["job_id"],
                "scope": row["scope"],
                "job_kind": row["job_kind"],
                "job_state": row["job_state"],
                "reason_code": reason_code(reason),
                "outcome": _waterfall_outcome(
                    row, decision=decision, gate_reason=gate_reason, member_role=member_role,
                    delivery=delivery, model_failed=any(call["state"] in {"failed", "unknown"} for call in calls),
                ),
                "stages": {
                    "ingress": {
                        "evidence_id": row["evidence_id"],
                        "external_id": row["external_id"],
                        "actor_id": row["actor_id"],
                        "ingest_seq": int(row["ingest_seq"]),
                        "occurred_at": int(row["occurred_at"]),
                        "directed": None if row["directed"] is None else bool(row["directed"]),
                        "entry_kind": group_input["entry_kind"] if group_input else None,
                    },
                    "batch_sampling": {
                        "batch_state": batch_row["state"] if batch_row else None,
                        "message_count": int(batch_row["message_count"]) if batch_row else 1,
                        "gate_reason": gate_reason,
                        "batch_id": batch_row["id"] if batch_row else None,
                        "batch_job_id": batch_row["job_id"] if batch_row else None,
                        "member_role": member_role,
                        "members": members,
                        "wait_job_id": wait_job_id,
                    },
                    "context_recall": {
                        "prompt_scene": prompt_scene,
                        "token_breakdown": token_breakdown,
                    },
                    "decision_and_model": {
                        "decision": decision,
                        "queue_ms": max(0, first_call_at - row["occurred_at"]) if first_call_at is not None else None,
                        "model_calls": calls,
                        "routing_audits": route_audits,
                        "verification": _read_turn_verification(
                            conn, row["job_id"], req_row["request_json"] if req_row else None
                        ),
                        "host_actions": _read_turn_host_actions(conn, row["job_id"]),
                    },
                    "delivery": delivery,
                },
            }
        )
    return waterfalls


def build_diagnostic_report(
    runtime, *, scope: str | None = None, limit: int = 10, cache_stats: dict | None = None
) -> dict:
    """Produce structured findings and formatted Chinese '/yy_diag' summary ('现象 -> 账本证据 -> 建议调整')."""
    conn = runtime.repository.connection
    now = runtime.clock()
    findings: list[dict] = []

    health = getattr(runtime.repository, "last_health_check", None)
    own_fn = getattr(runtime, "ownership_status", None)
    ownership = own_fn() if callable(own_fn) else None
    if ownership and ownership.get("mode") == "read_only":
        holder = ownership.get("holder") or {}
        findings.append(
            {
                "severity": "warn",
                "phenomenon": "账本正被另一运行进程持有，当前实例以只读诊断模式运行",
                "evidence": f"holder_pid={holder.get('pid')} lock={ownership.get('lock_path') or holder.get('lock_path')}",
                "suggestion": "同一账本仅保留一个 AstrBot 实例写入；停止占用进程后重载即可接管",
            }
        )
    elif ownership:
        for loop_name, loop_info in (ownership.get("loops") or {}).items():
            if (loop_info.get("consecutive_failures") or 0) > 0:
                findings.append(
                    {
                        "severity": "warn",
                        "phenomenon": f"后台工作循环 {loop_name} 发生异常并已进入退避恢复",
                        "evidence": f"failures={loop_info.get('failures')} last_error={loop_info.get('last_error')}",
                        "suggestion": "查看内存日志或宿主日志定位该循环异常；直聊响应保持隔离不受影响",
                    }
                )
    if health and health.get("status") == "corrupt":
        findings.append(
            {
                "severity": "error",
                "phenomenon": "SQLite 数据库完整性检查失败，已切入只读告警态",
                "evidence": f"db_health.status=corrupt ({health.get('reason')})",
                "suggestion": "立即备份当前库文件并使用只读工具检查恢复，勿强行写入",
            }
        )
    elif health and health.get("status") == "unchecked":
        findings.append(
            {
                "severity": "warn",
                "phenomenon": "SQLite 数据库完整性检查暂未完成，已延后等待下次窗口",
                "evidence": (
                    f"db_health.status=unchecked reason={health.get('reason')} "
                    f"elapsed_ms={health.get('elapsed_ms')} checked_at={health.get('checked_at')}"
                ),
                "suggestion": "不影响正常对话与写入；可在闲时于设置页手动重新检查",
            }
        )
    elif health and health.get("disk_low"):
        findings.append(
            {
                "severity": "warn",
                "phenomenon": "磁盘可用空间低于维护安全阈值，后台整理已跳过",
                "evidence": f"free_bytes={health.get('free_bytes')}",
                "suggestion": "清理所在分区磁盘空间至 50 MiB 以上后恢复自动整理",
            }
        )

    if _has_activity_table(conn, "yy_proactive_circuit_breakers"):
        scope_sql = " AND scope=?" if scope is not None else ""
        scope_args = (now, scope) if scope is not None else (now,)
        open_cbs = conn.execute(
            f"SELECT scope, consecutive_rejections, trip_count, last_reason, suspended_until "
            f"FROM yy_proactive_circuit_breakers WHERE suspended_until>? {scope_sql} LIMIT ?",
            (*scope_args, int(limit)),
        ).fetchall()
        for row in open_cbs:
            findings.append(
                {
                    "severity": "error",
                    "phenomenon": f"群聊 {row['scope']} 主动发言熔断已开启",
                    "evidence": f"连续拒收 {row['consecutive_rejections']} 次 / 熔断第 {row['trip_count']} 次 / 原因={row['last_reason']}",
                    "suggestion": "检查该群机器人发送权限与频率限制；定向 @ 仍不受影响",
                }
            )

    scope_job_sql = " AND scope=?" if scope is not None else ""
    job_params = (scope,) if scope is not None else ()
    failed_models = conn.execute(
        f"SELECT COUNT(*) FROM yy_model_calls WHERE state IN ('failed','unknown') {scope_job_sql}",
        job_params,
    ).fetchone()[0]
    if failed_models > 0:
        findings.append(
            {
                "severity": "warn",
                "phenomenon": f"存在 {failed_models} 次模型调用失败或状态未知",
                "evidence": f"yy_model_calls state IN ('failed','unknown') count={failed_models}",
                "suggestion": "核对模型连接延迟/额度，或开启 expression_fallback_to_main_enabled 兜底",
            }
        )

    uncertain_speeches = conn.execute(
        f"SELECT COUNT(*) FROM yy_speeches WHERE state='uncertain' {scope_job_sql}",
        job_params,
    ).fetchone()[0]
    if uncertain_speeches > 0:
        findings.append(
            {
                "severity": "warn",
                "phenomenon": f"有 {uncertain_speeches} 条发送停留在结果待确认（uncertain）",
                "evidence": f"yy_speeches state='uncertain' count={uncertain_speeches}",
                "suggestion": "确认平台是否已收到对应消息，按设计不自动重发以防刷屏",
            }
        )

    if cache_stats is None:
        cache_stats = read_prompt_cache_stats(conn)
    if cache_stats["sample_attempts"] > 0 and cache_stats["cache_hit_ratio"] < 0.1:
        findings.append(
            {
                "severity": "info",
                "phenomenon": "Prompt Cache 命中率偏低",
                "evidence": f"cached={cache_stats['cached_prompt_tokens']} / total={cache_stats['total_prompt_tokens']} ({cache_stats['cache_hit_ratio']:.1%})",
                "suggestion": "保持固定前缀稳定或启用群聊采样与单跳快路径降低首尾重算开销",
            }
        )

    if not findings:
        findings.append(
            {
                "severity": "info",
                "phenomenon": "运行时健康，近期未发现阻塞或告警",
                "evidence": f"cache_hit_ratio={cache_stats['cache_hit_ratio']:.1%} / uncertain_speeches=0 / failed_calls=0",
                "suggestion": "保持当前配置继续观察",
            }
        )

    lines = [
        f"[{item['severity'].upper()}] 现象：{item['phenomenon']} → 账本证据：{item['evidence']} → 建议调整：{item['suggestion']}"
        for item in findings
    ]
    return {
        "generated_at": now,
        "scope": scope,
        "findings": findings,
        "text": "\n".join(lines),
        "cache_stats": cache_stats,
    }
