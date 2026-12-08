"""Structured 6-field memory view, read-only duplicate preview, and audited correction/revocation."""

from __future__ import annotations

import json
import re
from typing import Any
from uuid import uuid4

from .contracts import ScopeKey
from .memory.projections import invalidate
from .store import StoreError


def _parse_claim_value(value_json: str) -> str:
    try:
        parsed = json.loads(value_json)
    except (TypeError, ValueError):
        return str(value_json)
    if isinstance(parsed, dict) and "value" in parsed:
        return str(parsed["value"])
    if isinstance(parsed, dict):
        return json.dumps(parsed, ensure_ascii=False)
    return "" if parsed is None else str(parsed)


def _norm_key(text: str) -> str:
    return re.sub(r"\s+", "", str(text or "")).casefold()


def _strict_audience(runtime) -> bool:
    profile = getattr(runtime, "release_profile", None)
    return bool(
        profile is not None
        and profile.version == "mvp0-plugin-qq-v1"
        and profile.audience_isolation_enabled
    )


def _display_subject(conn, scope: str, subject_id: str) -> str:
    if subject_id in ("self:yingying", "yingying"):
        return "盈盈"
    row = conn.execute(
        "SELECT o.display_name FROM yy_m3x_routes r "
        "JOIN yy_evidence e ON e.id=r.evidence_id AND e.scope=? AND e.status='active' "
        "LEFT JOIN yy_message_observations o ON o.evidence_id=e.id "
        "JOIN yy_person_accounts a ON a.id=r.account_id "
        "WHERE a.external_id=? OR a.person_id=? "
        "ORDER BY e.occurred_at DESC LIMIT 1",
        (scope, subject_id.split(":", 1)[-1], subject_id),
    ).fetchone()
    if row and row["display_name"]:
        return row["display_name"]
    return subject_id


def _claim_history(conn, *, claim_id: str, supersedes_id: str | None) -> list[dict[str, Any]]:
    if not conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name='yy_memory_management_audit'"
    ).fetchone():
        return []
    ids = [claim_id]
    if supersedes_id:
        ids.append(supersedes_id)
    ph = ",".join("?" for _ in ids)
    rows = conn.execute(
        f"SELECT id,claim_id,operation,old_value_json,new_value_json,old_status,new_status,"
        f"operator,source,verification_ref,at FROM yy_memory_management_audit "
        f"WHERE claim_id IN ({ph}) ORDER BY at DESC, id DESC",
        ids,
    ).fetchall()
    return [
        {
            "audit_id": r["id"],
            "claim_id": r["claim_id"],
            "operation": r["operation"],
            "old_value": _parse_claim_value(r["old_value_json"]),
            "new_value": _parse_claim_value(r["new_value_json"]),
            "old_status": r["old_status"],
            "new_status": r["new_status"],
            "operator": r["operator"],
            "source": r["source"],
            "verification_ref": r["verification_ref"],
            "at": r["at"],
        }
        for r in rows
    ]


def read_managed_memories(
    runtime,
    *,
    scope: str | None = None,
    viewer_role: str = "admin",
    include_inactive: bool = False,
    limit: int = 50,
) -> list[dict[str, Any]]:
    """Build 6-field memory records (subject, fact, evidence_sources, scope, timeliness, history)."""
    runtime.require_ready()
    if viewer_role not in ("admin", "member"):
        raise StoreError("INVALID_INPUT")
    strict = _strict_audience(runtime)
    if viewer_role != "admin" and scope is None:
        raise StoreError("SCOPE_DENIED")
    if scope is not None:
        ScopeKey.parse(scope)
        if runtime.release_profile is not None and not runtime.release_profile.allows_scope(scope):
            raise StoreError("SCOPE_DENIED")

    conn = runtime.repository.connection
    statuses = ("active", "disputed", "superseded", "redacted", "archived") if include_inactive else ("active", "disputed")
    ph = ",".join("?" for _ in statuses)
    params: list[Any] = list(statuses)
    sql = f"SELECT * FROM yy_claims WHERE status IN ({ph})"
    if scope is not None:
        sql += " AND scope=?"
        params.append(scope)
    if viewer_role != "admin" and strict:
        sql += " AND visibility IN ('scope','public')"
    sql += " ORDER BY updated_at DESC, id DESC LIMIT ?"
    params.append(limit)
    rows = conn.execute(sql, params).fetchall()

    results = []
    for row in rows:
        aud = conn.execute(
            "SELECT kind,active,person_id,source_account_id FROM yy_claim_audiences WHERE claim_id=?",
            (row["id"],),
        ).fetchone()
        dyn = conn.execute(
            "SELECT memory_kind,strength FROM yy_claim_dynamics WHERE claim_id=?",
            (row["id"],),
        ).fetchone()
        ev_rows = conn.execute(
            "SELECT e.id,e.scope,e.kind,e.status,e.occurred_at FROM yy_evidence_links l "
            "JOIN yy_evidence e ON e.id=l.evidence_id "
            "WHERE l.owner_kind='claim' AND l.owner_id=? ORDER BY e.occurred_at DESC",
            (row["id"],),
        ).fetchall()
        spans = conn.execute(
            "SELECT evidence_id,span FROM yy_claim_spans WHERE claim_id=?",
            (row["id"],),
        ).fetchall()
        span_by_ev: dict[str, list[str]] = {}
        for sp in spans:
            span_by_ev.setdefault(sp["evidence_id"], []).append(sp["span"])
        results.append(
            {
                "subject": {
                    "id": row["subject_id"],
                    "label": _display_subject(conn, row["scope"], row["subject_id"]),
                },
                "fact": {
                    "claim_id": row["id"],
                    "revision": row["revision"],
                    "aspect": row["aspect"],
                    "condition_key": row["condition_key"],
                    "value": _parse_claim_value(row["value_json"]),
                    "epistemic": row["epistemic"],
                    "salience": row["salience"],
                },
                "evidence_sources": [
                    {
                        "evidence_id": ev["id"],
                        "scope": ev["scope"],
                        "kind": ev["kind"],
                        "status": ev["status"],
                        "occurred_at": ev["occurred_at"],
                        "spans": span_by_ev.get(ev["id"], []),
                    }
                    for ev in ev_rows
                ],
                "applicable_scope": {
                    "scope": row["scope"],
                    "visibility": row["visibility"],
                    "audience_kind": aud["kind"] if aud else "same_scope",
                    "audience_active": bool(aud["active"]) if aud else True,
                    "audience_isolated": strict,
                },
                "timeliness": {
                    "status": row["status"],
                    "valid_from": row["valid_from"],
                    "valid_to": row["valid_to"],
                    "last_cue_at": row["last_cue_at"],
                    "updated_at": row["updated_at"],
                    "supersedes_id": row["supersedes_id"],
                    "memory_kind": dyn["memory_kind"] if dyn else "ordinary",
                },
                "history": _claim_history(
                    conn, claim_id=row["id"], supersedes_id=row["supersedes_id"]
                ),
            }
        )
    return results


def preview_duplicate_memories(
    runtime,
    *,
    scope: str | None = None,
) -> list[dict[str, Any]]:
    """Return read-only suspected duplicate previews within the same scope; never auto-merge."""
    runtime.require_ready()
    if scope is not None:
        ScopeKey.parse(scope)
        if runtime.release_profile is not None and not runtime.release_profile.allows_scope(scope):
            raise StoreError("SCOPE_DENIED")
    conn = runtime.repository.connection
    params: list[Any] = []
    sql = "SELECT * FROM yy_claims WHERE status IN ('active','disputed')"
    if scope is not None:
        sql += " AND scope=?"
        params.append(scope)
    sql += " ORDER BY scope, subject_id, aspect, updated_at DESC"
    rows = conn.execute(sql, params).fetchall()
    buckets: dict[tuple[str, str, str, str], list[dict[str, Any]]] = {}
    for row in rows:
        key = (
            row["scope"],
            _norm_key(row["subject_id"]),
            _norm_key(row["aspect"]),
            _norm_key(row["condition_key"]),
        )
        buckets.setdefault(key, []).append(
            {
                "claim_id": row["id"],
                "revision": row["revision"],
                "scope": row["scope"],
                "subject_id": row["subject_id"],
                "aspect": row["aspect"],
                "condition_key": row["condition_key"],
                "value": _parse_claim_value(row["value_json"]),
                "status": row["status"],
                "updated_at": row["updated_at"],
            }
        )
    previews = []
    for (g_scope, g_sub, g_asp, g_cond), items in buckets.items():
        if len(items) < 2:
            continue
        previews.append(
            {
                "group_key": f"{g_scope}|{g_sub}|{g_asp}|{g_cond}",
                "scope": g_scope,
                "subject_id": items[0]["subject_id"],
                "aspect": items[0]["aspect"],
                "claims": items,
                "reason": "SAME_SCOPE_SUBJECT_ASPECT_CANDIDATES",
                "requires_manual_decision": True,
            }
        )
    return previews


def _invalidate_claim_derived_state(
    conn,
    *,
    claim_id: str,
    scope: str,
    now: int,
    redacted: bool,
    reason_code: str,
) -> None:
    conn.execute("DELETE FROM yy_embeddings WHERE claim_id=?", (claim_id,))
    if conn.execute(
        "SELECT 1 FROM sqlite_temp_master WHERE name='yy_claim_fts'"
    ).fetchone():
        conn.execute("DELETE FROM temp.yy_claim_fts")
    invalidate(conn, (("claim", claim_id),), now=now, redacted=redacted)
    if (
        conn.execute(
            "SELECT COUNT(*) FROM sqlite_master WHERE name IN ('yy_rolling_summaries','yy_rolling_summary_deps')"
        ).fetchone()[0]
        == 2
    ):
        conn.execute(
            "UPDATE yy_rolling_summaries SET status='invalidated',reason_code=?,"
            "summary_json='{}',evidence_refs_json='[]',revision=revision+1,updated_at=? "
            "WHERE scope=? AND status IN ('active','stale')",
            (reason_code, now, scope),
        )
        conn.execute("DELETE FROM yy_rolling_summary_deps WHERE scope=?", (scope,))
        conn.execute(
            "UPDATE yy_jobs SET state='cancelled',reason_code=?,revision=revision+1,updated_at=? "
            "WHERE kind='rolling_summary' AND scope=? AND state IN ('pending','claimed')",
            (reason_code, now, scope),
        )


def correct_claim(
    runtime,
    *,
    claim_id: str,
    expected_revision: int,
    new_value: str,
    operator: str = "dashboard",
    source: str = "yingying-memory-people-view",
    verification_ref: str,
) -> dict[str, Any]:
    """Manually supersede one claim with a verified correction, auditing old->new values."""
    runtime.require_ready()
    if getattr(runtime, "person_admin_capability", None) is None:
        raise StoreError("ADMIN_CAPABILITY_REQUIRED")
    if (
        not isinstance(verification_ref, str)
        or not verification_ref.strip()
        or len(verification_ref) > 512
    ):
        raise StoreError("VERIFICATION_REQUIRED")
    if (
        not isinstance(claim_id, str)
        or not claim_id.strip()
        or type(expected_revision) is not int
        or expected_revision < 1
        or not isinstance(new_value, str)
        or not new_value.strip()
        or len(new_value.strip()) > 512
    ):
        raise StoreError("INVALID_INPUT")

    cleaned_value = new_value.strip()
    new_value_json = json.dumps(cleaned_value, ensure_ascii=False)
    now = runtime.clock()
    with runtime.repository.transaction() as conn:
        if not conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='yy_memory_management_audit'"
        ).fetchone():
            raise StoreError("SCHEMA_NOT_READY")
        old = conn.execute(
            "SELECT * FROM yy_claims WHERE id=?", (claim_id,)
        ).fetchone()
        if old is None:
            raise StoreError("CLAIM_NOT_FOUND")
        if old["revision"] != expected_revision or old["status"] not in ("active", "disputed"):
            raise StoreError("CLAIM_REVISION_CONFLICT")

        old_aud = conn.execute(
            "SELECT * FROM yy_claim_audiences WHERE claim_id=?", (claim_id,)
        ).fetchone()
        conn.execute(
            "UPDATE yy_claims SET status='superseded',valid_to=?,revision=revision+1,updated_at=? "
            "WHERE id=? AND revision=?",
            (now, now, claim_id, expected_revision),
        )
        conn.execute(
            "UPDATE yy_claim_audiences SET active=0,revision=revision+1 WHERE claim_id=?",
            (claim_id,),
        )
        _invalidate_claim_derived_state(
            conn,
            claim_id=claim_id,
            scope=old["scope"],
            now=now,
            redacted=False,
            reason_code="MEMORY_CORRECTED",
        )

        new_claim_id = str(uuid4())
        conn.execute(
            "INSERT INTO yy_claims VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (
                new_claim_id,
                1,
                now,
                now,
                old["scope"],
                old["visibility"],
                old["subject_id"],
                old["aspect"],
                old["condition_key"],
                new_value_json,
                old["epistemic"],
                "active",
                now,
                None,
                claim_id,
                old["root_support_count"],
                max(now, old["last_cue_at"]),
                old["salience"],
            ),
        )
        conn.execute(
            "INSERT OR IGNORE INTO yy_evidence_links(owner_kind,owner_id,evidence_id,relation) "
            "SELECT 'claim', ?, evidence_id, relation FROM yy_evidence_links "
            "WHERE owner_kind='claim' AND owner_id=?",
            (new_claim_id, claim_id),
        )
        if old_aud is not None and old_aud["active"]:
            conn.execute(
                "INSERT INTO yy_claim_audiences VALUES(?,1,?,1,?,?,?)",
                (
                    new_claim_id,
                    old_aud["kind"],
                    old_aud["person_id"],
                    old_aud["source_account_id"],
                    old_aud["source_account_revision"],
                ),
            )
        conn.execute(
            "INSERT OR IGNORE INTO yy_claim_dynamics(claim_id,memory_kind,strength) "
            "SELECT ?, memory_kind, strength FROM yy_claim_dynamics WHERE claim_id=?",
            (new_claim_id, claim_id),
        )
        conn.execute(
            "INSERT OR IGNORE INTO yy_claim_links VALUES(?,?,'supersedes')",
            (new_claim_id, claim_id),
        )
        conn.execute(
            "INSERT INTO yy_memory_management_audit VALUES(?,?,?,?,?,?,?,?,?,?,?)",
            (
                str(uuid4()),
                claim_id,
                "correct",
                old["value_json"],
                new_value_json,
                old["status"],
                "superseded",
                operator,
                source,
                verification_ref.strip(),
                now,
            ),
        )
        conn.execute(
            "INSERT INTO yy_audit VALUES(?,?,?,?,?,?,?,?,?,?)",
            (
                str(uuid4()),
                f"memory-correct:{claim_id}:{new_claim_id}",
                "claim",
                claim_id,
                old["status"],
                "superseded",
                "MEMORY_CLAIM_CORRECTED",
                operator,
                now,
                f"{new_claim_id}|{verification_ref.strip()[:120]}",
            ),
        )
    return {
        "claim_id": claim_id,
        "new_claim_id": new_claim_id,
        "old_revision": expected_revision,
        "new_revision": 1,
        "superseded_revision": expected_revision + 1,
        "status": "active",
        "value": cleaned_value,
        "scope": old["scope"],
    }


def revoke_claim(
    runtime,
    *,
    claim_id: str,
    expected_revision: int,
    operator: str = "dashboard",
    source: str = "yingying-memory-people-view",
    verification_ref: str,
) -> dict[str, Any]:
    """Revoke/redact one claim and synchronize projections, rolling summaries, and recall."""
    runtime.require_ready()
    if getattr(runtime, "person_admin_capability", None) is None:
        raise StoreError("ADMIN_CAPABILITY_REQUIRED")
    if (
        not isinstance(verification_ref, str)
        or not verification_ref.strip()
        or len(verification_ref) > 512
    ):
        raise StoreError("VERIFICATION_REQUIRED")
    if (
        not isinstance(claim_id, str)
        or not claim_id.strip()
        or type(expected_revision) is not int
        or expected_revision < 1
    ):
        raise StoreError("INVALID_INPUT")

    now = runtime.clock()
    with runtime.repository.transaction() as conn:
        if not conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='yy_memory_management_audit'"
        ).fetchone():
            raise StoreError("SCHEMA_NOT_READY")
        old = conn.execute(
            "SELECT * FROM yy_claims WHERE id=?", (claim_id,)
        ).fetchone()
        if old is None:
            raise StoreError("CLAIM_NOT_FOUND")
        if old["revision"] != expected_revision or old["status"] in ("redacted", "archived"):
            raise StoreError("CLAIM_REVISION_CONFLICT")

        conn.execute(
            "UPDATE yy_claims SET value_json='null',status='redacted',valid_to=?,revision=revision+1,updated_at=? "
            "WHERE id=? AND revision=?",
            (now, now, claim_id, expected_revision),
        )
        conn.execute(
            "UPDATE yy_claim_audiences SET active=0,revision=revision+1 WHERE claim_id=?",
            (claim_id,),
        )
        _invalidate_claim_derived_state(
            conn,
            claim_id=claim_id,
            scope=old["scope"],
            now=now,
            redacted=True,
            reason_code="MEMORY_REVOKED",
        )
        conn.execute(
            "INSERT INTO yy_memory_management_audit VALUES(?,?,?,?,?,?,?,?,?,?,?)",
            (
                str(uuid4()),
                claim_id,
                "revoke",
                old["value_json"],
                "null",
                old["status"],
                "redacted",
                operator,
                source,
                verification_ref.strip(),
                now,
            ),
        )
        conn.execute(
            "INSERT INTO yy_audit VALUES(?,?,?,?,?,?,?,?,?,?)",
            (
                str(uuid4()),
                f"memory-revoke:{claim_id}:r{expected_revision + 1}",
                "claim",
                claim_id,
                old["status"],
                "redacted",
                "MEMORY_CLAIM_REVOKED",
                operator,
                now,
                verification_ref.strip()[:120],
            ),
        )
    return {
        "claim_id": claim_id,
        "old_revision": expected_revision,
        "revision": expected_revision + 1,
        "status": "redacted",
        "scope": old["scope"],
    }
