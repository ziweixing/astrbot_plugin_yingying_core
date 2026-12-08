"""Validate polymorphic evidence owners and diagnose dangling references."""

import sqlite3

from ..store import StoreError

# Registry entries are application-owned SQL, never model-controlled table names.
OWNER_QUERIES = {
    "memory_proposal": "SELECT scope FROM yy_memory_proposals WHERE id=?",
    "claim": "SELECT scope FROM yy_claims WHERE id=?",
    "projection": "SELECT scope FROM yy_projections WHERE id=?",
    "desire": "SELECT scope FROM yy_desires WHERE id=?",
    "commitment": "SELECT scope FROM yy_commitments WHERE id=?",
    "reminder": "SELECT scope FROM yy_reminders WHERE id=?",
    "task": "SELECT scope FROM yy_tasks WHERE id=?",
    "operation": "SELECT t.scope FROM yy_operations o JOIN yy_tasks t ON t.id=o.task_id WHERE o.id=?",
    "speech": "SELECT scope FROM yy_speeches WHERE id=?",
    "model_call": "SELECT scope FROM yy_model_calls WHERE id=?",
    "self_experience": "SELECT scope FROM yy_self_experiences WHERE id=?",
}


def link_evidence(
    conn: sqlite3.Connection,
    *,
    owner_kind: str,
    owner_id: str,
    evidence_id: str,
    relation: str,
) -> None:
    """Add an evidence reference after resolving its registered owner and scope.

    Args:
        conn: Existing unified write transaction.
        owner_kind: Exact application registry kind.
        owner_id: Persisted owner UUID.
        evidence_id: Active supporting evidence.
        relation: Application-selected relation, not an authorization rule.

    Raises:
        StoreError: Owner is unknown, absent, or belongs to another scope.
    """
    if (
        not conn.in_transaction
        or owner_kind not in OWNER_QUERIES
        or relation not in {"supports", "quoted", "source", "delivery", "result"}
    ):
        raise StoreError("INVALID_INPUT")
    try:
        owner = conn.execute(OWNER_QUERIES[owner_kind], (owner_id,)).fetchone()
    except sqlite3.OperationalError as error:
        if "no such table" not in str(error):
            raise
        raise StoreError("CAPABILITY_UNAVAILABLE") from error
    evidence = conn.execute(
        "SELECT scope FROM yy_evidence WHERE id=? AND status='active'", (evidence_id,)
    ).fetchone()
    if owner is None or evidence is None:
        raise StoreError("INVALID_INPUT")
    if owner[0] != evidence[0]:
        raise StoreError("SCOPE_DENIED")
    conn.execute(
        "INSERT OR IGNORE INTO yy_evidence_links VALUES(?,?,?,?)",
        (owner_kind, owner_id, evidence_id, relation),
    )


def scan_orphans(conn: sqlite3.Connection) -> list[dict]:
    """Report missing owners, roots and scope mismatches without reading bodies.

    Args:
        conn: Read-capable unified connection.

    Returns:
        Metadata-only orphan diagnostics; no references are automatically removed.
    """
    problems = []
    for row in conn.execute(
        "SELECT owner_kind,owner_id,evidence_id FROM yy_evidence_links"
    ).fetchall():
        kind, owner_id, evidence_id = row
        owner = None
        if kind in OWNER_QUERIES:
            try:
                owner = conn.execute(OWNER_QUERIES[kind], (owner_id,)).fetchone()
            except sqlite3.OperationalError as error:
                if "no such table" not in str(error):
                    raise
        evidence = conn.execute(
            "SELECT scope FROM yy_evidence WHERE id=?", (evidence_id,)
        ).fetchone()
        reason = (
            "UNKNOWN_OWNER_KIND"
            if kind not in OWNER_QUERIES
            else "MISSING_OWNER"
            if owner is None
            else "MISSING_EVIDENCE"
            if evidence is None
            else "SCOPE_MISMATCH"
            if owner[0] != evidence[0]
            else None
        )
        if reason:
            problems.append(
                {
                    "owner_kind": kind,
                    "owner_id": owner_id,
                    "evidence_id": evidence_id,
                    "reason_code": reason,
                }
            )
    return problems
