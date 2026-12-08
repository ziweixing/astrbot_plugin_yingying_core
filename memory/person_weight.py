"""Authorized 6-band person weight scoring with split overheard vs. direct interaction."""

from __future__ import annotations

import hashlib
import json
import math
from uuid import uuid4

from ..contracts import ScopeKey
from ..store import Repository, StoreError

DAY_MS = 86_400_000
OVERHEARD_CEILING = 24.0

BANDS: tuple[tuple[str, float, float, str], ...] = (
    ("stranger", 0.0, 0.55, "初次接触"),
    ("acquaintance", 10.0, 0.80, "略有印象"),
    ("familiar", 25.0, 1.00, "比较熟悉"),
    ("close", 45.0, 1.40, "相熟常聊"),
    ("intimate", 70.0, 1.85, "很熟的朋友"),
    ("imprint", 90.0, 2.40, "深刻印象"),
)


def classify_band(score: float) -> tuple[str, float, str]:
    """Map a [0, 100] score to (band_key, decay_factor, zh_label)."""
    clamped = max(0.0, min(100.0, float(score)))
    selected = BANDS[0]
    for entry in BANDS:
        if clamped >= entry[1]:
            selected = entry
    return selected[0], selected[2], selected[3]


def build_subject_key(*, scope: str, subject_id: str, person_id: str | None = None) -> str:
    if person_id:
        return f"person:{person_id}"
    return f"scope:{scope}|actor:{subject_id}"


def _is_private_scope(scope: str) -> bool:
    if not scope or scope == "internal/yingying":
        return False
    try:
        return ScopeKey.parse(scope).conversation_type == "private"
    except ValueError:
        return False


def compute_person_weight(
    conn,
    *,
    scope: str,
    subject_id: str,
    person_id: str | None = None,
    now_ms: int,
    persist: bool = False,
) -> dict:
    """Compute bounded [0, 100] person weight keeping overheard vs. direct scoring separate."""
    cutoff_row = conn.execute("SELECT cutoff_seq FROM yy_memory_reset WHERE id=1").fetchone()
    cutoff_seq = cutoff_row[0] if cutoff_row else 0

    claim_rows = conn.execute(
        "SELECT c.id, c.salience, COALESCE(d.memory_kind, 'ordinary') AS memory_kind, c.valid_from "
        "FROM yy_claims c LEFT JOIN yy_claim_dynamics d ON d.claim_id=c.id "
        "WHERE c.scope=? AND c.subject_id=? AND c.status='active'",
        (scope, subject_id),
    ).fetchall()
    seen_claim_ids = {row["id"] for row in claim_rows}
    extra_claims = []
    if person_id:
        extra_claims = conn.execute(
            "SELECT DISTINCT c.id, c.salience, COALESCE(d.memory_kind, 'ordinary') AS memory_kind, c.valid_from "
            "FROM yy_claims c LEFT JOIN yy_claim_dynamics d ON d.claim_id=c.id "
            "JOIN yy_claim_audiences a ON a.claim_id=c.id "
            "JOIN yy_person_accounts pa ON pa.id=a.source_account_id AND pa.person_id=a.person_id "
            "AND pa.revision=a.source_account_revision "
            "WHERE a.kind='person' AND a.active=1 AND a.person_id=? AND c.status='active'",
            (person_id,),
        ).fetchall()
    all_claims = list(claim_rows)
    for row in extra_claims:
        if row["id"] not in seen_claim_ids:
            seen_claim_ids.add(row["id"])
            all_claims.append(row)

    active_claims = len(all_claims)
    important_claims = sum(
        1 for row in all_claims if row["memory_kind"] == "important" or (row["salience"] or 0) >= 75
    )

    is_private = 1 if _is_private_scope(scope) else 0
    msg_rows = conn.execute(
        "SELECT e.id, e.occurred_at, "
        "CAST((e.occurred_at + 28800000) / 86400000 AS INTEGER) AS day_bucket, "
        "(CASE WHEN ? = 1 "
        " OR EXISTS(SELECT 1 FROM yy_input_routes ir WHERE ir.evidence_id=e.id AND ir.directed=1) "
        " OR EXISTS(SELECT 1 FROM yy_message_observations mo WHERE mo.evidence_id=e.id AND mo.reply_to_self=1) "
        " OR EXISTS(SELECT 1 FROM yy_message_observations mo "
        "           JOIN yy_delivery_attempts da ON da.message_id=mo.reply_to AND da.state IN ('submitted','confirmed') "
        "           JOIN yy_speeches s ON s.id=da.speech_id AND s.scope=e.scope "
        "           WHERE mo.evidence_id=e.id AND mo.reply_to IS NOT NULL AND mo.reply_to!='') "
        " OR EXISTS(SELECT 1 FROM yy_speeches s WHERE s.scope=e.scope AND s.purpose='direct' "
        "           AND s.state IN ('submitted','confirmed') AND s.cause_id='ingress:' || e.id) "
        " THEN 1 ELSE 0 END) AS is_direct "
        "FROM yy_evidence e "
        "WHERE e.scope=? AND e.actor_id=? AND e.kind='message' "
        "AND e.status='active' AND e.ingest_seq>?",
        (is_private, scope, subject_id, cutoff_seq),
    ).fetchall()

    overheard_messages = 0
    overheard_days_set: set[int] = set()
    overheard_last_seen_at: int | None = None
    direct_messages = 0
    direct_days_set: set[int] = set()
    direct_last_seen_at: int | None = None
    all_days_set: set[int] = set()
    last_seen_at: int | None = None

    for row in msg_rows:
        occ = int(row["occurred_at"])
        day_bucket = int(row["day_bucket"])
        all_days_set.add(day_bucket)
        if last_seen_at is None or occ > last_seen_at:
            last_seen_at = occ
        if row["is_direct"]:
            direct_messages += 1
            direct_days_set.add(day_bucket)
            if direct_last_seen_at is None or occ > direct_last_seen_at:
                direct_last_seen_at = occ
        else:
            overheard_messages += 1
            overheard_days_set.add(day_bucket)
            if overheard_last_seen_at is None or occ > overheard_last_seen_at:
                overheard_last_seen_at = occ

    message_count = len(msg_rows)
    distinct_days = len(all_days_set)
    overheard_days = len(overheard_days_set)
    direct_days = len(direct_days_set)

    overheard_recency = (
        4.0 * (0.5 ** (max(0, now_ms - overheard_last_seen_at) / (30.0 * DAY_MS)))
        if overheard_last_seen_at is not None
        else 0.0
    )
    overheard_score = (
        min(
            OVERHEARD_CEILING,
            round(
                min(12.0, overheard_days * 2.5)
                + min(8.0, math.log1p(overheard_messages) * 2.0)
                + overheard_recency,
                2,
            ),
        )
        if overheard_messages > 0
        else 0.0
    )

    if direct_messages == 0:
        direct_score = 0.0
        computed = overheard_score
        if active_claims >= 1:
            computed = max(10.0, min(OVERHEARD_CEILING, computed))
    else:
        claim_pts = min(40.0, active_claims * 4.0 + important_claims * 4.0)
        day_pts = min(35.0, direct_days * 5.0)
        msg_pts = min(15.0, math.log1p(direct_messages) * 4.0)
        recency_pts = (
            10.0 * (0.5 ** (max(0, now_ms - direct_last_seen_at) / (30.0 * DAY_MS)))
            if direct_last_seen_at is not None
            else 0.0
        )
        direct_score = min(100.0, round(claim_pts + day_pts + msg_pts + recency_pts, 2))
        computed = max(overheard_score, direct_score)
        if active_claims >= 1:
            computed = max(10.0, computed)

    has_direct = direct_messages > 0
    interaction_mode = "direct" if has_direct else ("overheard_only" if overheard_messages > 0 else "none")

    subject_key = build_subject_key(scope=scope, subject_id=subject_id, person_id=person_id)
    has_table = bool(
        conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='yy_person_weights'"
        ).fetchone()
    )
    manual_score = None
    manual_reason = None
    if has_table:
        stored = conn.execute(
            "SELECT * FROM yy_person_weights WHERE subject_key=?",
            (subject_key,),
        ).fetchone()
        if stored is not None and stored["manual_score"] is not None:
            manual_score = float(stored["manual_score"])
            manual_reason = stored["manual_reason"]

    effective_score = manual_score if manual_score is not None else computed
    band, decay_factor, band_label = classify_band(effective_score)
    result = {
        "subject_key": subject_key,
        "scope": scope,
        "subject_id": subject_id,
        "person_id": person_id,
        "score": round(effective_score, 2),
        "computed_score": computed,
        "manual_score": manual_score,
        "manual_reason": manual_reason,
        "band": band,
        "band_label": band_label,
        "decay_factor": decay_factor,
        "stats": {
            "active_claims": active_claims,
            "important_claims": important_claims,
            "message_count": message_count,
            "distinct_days": distinct_days,
            "last_seen_at": last_seen_at,
            "overheard_messages": overheard_messages,
            "overheard_days": overheard_days,
            "overheard_last_seen_at": overheard_last_seen_at,
            "overheard_score": overheard_score,
            "direct_messages": direct_messages,
            "direct_days": direct_days,
            "direct_last_seen_at": direct_last_seen_at,
            "direct_score": direct_score,
            "has_direct_interaction": has_direct,
            "interaction_mode": interaction_mode,
            "computed_score": computed,
        },
    }
    if persist and has_table:
        upsert_person_weight(conn, result, now_ms=now_ms)
    return result


def upsert_person_weight(conn, weight: dict, *, now_ms: int) -> None:
    """Persist computed score & stats while preserving any manual_score override."""
    if not conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name='yy_person_weights'"
    ).fetchone():
        return
    stats_json = json.dumps(weight.get("stats") or {}, ensure_ascii=False, sort_keys=True)
    existing = conn.execute(
        "SELECT id, revision, manual_score, manual_reason FROM yy_person_weights WHERE subject_key=?",
        (weight["subject_key"],),
    ).fetchone()
    if existing is not None:
        effective = (
            float(existing["manual_score"])
            if existing["manual_score"] is not None
            else float(weight["computed_score"])
        )
        band, _, _ = classify_band(effective)
        conn.execute(
            "UPDATE yy_person_weights SET revision=revision+1, updated_at=?, person_id=COALESCE(?, person_id), "
            "score=?, band=?, stats_json=? WHERE id=?",
            (
                now_ms,
                weight.get("person_id"),
                effective,
                band,
                stats_json,
                existing["id"],
            ),
        )
    else:
        band, _, _ = classify_band(float(weight["score"]))
        conn.execute(
            "INSERT INTO yy_person_weights VALUES(?,1,?,?,?,?,?,?,NULL,NULL,?)",
            (
                str(uuid4()),
                now_ms,
                now_ms,
                weight["subject_key"],
                weight.get("person_id"),
                float(weight["score"]),
                band,
                stats_json,
            ),
        )


def calibrate_person_weight(
    repository: Repository,
    clock,
    *,
    subject_key: str,
    manual_score: float | int | None,
    reason: str | None = None,
    operator: str,
    source: str,
    verification_ref: str,
    person_id: str | None = None,
) -> dict:
    """Audited administrator calibration of a person's weight override."""
    repository.require_ready()
    if not isinstance(subject_key, str) or not subject_key.strip() or len(subject_key) > 512:
        raise StoreError("INVALID_INPUT")
    if manual_score is not None:
        if isinstance(manual_score, bool) or not isinstance(manual_score, (int, float)):
            raise StoreError("INVALID_INPUT")
        if not 0.0 <= float(manual_score) <= 100.0:
            raise StoreError("INVALID_INPUT")
        manual_val: float | None = round(float(manual_score), 2)
    else:
        manual_val = None
    clean_reason = reason.strip()[:256] if isinstance(reason, str) and reason.strip() else None
    command_id = "calibrate-weight:" + str(uuid4())
    payload = {
        "op": "calibrate_person_weight",
        "subject_key": subject_key.strip(),
        "manual_score": manual_val,
        "reason": clean_reason,
        "operator": operator,
        "source": source,
        "verification_ref": verification_ref,
    }

    def apply(conn):
        now = clock()
        existing = conn.execute(
            "SELECT * FROM yy_person_weights WHERE subject_key=?",
            (subject_key.strip(),),
        ).fetchone()
        effective = manual_val if manual_val is not None else (
            float(existing["score"]) if existing is not None else 10.0
        )
        if manual_val is None and existing is not None:
            stats = json.loads(existing["stats_json"] or "{}")
            if "computed_score" in stats and stats["computed_score"] is not None:
                effective = float(stats["computed_score"])
            elif stats.get("active_claims", 0) >= 1:
                effective = max(10.0, float(existing["score"]))
            else:
                effective = 0.0
        band, decay_factor, band_label = classify_band(effective)
        if existing is not None:
            new_rev = existing["revision"] + 1
            conn.execute(
                "UPDATE yy_person_weights SET revision=?, updated_at=?, person_id=COALESCE(?, person_id), "
                "score=?, band=?, manual_score=?, manual_reason=? WHERE id=?",
                (new_rev, now, person_id, effective, band, manual_val, clean_reason, existing["id"]),
            )
            wid = existing["id"]
        else:
            wid = str(uuid4())
            new_rev = 1
            conn.execute(
                "INSERT INTO yy_person_weights VALUES(?,1,?,?,?,?,?,?,?,?,?)",
                (
                    wid,
                    now,
                    now,
                    subject_key.strip(),
                    person_id,
                    effective,
                    band,
                    manual_val,
                    clean_reason,
                    "{}",
                ),
            )
        conn.execute(
            "INSERT INTO yy_audit VALUES(?,?,?,?,?,?,?,?,?,?)",
            (
                str(uuid4()),
                command_id,
                "person_weight",
                wid,
                None,
                "calibrated",
                band,
                operator,
                now,
                hashlib.sha256(
                    json.dumps(payload, sort_keys=True, ensure_ascii=False).encode()
                ).hexdigest(),
            ),
        )
        return {
            "id": wid,
            "revision": new_rev,
            "subject_key": subject_key.strip(),
            "score": effective,
            "manual_score": manual_val,
            "manual_reason": clean_reason,
            "band": band,
            "band_label": band_label,
            "decay_factor": decay_factor,
        }

    return repository.command(command_id, payload, apply)
