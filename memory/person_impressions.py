"""Group observation summaries and tentative, revocable person impressions."""

from __future__ import annotations

import hashlib
import json
import re
from collections import Counter
from datetime import datetime
from uuid import uuid4
from zoneinfo import ZoneInfo

from ..contracts import ScopeKey
from ..store import Repository, StoreError

SHANGHAI_TZ = ZoneInfo("Asia/Shanghai")

_STOPWORDS = frozenset(
    {
        "的",
        "了",
        "吗",
        "呢",
        "啊",
        "吧",
        "呀",
        "哦",
        "嗯",
        "哈",
        "哈哈",
        "哈哈哈",
        "呵呵",
        "是",
        "在",
        "有",
        "我",
        "你",
        "他",
        "她",
        "它",
        "我们",
        "你们",
        "他们",
        "这个",
        "那个",
        "什么",
        "怎么",
        "为什么",
        "可以",
        "不是",
        "没有",
        "就是",
        "觉得",
        "感觉",
        "一个",
        "今天",
        "明天",
        "现在",
        "时候",
        "知道",
        "看看",
        "一下",
        "hello",
        "hi",
        "the",
        "and",
        "for",
        "you",
        "that",
        "this",
        "with",
    }
)

_TOKEN_RE = re.compile(r"[\u3400-\u9fff]{2,4}|[A-Za-z0-9_-]{2,24}")


def _extract_topics(texts: list[str], *, max_topics: int = 4) -> tuple[str, ...]:
    """Extract recurring 2+ char topic tokens without exposing verbatim quotes."""
    counts: Counter[str] = Counter()
    for text in texts:
        seen_in_msg: set[str] = set()
        for raw in _TOKEN_RE.findall(str(text or "")):
            tok = raw.strip().lower() if raw.isascii() else raw.strip()
            if len(tok) < 2 or tok in _STOPWORDS or tok.isdigit():
                continue
            if tok not in seen_in_msg:
                seen_in_msg.add(tok)
                counts[tok] += 1
    repeated = [tok for tok, cnt in counts.most_common(12) if cnt >= 2]
    if not repeated:
        repeated = [tok for tok, _ in counts.most_common(max_topics)]
    return tuple(repeated[:max_topics])


def extract_group_observation(
    conn,
    *,
    scope: str,
    subject_id: str,
    now_ms: int,
    cutoff_seq: int | None = None,
    persist: bool = False,
    limit: int = 30,
) -> dict | None:
    """Summarize scoped group-chat presence & recurring topics from active evidence only."""
    try:
        parsed = ScopeKey.parse(scope)
    except ValueError:
        return None
    if parsed.conversation_type != "group":
        return None

    if cutoff_seq is None:
        cutoff_row = conn.execute(
            "SELECT cutoff_seq FROM yy_memory_reset WHERE id=1"
        ).fetchone()
        cutoff_seq = int(cutoff_row[0]) if cutoff_row else 0

    rows = conn.execute(
        "SELECT e.id, e.occurred_at, COALESCE(p.text, '') AS text "
        "FROM yy_evidence e "
        "LEFT JOIN yy_payloads p ON p.id=e.payload_ref AND p.scope=e.scope AND p.status='active' "
        "WHERE e.scope=? AND e.actor_id=? AND e.kind='message' AND e.status='active' AND e.ingest_seq>? "
        "ORDER BY e.ingest_seq DESC LIMIT ?",
        (scope, subject_id, cutoff_seq, max(1, min(60, int(limit)))),
    ).fetchall()
    if not rows:
        return None

    total_row = conn.execute(
        "SELECT COUNT(*) AS msg_count, MAX(occurred_at) AS last_seen "
        "FROM yy_evidence WHERE scope=? AND actor_id=? AND kind='message' "
        "AND status='active' AND ingest_seq>?",
        (scope, subject_id, cutoff_seq),
    ).fetchone()
    msg_count = int(total_row["msg_count"] or len(rows)) if total_row else len(rows)
    last_seen_at = int(total_row["last_seen"] or rows[0]["occurred_at"])
    days = {
        datetime.fromtimestamp(int(r["occurred_at"]) / 1000, SHANGHAI_TZ).date().isoformat()
        for r in rows
    }
    day_count = len(days)
    texts = [r["text"] for r in rows if r["text"]]
    topics = _extract_topics(texts, max_topics=4)
    source_ids = tuple(r["id"] for r in rows[:6])

    if day_count > 1:
        base = f"在本群见过 {msg_count} 次（{day_count} 天）"
    else:
        base = f"在本群见过 {msg_count} 次"
    if topics:
        summary = f"{base}，常聊：{'、'.join(topics)}"
    else:
        summary = base

    result = {
        "scope": scope,
        "subject_id": subject_id,
        "category": "group_observation",
        "summary": summary,
        "topics": topics,
        "tentative": True,
        "message_count": msg_count,
        "day_count": day_count,
        "last_seen_at": last_seen_at,
        "source_evidence_ids": source_ids,
    }
    if persist and _has_table(conn):
        _upsert_group_observation(conn, result, now_ms=now_ms)
    return result


def _has_table(conn) -> bool:
    return bool(
        conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='yy_person_impressions'"
        ).fetchone()
    )


def _sync_sources(conn, impression_id: str, evidence_ids: tuple[str, ...]) -> None:
    conn.execute(
        "DELETE FROM yy_person_impression_sources WHERE impression_id=?",
        (impression_id,),
    )
    for ev_id in dict.fromkeys(evidence_ids):
        conn.execute(
            "INSERT OR IGNORE INTO yy_person_impression_sources(impression_id, evidence_id) VALUES(?,?)",
            (impression_id, ev_id),
        )


def _upsert_group_observation(conn, obs: dict, *, now_ms: int) -> str:
    existing = conn.execute(
        "SELECT id, revision, summary, topics_json, source_evidence_ids_json "
        "FROM yy_person_impressions "
        "WHERE scope=? AND subject_id=? AND category='group_observation' AND status='active' "
        "ORDER BY updated_at DESC, id DESC LIMIT 1",
        (obs["scope"], obs["subject_id"]),
    ).fetchone()
    topics_json = json.dumps(list(obs["topics"]), ensure_ascii=False)
    sources_json = json.dumps(list(obs["source_evidence_ids"]), ensure_ascii=False)
    if existing is not None:
        if (
            existing["summary"] == obs["summary"]
            and existing["topics_json"] == topics_json
            and existing["source_evidence_ids_json"] == sources_json
        ):
            obs["id"] = existing["id"]
            obs["revision"] = existing["revision"]
            return existing["id"]
        new_rev = int(existing["revision"]) + 1
        conn.execute(
            "UPDATE yy_person_impressions SET revision=?, summary=?, topics_json=?, "
            "source_evidence_ids_json=?, updated_at=? WHERE id=?",
            (new_rev, obs["summary"], topics_json, sources_json, now_ms, existing["id"]),
        )
        _sync_sources(conn, existing["id"], tuple(obs["source_evidence_ids"]))
        obs["id"] = existing["id"]
        obs["revision"] = new_rev
        return existing["id"]

    imp_id = str(uuid4())
    conn.execute(
        "INSERT INTO yy_person_impressions "
        "(id, revision, scope, subject_id, person_id, category, summary, topics_json, "
        "tentative, status, source_evidence_ids_json, created_at, updated_at) "
        "VALUES (?,1,?,?,NULL,'group_observation',?,?,1,'active',?,?,?)",
        (
            imp_id,
            obs["scope"],
            obs["subject_id"],
            obs["summary"],
            topics_json,
            sources_json,
            now_ms,
            now_ms,
        ),
    )
    _sync_sources(conn, imp_id, tuple(obs["source_evidence_ids"]))
    obs["id"] = imp_id
    obs["revision"] = 1
    return imp_id


def record_tentative_impression(
    repository: Repository,
    clock,
    *,
    scope: str,
    subject_id: str,
    person_id: str | None = None,
    summary: str,
    source_evidence_ids: tuple[str, ...] | list[str],
    operator: str = "core",
    topics: tuple[str, ...] = (),
) -> dict:
    """Create or update a tentative, evidence-backed personal impression after direct interaction."""
    repository.require_ready()
    clean_summary = str(summary or "").strip()[:240]
    clean_sources = tuple(dict.fromkeys(str(s).strip() for s in source_evidence_ids if str(s).strip()))
    if not clean_summary or not clean_sources or not str(subject_id or "").strip():
        raise StoreError("INVALID_INPUT")
    clean_topics = tuple(str(t).strip()[:32] for t in topics if str(t).strip())[:6]
    from .person_weight import compute_person_weight

    command_id = "record-impression:" + str(uuid4())
    payload = {
        "op": "record_tentative_impression",
        "scope": scope,
        "subject_id": subject_id,
        "person_id": person_id,
        "summary": clean_summary,
        "topics": list(clean_topics),
        "source_evidence_ids": list(clean_sources),
        "operator": operator,
    }

    def apply(conn):
        if not _has_table(conn):
            raise StoreError("SCHEMA_NOT_READY")
        now = clock()
        for ev_id in clean_sources:
            row = conn.execute(
                "SELECT 1 FROM yy_evidence WHERE id=? AND scope=? AND status='active'",
                (ev_id, scope),
            ).fetchone()
            if row is None:
                raise StoreError("SOURCE_DELETED")
        weight = compute_person_weight(
            conn,
            scope=scope,
            subject_id=subject_id,
            person_id=person_id,
            now_ms=now,
            persist=False,
        )
        if not weight["stats"].get("has_direct_interaction"):
            raise StoreError("DIRECT_INTERACTION_REQUIRED")

        existing = conn.execute(
            "SELECT id, revision FROM yy_person_impressions "
            "WHERE scope=? AND subject_id=? AND category='impression' AND status='active' "
            "ORDER BY updated_at DESC, id DESC LIMIT 1",
            (scope, subject_id),
        ).fetchone()
        topics_json = json.dumps(list(clean_topics), ensure_ascii=False)
        sources_json = json.dumps(list(clean_sources), ensure_ascii=False)
        if existing is not None:
            new_rev = int(existing["revision"]) + 1
            imp_id = existing["id"]
            conn.execute(
                "UPDATE yy_person_impressions SET revision=?, person_id=COALESCE(?, person_id), "
                "summary=?, topics_json=?, tentative=1, source_evidence_ids_json=?, updated_at=? WHERE id=?",
                (new_rev, person_id, clean_summary, topics_json, sources_json, now, imp_id),
            )
        else:
            new_rev = 1
            imp_id = str(uuid4())
            conn.execute(
                "INSERT INTO yy_person_impressions "
                "(id, revision, scope, subject_id, person_id, category, summary, topics_json, "
                "tentative, status, source_evidence_ids_json, created_at, updated_at) "
                "VALUES (?,1,?,?,?,?,?,?,1,'active',?,?,?)",
                (
                    imp_id,
                    scope,
                    subject_id,
                    person_id,
                    "impression",
                    clean_summary,
                    topics_json,
                    sources_json,
                    now,
                    now,
                ),
            )
        _sync_sources(conn, imp_id, clean_sources)
        conn.execute(
            "INSERT INTO yy_audit VALUES(?,?,?,?,?,?,?,?,?,?)",
            (
                str(uuid4()),
                command_id,
                "person_impression",
                imp_id,
                None if new_rev == 1 else "active",
                "active",
                "IMPRESSION_RECORDED",
                operator,
                now,
                hashlib.sha256(
                    json.dumps(payload, sort_keys=True, ensure_ascii=False).encode()
                ).hexdigest(),
            ),
        )
        return {
            "id": imp_id,
            "revision": new_rev,
            "scope": scope,
            "subject_id": subject_id,
            "person_id": person_id,
            "category": "impression",
            "summary": clean_summary,
            "topics": list(clean_topics),
            "tentative": True,
            "status": "active",
            "source_evidence_ids": list(clean_sources),
            "updated_at": now,
        }

    return repository.command(command_id, payload, apply)


def revoke_person_impression(
    repository: Repository,
    clock,
    *,
    impression_id: str,
    expected_revision: int,
    operator: str,
    source: str,
    verification_ref: str,
) -> dict:
    """Audited revocation of an active tentative impression or observation."""
    repository.require_ready()
    if (
        not isinstance(impression_id, str)
        or not impression_id.strip()
        or type(expected_revision) is not int
        or expected_revision < 1
    ):
        raise StoreError("INVALID_INPUT")
    if any(
        not isinstance(x, str) or not x.strip() or len(x) > 512
        for x in (operator, source, verification_ref)
    ):
        raise StoreError("VERIFICATION_REQUIRED")
    command_id = "revoke-impression:" + str(uuid4())
    payload = {
        "op": "revoke_person_impression",
        "impression_id": impression_id.strip(),
        "expected_revision": expected_revision,
        "operator": operator,
        "source": source,
        "verification_ref": verification_ref.strip(),
    }

    def apply(conn):
        if not _has_table(conn):
            raise StoreError("SCHEMA_NOT_READY")
        row = conn.execute(
            "SELECT * FROM yy_person_impressions WHERE id=?",
            (impression_id.strip(),),
        ).fetchone()
        if row is None:
            raise StoreError("IMPRESSION_NOT_FOUND")
        if int(row["revision"]) != expected_revision or row["status"] != "active":
            raise StoreError("REVISION_CONFLICT")
        now = clock()
        new_rev = expected_revision + 1
        conn.execute(
            "UPDATE yy_person_impressions SET revision=?, status='revoked', summary='', "
            "topics_json='[]', source_evidence_ids_json='[]', revoked_reason=?, revoked_by=?, "
            "updated_at=? WHERE id=?",
            (new_rev, verification_ref.strip()[:256], operator, now, row["id"]),
        )
        conn.execute(
            "DELETE FROM yy_person_impression_sources WHERE impression_id=?",
            (row["id"],),
        )
        conn.execute(
            "INSERT INTO yy_audit VALUES(?,?,?,?,?,?,?,?,?,?)",
            (
                str(uuid4()),
                command_id,
                "person_impression",
                row["id"],
                "active",
                "revoked",
                "IMPRESSION_REVOKED",
                operator,
                now,
                hashlib.sha256(
                    json.dumps(payload, sort_keys=True, ensure_ascii=False).encode()
                ).hexdigest(),
            ),
        )
        return {
            "id": row["id"],
            "revision": new_rev,
            "status": "revoked",
            "updated_at": now,
        }

    return repository.command(command_id, payload, apply)


def invalidate_impressions_for_evidence(
    conn, evidence_ids: list[str] | tuple[str, ...], *, now_ms: int
) -> int:
    """Invalidate any active impressions citing retracted/tombstoned evidence."""
    if not evidence_ids or not _has_table(conn):
        return 0
    ids = tuple(dict.fromkeys(str(eid) for eid in evidence_ids if eid))
    if not ids:
        return 0
    placeholders = ",".join("?" for _ in ids)
    affected = [
        r[0]
        for r in conn.execute(
            f"SELECT DISTINCT i.id FROM yy_person_impressions i "
            f"JOIN yy_person_impression_sources s ON s.impression_id=i.id "
            f"WHERE i.status='active' AND s.evidence_id IN ({placeholders})",
            ids,
        ).fetchall()
    ]
    if not affected:
        return 0
    imp_placeholders = ",".join("?" for _ in affected)
    changed = conn.execute(
        f"UPDATE yy_person_impressions SET revision=revision+1, status='source_invalidated', "
        f"summary='', topics_json='[]', source_evidence_ids_json='[]', updated_at=? "
        f"WHERE id IN ({imp_placeholders}) AND status='active'",
        (now_ms, *affected),
    ).rowcount
    conn.execute(
        f"DELETE FROM yy_person_impression_sources WHERE impression_id IN ({imp_placeholders})",
        tuple(affected),
    )
    return changed


def invalidate_impressions_for_person_unbind(
    conn, *, account_id: str, old_person_id: str | None, now_ms: int
) -> int:
    """Detach or invalidate impressions affected when an account is unbound from a person."""
    if not old_person_id or not _has_table(conn):
        return 0
    return conn.execute(
        "UPDATE yy_person_impressions SET person_id=NULL, revision=revision+1, updated_at=? "
        "WHERE person_id=? AND status='active'",
        (now_ms, old_person_id),
    ).rowcount


def read_person_impressions(
    conn,
    *,
    scope: str | None = None,
    subject_id: str | None = None,
    person_id: str | None = None,
    category: str | None = None,
    include_inactive: bool = False,
    limit: int = 30,
) -> list[dict]:
    """Read person impressions/observations whose source evidence remains active."""
    if not _has_table(conn):
        return []
    clauses: list[str] = []
    params: list = []
    if not include_inactive:
        clauses.append("status='active'")
    if scope is not None:
        clauses.append("scope=?")
        params.append(scope)
    if subject_id is not None:
        clauses.append("subject_id=?")
        params.append(subject_id)
    if person_id is not None:
        clauses.append("person_id=?")
        params.append(person_id)
    if category is not None:
        clauses.append("category=?")
        params.append(category)
    where = ("WHERE " + " AND ".join(clauses)) if clauses else ""
    rows = conn.execute(
        f"SELECT * FROM yy_person_impressions {where} ORDER BY updated_at DESC, id DESC LIMIT ?",
        (*params, max(1, min(100, int(limit)))),
    ).fetchall()
    items: list[dict] = []
    for row in rows:
        item = dict(row)
        try:
            item["topics"] = tuple(json.loads(row["topics_json"] or "[]"))
        except ValueError:
            item["topics"] = ()
        try:
            raw_sources = tuple(json.loads(row["source_evidence_ids_json"] or "[]"))
        except ValueError:
            raw_sources = ()
        if row["status"] == "active" and raw_sources:
            placeholders = ",".join("?" for _ in raw_sources)
            active_count = conn.execute(
                f"SELECT COUNT(*) FROM yy_evidence WHERE id IN ({placeholders}) AND status='active'",
                raw_sources,
            ).fetchone()[0]
            if active_count != len(set(raw_sources)):
                continue
        item["source_evidence_ids"] = raw_sources
        item["tentative"] = bool(row["tentative"])
        items.append(item)
    return items
