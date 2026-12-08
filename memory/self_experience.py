"""Yingying's generalized cross-scene self-experience with root-evidence cascade invalidation."""

from __future__ import annotations

import re

from ..contracts import EvidenceRef, ScopeKey
from ..store import StoreError

_ACCOUNT_OR_ID_RE = re.compile(r"(?:\b\d{5,13}\b|qq:[a-z0-9:_-]+)", re.IGNORECASE)
_PRIVATE_MARKER_RE = re.compile(r"私聊|秘密|密码|手机号|住址|身份证|银行卡|别(?:到处|在群里)?[说传提讲]|不要(?:外传|告诉|记)|仅限|保密|隐私|只(?:留在|在这里|告诉你)")
_INSIGHT_RE = re.compile(r"^我(?:后来|慢慢|现在|也|有时|越来越)?(?:发现|觉得|意识到|体会到|学到|更愿意|倾向|常会|会先|想先)")
_SPECIFIC_DETAIL_RE = re.compile(r"\d|[「」『』“”《》]|https?://|这个人|那个人|群友|(?:某|别的?|那个|之前的|原来的)群|(?:昨天|今天|上次|那天|昨晚)|听谁说", re.IGNORECASE)
_TOPIC_TERMS = re.compile(r"[\u3400-\u9fff]+|[a-z0-9]{3,}", re.IGNORECASE)
_TOPIC_STOP = frozenset({"我们", "你们", "大家", "觉得", "后来", "可以", "这个", "那个", "什么", "怎么", "时候", "自己", "还是", "一下"})


def is_portable_insight(text: str, *, topic: str = "") -> bool:
    return bool(
        _INSIGHT_RE.match(text)
        and not _SPECIFIC_DETAIL_RE.search(text)
        and not validate_self_experience_text(text)
        and not _PRIVATE_MARKER_RE.search(topic)
    )


def has_private_source(text: str) -> bool:
    return bool(_PRIVATE_MARKER_RE.search(text))


def _topic_terms(text: str) -> set[str]:
    terms = set()
    for word in _TOPIC_TERMS.findall(text.casefold()):
        if word.isascii():
            terms.add(word)
        else:
            terms.update(word[i:i + 2] for i in range(len(word) - 1))
    return terms - _TOPIC_STOP


def validate_self_experience_text(
    text: str,
    *,
    forbidden_tokens: set[str] | frozenset[str] = frozenset(),
) -> str | None:
    """Reject third-party account IDs, mentions, names, and private markers."""
    cleaned = re.sub(r"\s+", " ", str(text or "")).strip()
    if len(cleaned) < 8 or len(cleaned) > 120:
        return "SELF_EXPERIENCE_LENGTH"
    if _ACCOUNT_OR_ID_RE.search(cleaned) or "@" in cleaned:
        return "SELF_EXPERIENCE_IDENTITY_LEAK"
    if _PRIVATE_MARKER_RE.search(cleaned):
        return "SELF_EXPERIENCE_PRIVATE_CONTENT"
    lowered = cleaned.casefold()
    for token in forbidden_tokens:
        norm = str(token or "").strip()
        if len(norm) >= 2 and norm.casefold() in lowered:
            return "SELF_EXPERIENCE_PARTICIPANT_LEAK"
    return None


def self_experience_roots(conn, refs) -> dict[str, int]:
    """Validate self-experience revisions and all active non-reset backing evidence roots."""
    if not refs:
        return {}
    if not conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name='yy_self_experiences'"
    ).fetchone():
        raise StoreError("STALE_CONTEXT")
    cutoff_row = conn.execute("SELECT cutoff_seq FROM yy_memory_reset WHERE id=1").fetchone()
    cutoff_seq = cutoff_row[0] if cutoff_row else 0
    roots: dict[str, int] = {}
    for ref in refs:
        row = conn.execute(
            "SELECT id, revision, status FROM yy_self_experiences WHERE id=?",
            (ref.id,),
        ).fetchone()
        if row is None or row["status"] != "active" or row["revision"] != ref.revision:
            raise StoreError("STALE_CONTEXT")
        deps = conn.execute(
            "SELECT d.evidence_id, d.evidence_revision, e.revision, e.status, e.ingest_seq, w.evidence_id AS fiction "
            "FROM yy_self_experience_deps d "
            "LEFT JOIN yy_evidence e ON e.id=d.evidence_id "
            "LEFT JOIN yy_work_versions w ON w.evidence_id=e.id "
            "WHERE d.experience_id=?",
            (ref.id,),
        ).fetchall()
        if not deps:
            raise StoreError("STALE_CONTEXT")
        for dep in deps:
            if (
                dep["status"] != "active"
                or dep["fiction"] is not None
                or dep["revision"] != dep["evidence_revision"]
                or dep["ingest_seq"] <= cutoff_seq
            ):
                raise StoreError("STALE_CONTEXT")
            roots[dep["evidence_id"]] = dep["revision"]
    return roots


def validate_self_experiences(conn, refs, *, scope: str) -> None:
    """Validate the derived material; its roots never grant access to raw evidence."""
    for ref in refs or ():
        try:
            self_experience_roots(conn, (ref,))
        except StoreError as error:
            raise StoreError("SELF_EXPERIENCE_STALE") from error
        row = conn.execute(
            "SELECT scope,cross_scope,topic_key,text FROM yy_self_experiences WHERE id=?", (ref.id,)
        ).fetchone()
        if row["scope"] != scope and not (
            row["cross_scope"]
            and ScopeKey.parse(row["scope"]).conversation_type == "group"
            and ScopeKey.parse(scope).conversation_type == "group"
            and is_portable_insight(row["text"], topic=row["topic_key"])
        ):
            raise StoreError("SELF_EXPERIENCE_STALE")


def validate_speech_self_experiences(conn, speech) -> None:
    refs = tuple(
        EvidenceRef(id=row[0], revision=row[1])
        for row in conn.execute(
            "SELECT experience_id,experience_revision FROM yy_speech_self_experiences WHERE speech_id=?",
            (speech["id"],),
        )
    )
    validate_self_experiences(conn, refs, scope=speech["scope"])


SELF_EXPERIENCE_HEADING = "盈盈自己的近期感悟（可以用来理解话题，也可以在相关时说自己的看法）：\n"


def without_stale_self_experiences(conn, request, *, count_tokens):
    """Rebuild an unsent request with only its still-eligible optional insights."""
    packet = request.packet
    refs = packet.self_experience_refs or ()
    indices = set()
    retained = []
    for index, ref in enumerate(refs):
        try:
            validate_self_experiences(conn, (ref,), scope=packet.scope)
        except StoreError:
            continue
        indices.add(index)
        retained.append(ref)
    if len(retained) == len(refs):
        return None
    messages = []
    for message in packet.messages:
        content = message.get("content")
        if message["role"] == "user" and isinstance(content, str) and content.startswith(SELF_EXPERIENCE_HEADING):
            lines = content[len(SELF_EXPERIENCE_HEADING):].splitlines()
            if len(lines) != len(refs):
                raise StoreError("STALE_CONTEXT")
            if retained:
                messages.append({**message, "content": SELF_EXPERIENCE_HEADING + "\n".join(
                    line for index, line in enumerate(lines) if index in indices
                )})
        else:
            messages.append(message)
    import json

    estimate = count_tokens(json.dumps([messages, packet.tools], ensure_ascii=False)) + 64
    return request.model_copy(update={
        "command_id": request.command_id + ":experience-refresh",
        "packet": packet.model_copy(update={
            "messages": tuple(messages),
            "self_experience_refs": tuple(retained) or None,
            "token_estimate": estimate,
            "token_breakdown": {**packet.token_breakdown, "total": estimate},
        }),
    })


def active_self_experiences(conn, *, scope: str, topic: str, limit: int = 4) -> list[dict]:
    if not conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name='yy_model_self_experiences'"
    ).fetchone():
        return []
    terms = _topic_terms(topic)
    group = ScopeKey.parse(scope).conversation_type == "group"
    rows = conn.execute(
        "SELECT id,revision,scope,topic_key,text FROM yy_self_experiences WHERE status='active' "
        "AND (scope=? OR (cross_scope=1 AND ?)) ORDER BY updated_at DESC,id DESC",
        (scope, group),
    )
    ranked = []
    for row in rows:
        relevance = len(terms & _topic_terms(row["topic_key"] + " " + row["text"]))
        if row["scope"] != scope and relevance == 0:
            continue
        ranked.append((relevance, row))
    valid = []
    for _, row in sorted(ranked, key=lambda item: item[0], reverse=True):
        ref = EvidenceRef(id=row["id"], revision=row["revision"])
        try:
            validate_self_experiences(conn, (ref,), scope=scope)
        except StoreError:
            continue
        valid.append({"text": row["text"], "ref": ref})
        if len(valid) >= limit:
            break
    return valid


def invalidate_self_experiences_for_evidence(
    conn, evidence_ids, *, now: int, status: str = "stale"
) -> int:
    """Cascade tombstone or reset onto derived self-experiences and dependent speeches."""
    ids = tuple(dict.fromkeys(eid for eid in evidence_ids if eid))
    if not ids:
        return 0
    if not conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name='yy_self_experiences'"
    ).fetchone():
        return 0
    placeholders = ",".join("?" for _ in ids)
    affected = [
        row[0]
        for row in conn.execute(
            "SELECT DISTINCT e.id FROM yy_self_experiences e "
            "JOIN yy_self_experience_deps d ON d.experience_id=e.id "
            f"WHERE d.evidence_id IN ({placeholders})",
            ids,
        ).fetchall()
    ]
    if not affected:
        return 0
    exp_ph = ",".join("?" for _ in affected)
    conn.execute(
        f"UPDATE yy_self_experiences SET status=?, text='', revision=revision+1, updated_at=? "
        f"WHERE id IN ({exp_ph}) AND text!=''",
        (status, now, *affected),
    )
    if conn.execute(
        "SELECT 1 FROM sqlite_master WHERE name='yy_model_self_experiences'"
    ).fetchone():
        model_links = f"SELECT call_id FROM yy_model_self_experiences WHERE experience_id IN ({exp_ph})"
        conn.execute(
            f"UPDATE yy_model_calls SET result_json=NULL,result_redacted=1,revision=revision+1,updated_at=? "
            f"WHERE id IN ({model_links}) AND result_redacted=0",
            (now, *affected),
        )
        conn.execute(
            "UPDATE yy_run_requests SET request_json='',status='redacted' "
            "WHERE status='active' AND job_id IN (SELECT root_task_id FROM yy_model_calls "
            f"WHERE id IN ({model_links})) AND EXISTS (SELECT 1 FROM "
            "json_each(yy_run_requests.request_json,'$.packet.self_experience_refs') x "
            f"WHERE json_extract(x.value,'$.id') IN ({exp_ph}))",
            (*affected, *affected),
        )
    if conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name='yy_speech_self_experiences'"
    ).fetchone():
        conn.execute(
            f"UPDATE yy_outbox SET state='dead', revision=revision+1, updated_at=? "
            f"WHERE kind='speech' AND state='prepared' AND payload_ref IN "
            f"(SELECT speech_id FROM yy_speech_self_experiences WHERE experience_id IN ({exp_ph}))",
            (now, *affected),
        )
        conn.execute(
            f"UPDATE yy_speeches SET state='stale', revision=revision+1, updated_at=? "
            f"WHERE state='queued' AND id IN "
            f"(SELECT speech_id FROM yy_speech_self_experiences WHERE experience_id IN ({exp_ph})) "
            f"AND NOT EXISTS (SELECT 1 FROM yy_outbox o WHERE o.payload_ref=yy_speeches.id AND o.state='claimed')",
            (now, *affected),
        )
    return len(affected)
