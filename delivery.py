"""Durable segmented sending with conservative submitted/confirmed semantics."""

import hashlib
import json
from collections.abc import Callable
from typing import Literal
from uuid import NAMESPACE_URL, uuid4, uuid5

from pydantic import Field, StrictInt, StrictStr, field_validator

from .attention import Attention
from .commitments import Commitments
from .contracts import (
    Actor,
    EvidenceRef,
    InputEvent,
    ScopeKey,
    SharedMemoryRef,
    StrictContract,
)
from .memory.links import link_evidence
from .scheduler import Scheduler
from .store import Repository, StoreError


LOCAL_SUBMISSION_MARKER = "[本地发送记录：仅提交，未确认送达，不可声称用户已收到]"
PROACTIVE_BREAKER_THRESHOLD = 3
PROACTIVE_BREAKER_BASE_MS = 5 * 60 * 1000
PROACTIVE_BREAKER_MAX_MS = 24 * 60 * 60 * 1000
PROACTIVE_REJECTION_CODES = frozenset(
    {
        "PERMISSION_DENIED",
        "RATE_LIMITED",
        "FORBIDDEN",
        "PROACTIVE_REJECTED",
        "PROACTIVE_NOT_APPLIED",
        "SEND_REJECTED",
        "MUTED",
        "BANNED",
        "NOT_ALLOWED",
        "CHANNEL_REJECTED",
        "403",
        "429",
    }
)


def classify_proactive_rejection(error_or_reason) -> str | None:
    """Normalize a transport exception or rejection code into an upper-case reason code, or None."""
    if error_or_reason is None:
        return None
    if isinstance(error_or_reason, StoreError):
        code = (error_or_reason.code or "").strip().upper()
        if code in PROACTIVE_REJECTION_CODES:
            return code
    raw = str(error_or_reason).strip()
    if not raw:
        return None
    upper = raw.upper()
    if upper in PROACTIVE_REJECTION_CODES:
        return upper
    lower = raw.lower()
    if any(tok in lower for tok in ("permission", "forbidden", "not_allowed", "403", "无权限", "禁言")):
        return "PERMISSION_DENIED"
    if any(tok in lower for tok in ("rate_limit", "rate limit", "too many requests", "429", "限流")):
        return "RATE_LIMITED"
    if any(tok in lower for tok in ("muted", "banned")):
        return "MUTED"
    if any(tok in lower for tok in ("not_applied", "rejected", "proactive_rejected", "拒收")):
        return "PROACTIVE_REJECTED"
    return None


def strip_local_submission_marker(text: str) -> str:
    """Remove the legacy internal marker from generated and replayed chat text."""
    if LOCAL_SUBMISSION_MARKER not in text:
        return text
    return text.replace(LOCAL_SUBMISSION_MARKER + "\r\n", "").replace(
        LOCAL_SUBMISSION_MARKER + "\n", ""
    ).replace(LOCAL_SUBMISSION_MARKER, "").strip()


class SpeechRequest(StrictContract):
    command_id: StrictStr
    expected_revision: StrictInt = Field(default=0, ge=0, le=0)
    scope: StrictStr
    cause_id: StrictStr
    purpose: Literal["direct", "proactive", "service_notification"]
    text: StrictStr = Field(min_length=1, max_length=8192)
    segments: tuple[StrictStr, ...] | None = Field(
        default=None, exclude_if=lambda value: value is None
    )
    expected_conversation_revision: StrictInt = Field(ge=0)
    expires_at: StrictInt
    evidence_refs: tuple[EvidenceRef, ...] = Field(default=(), max_length=256)
    shared_memory: tuple[SharedMemoryRef, ...] | None = Field(
        default=None, exclude_if=lambda value: value is None
    )
    reflection_refs: tuple[EvidenceRef, ...] | None = Field(
        default=None, exclude_if=lambda value: value is None
    )
    history_reflection_refs: tuple[EvidenceRef, ...] | None = Field(
        default=None, exclude_if=lambda value: value is None
    )
    preference_refs: tuple[EvidenceRef, ...] | None = Field(
        default=None, exclude_if=lambda value: value is None
    )
    self_experience_refs: tuple[EvidenceRef, ...] | None = Field(
        default=None, exclude_if=lambda value: value is None
    )
    kb_token: StrictStr | None = Field(default=None, max_length=256)
    identity_account: StrictStr | None = None
    identity_revision: StrictInt | None = None
    identity_person: StrictStr | None = None


class Receipt(StrictContract):
    command_id: StrictStr
    attempt_id: StrictStr
    scope: StrictStr
    kind: Literal["submitted", "confirmed", "read", "unknown", "not_applied"]
    occurred_at: StrictInt
    platform_message_id: StrictStr | None = None
    extra_platform_message_ids: tuple[StrictStr, ...] = Field(
        default=(), exclude_if=lambda value: not value
    )

    @field_validator("extra_platform_message_ids", mode="before")
    @classmethod
    def _coerce_extra_platform_message_ids(cls, value):
        if isinstance(value, list):
            return tuple(value)
        return value


class Delivery:
    """Own speech outbox and receipts; transports never choose their own scope.

    Args:
        repository: Unified state.
        clock: Injected UTC clock.
        scheduler: Fenced resources.
        ingress: Evidence archival service for receipt backfill.
        payloads: Protected evidence body store.
        segment_size: Explicit adapter message-size bound.
    """

    def __init__(
        self,
        repository: Repository,
        clock: Callable[[], int],
        scheduler: Scheduler,
        ingress,
        payloads,
        *,
        segment_size: int = 1000,
    ):
        if type(segment_size) is not int or not 1 <= segment_size <= 4096:
            raise StoreError("INVALID_INPUT")
        self.repository, self.clock, self.scheduler = repository, clock, scheduler
        self.ingress, self.payloads, self.segment_size = ingress, payloads, segment_size
        self.attention = Attention(repository, clock)
        self.notifications = None
        self.proactive_breaker_enabled = False

    def set_proactive_breaker_enabled(self, enabled: bool) -> None:
        """Enable or disable the proactive rejection circuit breaker across Delivery and Attention."""
        flag = bool(enabled)
        self.proactive_breaker_enabled = flag
        self.attention.proactive_breaker_enabled = flag

    @staticmethod
    def _has_breaker_table(conn) -> bool:
        return bool(
            conn.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='yy_proactive_circuit_breakers'"
            ).fetchone()
        )

    def get_proactive_breaker(self, scope: str, *, conn=None) -> dict | None:
        """Read current proactive circuit breaker state for one scope, if present."""
        if conn is None:
            self.repository.require_ready()
            conn = self.repository.connection
        if not self._has_breaker_table(conn):
            return None
        row = conn.execute(
            "SELECT * FROM yy_proactive_circuit_breakers WHERE scope=?",
            (scope,),
        ).fetchone()
        if row is None:
            return None
        return dict(row)

    def is_proactive_circuit_open(self, scope: str, *, conn=None) -> bool:
        """Return True when the scope is currently suspended by proactive rejection backoff."""
        row = self.get_proactive_breaker(scope, conn=conn)
        return bool(row is not None and int(row["suspended_until"]) > self.clock())

    def record_proactive_outcome(
        self,
        scope: str,
        *,
        succeeded: bool,
        reason: str = "",
        threshold: int = PROACTIVE_BREAKER_THRESHOLD,
        base_ms: int = PROACTIVE_BREAKER_BASE_MS,
        max_ms: int = PROACTIVE_BREAKER_MAX_MS,
        conn=None,
    ) -> dict:
        """Update consecutive rejection count, trip exponential backoff on threshold, or reset on success."""
        if conn is None:
            self.repository.require_ready()
            with self.repository.transaction() as tx:
                return self.record_proactive_outcome(
                    scope,
                    succeeded=succeeded,
                    reason=reason,
                    threshold=threshold,
                    base_ms=base_ms,
                    max_ms=max_ms,
                    conn=tx,
                )
        if not self._has_breaker_table(conn):
            return {}
        now = self.clock()
        existing = conn.execute(
            "SELECT * FROM yy_proactive_circuit_breakers WHERE scope=?",
            (scope,),
        ).fetchone()
        if succeeded:
            conn.execute(
                "INSERT INTO yy_proactive_circuit_breakers(scope,consecutive_rejections,trip_count,suspended_until,last_reason,last_rejected_at,last_succeeded_at,updated_at) "
                "VALUES(?,0,0,0,'',NULL,?,?) "
                "ON CONFLICT(scope) DO UPDATE SET "
                "consecutive_rejections=0,trip_count=0,suspended_until=0,last_reason='',"
                "last_succeeded_at=excluded.last_succeeded_at,updated_at=excluded.updated_at",
                (scope, now, now),
            )
            return {
                "scope": scope,
                "consecutive_rejections": 0,
                "trip_count": 0,
                "suspended_until": 0,
                "tripped": False,
                "last_reason": "",
            }
        prev_rejections = int(existing["consecutive_rejections"]) if existing else 0
        prev_trips = int(existing["trip_count"]) if existing else 0
        prev_suspended = int(existing["suspended_until"]) if existing else 0
        new_rejections = prev_rejections + 1
        clean_reason = (reason or "PROACTIVE_REJECTED").strip()[:120]
        new_trips = prev_trips
        new_suspended = prev_suspended
        tripped = False
        if new_rejections >= max(1, int(threshold)):
            new_trips = prev_trips + 1
            backoff_ms = min(int(max_ms), int(base_ms) * (2 ** (new_trips - 1)))
            new_suspended = now + backoff_ms
            tripped = True
        conn.execute(
            "INSERT INTO yy_proactive_circuit_breakers(scope,consecutive_rejections,trip_count,suspended_until,last_reason,last_rejected_at,last_succeeded_at,updated_at) "
            "VALUES(?,?,?,?,?,?,?,?) "
            "ON CONFLICT(scope) DO UPDATE SET "
            "consecutive_rejections=excluded.consecutive_rejections,"
            "trip_count=excluded.trip_count,"
            "suspended_until=excluded.suspended_until,"
            "last_reason=excluded.last_reason,"
            "last_rejected_at=excluded.last_rejected_at,"
            "updated_at=excluded.updated_at",
            (
                scope,
                new_rejections,
                new_trips,
                new_suspended,
                clean_reason,
                now,
                existing["last_succeeded_at"] if existing else None,
                now,
            ),
        )
        if tripped:
            conn.execute(
                "INSERT INTO yy_audit VALUES(?,?,?,?,?,?,?,?,?,?)",
                (
                    str(uuid4()),
                    f"proactive-cb:{scope}:{now}:{new_trips}",
                    "scope",
                    scope,
                    "active",
                    "suspended",
                    "PROACTIVE_CIRCUIT_OPEN",
                    "core",
                    now,
                    clean_reason,
                ),
            )
        return {
            "scope": scope,
            "consecutive_rejections": new_rejections,
            "trip_count": new_trips,
            "suspended_until": new_suspended,
            "tripped": tripped,
            "last_reason": clean_reason,
        }

    def _proactive_context_current(self, conn, scope, cause_id, expected_revision) -> bool:
        current = conn.execute(
            "SELECT revision FROM yy_conversations WHERE scope=?", (scope,)
        ).fetchone()
        delta = (current[0] if current else 0) - expected_revision
        if delta == 0:
            return True
        if delta < 0 or ScopeKey.parse(scope).conversation_type != "group":
            return False
        # Each archived message increments the conversation revision once. Only ordinary
        # group turns may keep their frozen context across later non-directed messages.
        ordinary_turn = conn.execute(
            "SELECT 1 FROM yy_jobs j JOIN yy_input_routes r ON r.evidence_id=j.payload_ref "
            "JOIN yy_evidence e ON e.id=j.payload_ref AND e.scope=j.scope "
            "WHERE j.scope=? AND j.dedup_key=? AND j.kind='proactive' AND r.directed=0 "
            "AND e.kind='message' AND (j.dedup_key='ingress:'||j.payload_ref "
            "OR j.dedup_key='continuation:'||j.payload_ref "
            "OR EXISTS (SELECT 1 FROM yy_group_waits w WHERE w.reeval_job_id=j.id "
            "AND w.scope=j.scope AND w.anchor_evidence_id=j.payload_ref))",
            (scope, cause_id),
        ).fetchone()
        if ordinary_turn is None:
            return False
        count, ordinary = conn.execute(
            "SELECT COUNT(*),COALESCE(SUM(directed=0),0) FROM ("
            "SELECT r.directed FROM yy_evidence e LEFT JOIN yy_input_routes r ON r.evidence_id=e.id "
            "WHERE e.scope=? AND e.kind='message' ORDER BY e.ingest_seq DESC LIMIT ?)",
            (scope, delta),
        ).fetchone()
        return count == ordinary == delta

    def enqueue(
        self,
        request: SpeechRequest,
        *,
        _notification_id=None,
        _social_share=None,
        _bilibili_task=None,
        _interest_help=None,
        _person_verification=None,
    ) -> dict:
        """Register a speech and one outbox item per segment before any send.

        Args:
            request: Application-owned scope and pinned source/context revisions.

        Returns:
            Persisted queued or stale speech; no transport is invoked.
        """
        self.repository.require_ready()
        ScopeKey.parse(request.scope)
        if request.segments is not None:
            if (
                not request.segments
                or len(request.segments) > 32
                or any(
                    not seg or len(seg) > self.segment_size for seg in request.segments
                )
            ):
                raise StoreError("INVALID_INPUT")
            parts = list(request.segments)
        else:
            parts = [
                request.text[n : n + self.segment_size]
                for n in range(0, len(request.text), self.segment_size)
            ]
        if len(parts) > 32:
            raise StoreError("INVALID_INPUT")

        def apply(conn):
            from .memory.audience import validate_shared_evidence

            shared_roots = {}
            from .memory.reflection import reflection_roots

            reflection = reflection_roots(
                conn, request.reflection_refs, now=self.clock()
            )
            reflection.update(
                reflection_roots(
                    conn,
                    request.history_reflection_refs,
                    now=self.clock(),
                    historical=True,
                )
            )
            if not set(reflection).issubset({ref.id for ref in request.evidence_refs}):
                raise StoreError("STALE_CONTEXT")
            shared_roots.update(reflection)
            if request.preference_refs:
                from .autonomous_interest import current_cutoff_seq, validate_preference_refs

                validate_preference_refs(
                    conn,
                    scope=request.scope,
                    preference_refs=request.preference_refs,
                    cutoff=current_cutoff_seq(conn),
                    payloads=self.payloads,
                )
            if request.self_experience_refs:
                from .memory.self_experience import validate_self_experiences

                validate_self_experiences(conn, request.self_experience_refs, scope=request.scope)
            if request.shared_memory:
                if any(
                    g.target_account_id != request.identity_account
                    or g.target_account_revision != request.identity_revision
                    or g.person_id != request.identity_person
                    for g in request.shared_memory
                ):
                    raise StoreError("MEMORY_AUDIENCE_STALE")
                target = conn.execute(
                    "SELECT actor_id FROM yy_evidence WHERE id=? AND scope=? AND status='active'",
                    (request.shared_memory[0].target_evidence_id, request.scope),
                ).fetchone()
                if target is None:
                    raise StoreError("MEMORY_AUDIENCE_STALE")
                shared_roots.update(
                    validate_shared_evidence(
                        conn,
                        request.shared_memory,
                        request.evidence_refs,
                        scope=request.scope,
                        actor_id=target[0],
                    )
                )
            if _notification_id is not None:
                alert = conn.execute(
                    "SELECT * FROM yy_core_alerts WHERE id=? AND scope=? AND active=1",
                    (_notification_id, request.scope),
                ).fetchone()
                if (
                    alert is None
                    or request.purpose != "service_notification"
                    or request.cause_id != "core-alert:" + _notification_id
                ):
                    raise StoreError("UNTRUSTED_CORE_ALERT")
            if _social_share is not None:
                from .social import share_result

                job_id, result_revision = _social_share
                source = share_result(conn, job_id)
                if (
                    source is None
                    or source["revision"] != result_revision
                    or request.purpose != "proactive"
                    or request.cause_id != "social-share:" + job_id
                    or len(request.evidence_refs) != 1
                    or len(parts) != 1
                ):
                    raise StoreError("SOCIAL_STALE")
            if _bilibili_task is not None:
                visit = conn.execute(
                    "SELECT v.source_evidence_id,v.source_revision,t.scope FROM yy_bilibili_visits v "
                    "JOIN yy_tasks t ON t.id=v.task_id WHERE v.task_id=? AND t.source_invalidated=0",
                    (_bilibili_task,),
                ).fetchone()
                if (
                    visit is None
                    or request.scope != visit["scope"]
                    or request.purpose != "proactive"
                    or request.cause_id != "bilibili-comment:" + _bilibili_task
                    or not any(
                        (ref.id, ref.revision)
                        == (visit["source_evidence_id"], visit["source_revision"])
                        for ref in request.evidence_refs
                    )
                    or len(parts) != 1
                ):
                    raise StoreError("BILIBILI_TARGET_UNAVAILABLE")
            if _interest_help is not None:
                help_id, help_revision = _interest_help
                help_row = conn.execute(
                    "SELECT h.id,h.revision,h.target_scope,h.state,d.source_invalidated "
                    "FROM yy_interest_help_requests h JOIN yy_desires d ON d.id=h.desire_id "
                    "WHERE h.id=?",
                    (help_id,),
                ).fetchone()
                if (
                    help_row is None
                    or help_row["revision"] != help_revision
                    or help_row["target_scope"] != request.scope
                    or help_row["state"] != "pending_send"
                    or help_row["source_invalidated"]
                    or request.purpose != "proactive"
                    or request.cause_id != "interest-help:" + help_id
                ):
                    raise StoreError("INTEREST_HELP_STALE")
            if _person_verification is not None:
                (outreach_id,) = _person_verification
                outreach_row = (
                    conn.execute(
                        "SELECT o.id, o.candidate_id, o.candidate_revision, o.recipient_scope, "
                        "o.status, c.status AS cand_status, c.revision AS cand_revision "
                        "FROM yy_person_verification_outreach o "
                        "JOIN yy_person_link_candidates c ON c.id=o.candidate_id "
                        "WHERE o.id=?",
                        (outreach_id,),
                    ).fetchone()
                    if conn.execute(
                        "SELECT 1 FROM sqlite_master WHERE name='yy_person_verification_outreach'"
                    ).fetchone()
                    else None
                )
                if (
                    outreach_row is None
                    or outreach_row["recipient_scope"] != request.scope
                    or outreach_row["status"] != "queued"
                    or outreach_row["cand_status"] != "pending"
                    or int(outreach_row["cand_revision"]) != int(outreach_row["candidate_revision"])
                    or request.purpose != "proactive"
                    or request.cause_id != "person-verify:" + outreach_id
                ):
                    raise StoreError("PERSON_VERIFICATION_STALE")
            previous = conn.execute(
                "SELECT id FROM yy_speeches WHERE scope=? AND cause_id=? AND purpose=?",
                (request.scope, request.cause_id, request.purpose),
            ).fetchone()
            if previous:
                if (
                    _notification_id is not None
                    and alert["speech_id"] != previous["id"]
                ):
                    raise StoreError("IDEMPOTENCY_CONFLICT")
                return {"id": previous["id"], "duplicate": True}
            stale = self.clock() >= request.expires_at or (
                request.purpose == "proactive"
                and not self._proactive_context_current(
                    conn, request.scope, request.cause_id, request.expected_conversation_revision
                )
            )
            for ref in request.evidence_refs:
                if not conn.execute(
                    "SELECT 1 FROM yy_evidence WHERE id=? AND (scope=? OR id=?) AND revision=? AND status='active'",
                    (
                        ref.id,
                        request.scope,
                        ref.id if ref.id in shared_roots else "",
                        ref.revision,
                    ),
                ).fetchone():
                    raise StoreError("STALE_CONTEXT")
            if request.kb_token is not None:
                gate = conn.execute(
                    "SELECT g.scope,g.enabled,g.batch_id,g.revision AS gr,g.spec_digest,s.revision AS sr,s.active_batch_id FROM yy_fixed_kb_gate g JOIN yy_kb_state s ON s.id='knowledge' WHERE g.id='knowledge'"
                ).fetchone()
                if (
                    gate is None
                    or not gate["enabled"]
                    or gate["scope"] != request.scope
                    or gate["batch_id"] != gate["active_batch_id"]
                    or request.kb_token
                    != f"fixed:{gate['batch_id']}:{gate['sr']}:{gate['gr']}:{gate['spec_digest']}"
                ):
                    raise StoreError("KB_STALE_SNAPSHOT")
            if request.identity_account is not None:
                account = conn.execute(
                    "SELECT revision,person_id FROM yy_person_accounts WHERE id=?",
                    (request.identity_account,),
                ).fetchone()
                if (
                    account is None
                    or account["revision"] != request.identity_revision
                    or account["person_id"] != request.identity_person
                ):
                    raise StoreError("IDENTITY_STALE")
            elif (
                request.identity_revision is not None
                or request.identity_person is not None
            ):
                raise StoreError("UNTRUSTED_IDENTITY")
            identity, now = str(uuid4()), self.clock()
            conn.execute(
                "INSERT INTO yy_speeches VALUES(?,1,?,?,?,?,?,?,?, ?,?,NULL,?,NULL)",
                (
                    identity,
                    now,
                    now,
                    request.scope,
                    request.cause_id,
                    request.purpose,
                    identity,
                    "stale" if stale else "queued",
                    request.expected_conversation_revision,
                    request.expires_at,
                    json.dumps([ref.model_dump() for ref in request.evidence_refs]),
                ),
            )
            if _social_share is not None:
                conn.execute(
                    "INSERT INTO yy_social_shares VALUES(?,?,?,?,?)",
                    (
                        identity,
                        job_id,
                        source["id"],
                        result_revision,
                        request.evidence_refs[0].id,
                    ),
                )
                conn.execute(
                    "UPDATE yy_task_candidates SET social_state='offered',social_next_at=NULL "
                    "WHERE task_id=? AND social_job_id=? AND social_state='queued'",
                    (source["task_id"], job_id),
                )
            if request.self_experience_refs and conn.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='yy_speech_self_experiences'"
            ).fetchone():
                for exp_ref in request.self_experience_refs:
                    conn.execute(
                        "INSERT OR IGNORE INTO yy_speech_self_experiences VALUES(?,?,?)",
                        (identity, exp_ref.id, exp_ref.revision),
                    )
            if _bilibili_task is not None:
                conn.execute(
                    "UPDATE yy_bilibili_visits SET speech_id=? WHERE task_id=?",
                    (identity, _bilibili_task),
                )
            if _interest_help is not None:
                help_id, _ = _interest_help
                conn.execute(
                    "UPDATE yy_interest_help_requests SET speech_id=?,state=?,revision=revision+1,updated_at=? WHERE id=?",
                    (
                        identity,
                        "deferred_for_next_chat" if stale else "submitted",
                        now,
                        help_id,
                    ),
                )
            if _person_verification is not None:
                (outreach_id,) = _person_verification
                conn.execute(
                    "UPDATE yy_person_verification_outreach SET speech_id=?,status=?,updated_at=? WHERE id=?",
                    (
                        identity,
                        "expired" if stale else "queued",
                        now,
                        outreach_id,
                    ),
                )
            if request.kb_token is not None:
                conn.execute(
                    "INSERT INTO yy_speech_kb_dependencies VALUES(?,?,?)",
                    (identity, request.scope, request.kb_token),
                )
            if request.identity_account is not None:
                conn.execute(
                    "INSERT INTO yy_m3x_speech_identity VALUES(?,?,?,?,?)",
                    (
                        identity,
                        request.scope,
                        request.identity_account,
                        request.identity_revision,
                        request.identity_person,
                    ),
                )
            for ref in request.evidence_refs:
                if ref.id in shared_roots:
                    continue
                link_evidence(
                    conn,
                    owner_kind="speech",
                    owner_id=identity,
                    evidence_id=ref.id,
                    relation="source",
                )
            for grant in request.shared_memory or ():
                conn.execute(
                    "INSERT INTO yy_speech_memory_grants VALUES(?,?,?)",
                    (identity, grant.claim_id, grant.model_dump_json()),
                )
            for ref in request.reflection_refs or ():
                conn.execute(
                    "INSERT OR IGNORE INTO yy_speech_reflections VALUES(?,?,?,0)",
                    (identity, ref.id, ref.revision),
                )
            for ref in request.history_reflection_refs or ():
                conn.execute(
                    "INSERT OR IGNORE INTO yy_speech_reflections VALUES(?,?,?,1)",
                    (identity, ref.id, ref.revision),
                )
            for ref in request.preference_refs or ():
                conn.execute(
                    "INSERT OR IGNORE INTO yy_speech_preferences VALUES(?,?,?)",
                    (identity, ref.id, ref.revision),
                )
            if _notification_id is not None:
                conn.execute(
                    "UPDATE yy_core_alerts SET speech_id=? WHERE id=? AND speech_id IS NULL",
                    (identity, _notification_id),
                )
            for number, text in enumerate(parts):
                conn.execute(
                    "INSERT INTO yy_speech_segments VALUES(?,?,?,'queued')",
                    (identity, number, text),
                )
                if not stale:
                    conn.execute(
                        "INSERT INTO yy_outbox VALUES(?,1,?,?,'speech',?,?,'prepared',0,?,NULL,NULL,0,?)",
                        (
                            str(uuid4()),
                            now,
                            now,
                            f"{identity}:{number}",
                            identity,
                            now,
                            number,
                        ),
                    )
            return {"id": identity, "duplicate": False}

        payload = request.model_dump(mode="json")
        if request.kb_token is None:
            payload.pop("kb_token")
        if request.identity_account is None:
            for key in ("identity_account", "identity_revision", "identity_person"):
                payload.pop(key)
        if _notification_id is not None:
            payload["_notification_id"] = _notification_id
        if _social_share is not None:
            payload["_social_share"] = _social_share
        if _bilibili_task is not None:
            payload["_bilibili_task"] = _bilibili_task
        if _interest_help is not None:
            payload["_interest_help"] = _interest_help
        if _person_verification is not None:
            payload["_person_verification"] = _person_verification
        return self.repository.command(request.command_id, payload, apply)

    def next_scope(self, *, speech_ids=None) -> dict | None:
        """Inspect eligible sending work before acquiring a conversation resource.

        Returns:
            Scope and purpose, or None. This does not claim or submit anything.
        """
        self.repository.require_ready()
        if speech_ids is not None and not speech_ids:
            return None
        allowed = json.dumps(sorted(speech_ids)) if speech_ids is not None else None
        row = self.repository.connection.execute(
            "SELECT s.id AS speech_id,s.scope,s.purpose FROM yy_outbox o JOIN yy_speeches s ON s.id=o.payload_ref WHERE o.kind='speech' AND o.state='prepared' AND o.next_run_at<=? AND (? IS NULL OR s.id IN (SELECT value FROM json_each(?))) AND s.state IN ('queued','submitted') AND NOT EXISTS(SELECT 1 FROM yy_bilibili_visits v WHERE v.speech_id=s.id) AND NOT EXISTS(SELECT 1 FROM yy_speech_segments p WHERE p.speech_id=s.id AND p.segment_no<o.segment_no AND p.state NOT IN ('confirmed','submitted')) ORDER BY CASE WHEN s.purpose='direct' THEN 0 WHEN EXISTS(SELECT 1 FROM yy_core_alerts n WHERE n.speech_id=s.id AND n.urgent=1) THEN 1 ELSE 2 END,o.created_at,o.id LIMIT 1",
            (self.clock(), allowed, allowed),
        ).fetchone()
        return dict(row) if row else None

    def claim(
        self,
        worker: str,
        *,
        ttl_ms: int = 30000,
        scope: str | None = None,
        speech_ids=None,
        platform_comment: bool = False,
    ) -> dict | None:
        """Claim a send once; expired claimed items require reconciliation.

        Args:
            worker: Unique executor identity.
            ttl_ms: Send lease duration.

        Returns:
            Outbox claim and registered attempt, or None.
        """
        self.repository.require_ready()
        if speech_ids is not None and not speech_ids:
            return None
        allowed = json.dumps(sorted(speech_ids)) if speech_ids is not None else None
        now = self.clock()
        with self.repository.transaction() as conn:
            row = conn.execute(
                "SELECT o.*,s.id AS speech_id,s.scope,s.purpose,s.expires_at,s.expected_context_revision,s.cause_id,g.text "
                "FROM yy_outbox o JOIN yy_speeches s ON s.id=o.payload_ref JOIN yy_speech_segments g ON g.speech_id=s.id AND g.segment_no=o.segment_no "
                "WHERE o.kind='speech' AND o.state='prepared' AND o.next_run_at<=? AND (? IS NULL OR s.scope=?) AND s.state IN ('queued','submitted') "
                "AND (? IS NULL OR s.id IN (SELECT value FROM json_each(?))) "
                "AND EXISTS(SELECT 1 FROM yy_bilibili_visits v WHERE v.speech_id=s.id)=? "
                "AND NOT EXISTS(SELECT 1 FROM yy_speech_segments p WHERE p.speech_id=s.id AND p.segment_no<o.segment_no AND p.state NOT IN ('confirmed','submitted')) "
                "ORDER BY CASE WHEN s.purpose='direct' THEN 0 WHEN EXISTS(SELECT 1 FROM yy_core_alerts n WHERE n.speech_id=s.id AND n.urgent=1) THEN 1 ELSE 2 END,o.created_at,o.id LIMIT 1",
                (now, scope, scope, allowed, allowed, int(platform_comment)),
            ).fetchone()
            if row is None:
                return None
            identity = row["speech_id"]
            if row["expires_at"] <= now or (
                row["purpose"] == "proactive"
                and not self._proactive_context_current(
                    conn, row["scope"], row["cause_id"], row["expected_context_revision"]
                )
            ):
                conn.execute(
                    "UPDATE yy_speeches SET state=CASE WHEN state='queued' THEN 'stale' ELSE 'uncertain' END,revision=revision+1,updated_at=? WHERE id=?",
                    (now, identity),
                )
                conn.execute(
                    "UPDATE yy_outbox SET state='dead',revision=revision+1,updated_at=? WHERE kind='speech' AND payload_ref=? AND state='prepared'",
                    (now, identity),
                )
                if conn.execute(
                    "SELECT 1 FROM sqlite_master WHERE name='yy_interest_help_requests'"
                ).fetchone():
                    conn.execute(
                        "UPDATE yy_interest_help_requests SET state='deferred_for_next_chat',speech_id=NULL,revision=revision+1,updated_at=? WHERE speech_id=? AND state='submitted'",
                        (now, identity),
                    )
                if conn.execute(
                    "SELECT 1 FROM sqlite_master WHERE name='yy_person_verification_outreach'"
                ).fetchone():
                    conn.execute(
                        "UPDATE yy_person_verification_outreach SET status='expired',updated_at=? WHERE speech_id=?",
                        (now, identity),
                    )
                return None
            alert = conn.execute(
                "SELECT urgent FROM yy_core_alerts WHERE speech_id=?", (identity,)
            ).fetchone()
            reason = (
                self.notifications.check(conn, identity)
                if alert and self.notifications is not None
                else "CORE_ALERT_UNBOUND"
                if alert
                else None
            )
            if (
                reason is None
                and not platform_comment
                and not (alert and alert["urgent"])
            ):
                reason = self.attention.admit(
                    conn, speech_id=identity, scope=row["scope"], purpose=row["purpose"]
                )
            if reason:
                if reason in {"SERVICE_RATE_LIMIT", "URGENT_RATE_LIMIT"}:
                    conn.execute(
                        "UPDATE yy_outbox SET next_run_at=?,revision=revision+1,updated_at=? WHERE kind='speech' AND payload_ref=? AND state='prepared'",
                        (now + 60000, now, identity),
                    )
                    conn.execute(
                        "INSERT INTO yy_audit VALUES(?,?,?,?,?,?,?,?,?,?)",
                        (
                            str(uuid4()),
                            "attention:" + identity,
                            "speech",
                            identity,
                            "queued",
                            "queued",
                            reason,
                            "core",
                            now,
                            "",
                        ),
                    )
                    return None
                conn.execute(
                    "UPDATE yy_speeches SET state=CASE WHEN state='queued' THEN 'failed' ELSE 'uncertain' END,revision=revision+1,updated_at=? WHERE id=?",
                    (now, identity),
                )
                conn.execute(
                    "UPDATE yy_outbox SET state='dead',revision=revision+1,updated_at=? WHERE kind='speech' AND payload_ref=? AND state='prepared'",
                    (now, identity),
                )
                if conn.execute(
                    "SELECT 1 FROM sqlite_master WHERE name='yy_interest_help_requests'"
                ).fetchone():
                    conn.execute(
                        "UPDATE yy_interest_help_requests SET state='deferred_for_next_chat',speech_id=NULL,revision=revision+1,updated_at=? WHERE speech_id=? AND state='submitted'",
                        (now, identity),
                    )
                if conn.execute(
                    "SELECT 1 FROM sqlite_master WHERE name='yy_person_verification_outreach'"
                ).fetchone():
                    conn.execute(
                        "UPDATE yy_person_verification_outreach SET status='failed',updated_at=? WHERE speech_id=?",
                        (now, identity),
                    )
                conn.execute(
                    "INSERT INTO yy_audit VALUES(?,?,?,?,?,?,?,?,?,?)",
                    (
                        str(uuid4()),
                        "attention:" + identity,
                        "speech",
                        identity,
                        "queued",
                        "failed",
                        reason,
                        "core",
                        now,
                        "",
                    ),
                )
                return None
            attempt_id = str(uuid4())
            number = conn.execute(
                "SELECT COALESCE(max(attempt_no),0)+1 FROM yy_delivery_attempts WHERE speech_id=?",
                (identity,),
            ).fetchone()[0]
            conn.execute(
                "INSERT INTO yy_delivery_attempts VALUES(?,1,?,?,?, ?,?,'prepared',?,NULL,NULL,NULL)",
                (attempt_id, now, now, identity, number, row["segment_no"], row["id"]),
            )
            conn.execute(
                "UPDATE yy_outbox SET state='claimed',lease_owner=?,lease_until=?,fence=fence+1,attempt_count=attempt_count+1,revision=revision+1,updated_at=? WHERE id=?",
                (worker, now + ttl_ms, now, row["id"]),
            )
            result = dict(row)
            result.update(
                attempt_id=attempt_id,
                worker=worker,
                fence=row["fence"] + 1,
                lease_until=now + ttl_ms,
            )
            return result

    def validate_claim(self, claim: dict) -> None:
        """Recheck the actual submission boundary, not an exception-only hook.

        Args:
            claim: Persisted send claim.

        Raises:
            StoreError: Generation, context, lease or source is stale.
        """
        self.repository.require_ready()
        if not self.repository.connection.execute(
            "SELECT 1 FROM yy_outbox WHERE id=? AND state='claimed' AND lease_owner=? AND fence=? AND lease_until>?",
            (claim["id"], claim["worker"], claim["fence"], self.clock()),
        ).fetchone():
            raise StoreError("STALE_EXECUTOR")
        speech = self.repository.connection.execute(
            "SELECT * FROM yy_speeches WHERE id=?", (claim["speech_id"],)
        ).fetchone()
        self.validate_send_context(speech)

    def validate_send_context(self, speech) -> None:
        """Validate the contents of a persisted speech without claiming or sending it."""
        if speech is None or speech["expires_at"] <= self.clock():
            raise StoreError("STALE_CONTEXT")
        from .memory.self_experience import validate_speech_self_experiences

        validate_speech_self_experiences(self.repository.connection, speech)
        share = self.repository.connection.execute(
            "SELECT * FROM yy_social_shares WHERE speech_id=?", (speech["id"],)
        ).fetchone()
        if share:
            from .social import share_result

            result = share_result(self.repository.connection, share["job_id"])
            if result is None or (result["id"], result["revision"]) != (
                share["result_evidence_id"],
                share["result_revision"],
            ):
                raise StoreError("SOCIAL_STALE")
        alert = self.repository.connection.execute(
            "SELECT 1 FROM yy_core_alerts WHERE speech_id=?", (speech["id"],)
        ).fetchone()
        if alert:
            reason = (
                self.notifications.check(
                    self.repository.connection, speech["id"], reserve=False
                )
                if self.notifications is not None
                else "CORE_ALERT_UNBOUND"
            )
            if reason:
                raise StoreError(reason)
        if speech["purpose"] == "proactive" and not self._proactive_context_current(
            self.repository.connection, speech["scope"], speech["cause_id"],
            speech["expected_context_revision"],
        ):
            raise StoreError("STALE_CONTEXT")
        from .memory.audience import validate_shared_evidence

        refs = tuple(
            EvidenceRef.model_validate(ref)
            for ref in json.loads(speech["source_refs_json"])
        )
        grants = tuple(
            SharedMemoryRef.model_validate_json(row[0])
            for row in self.repository.connection.execute(
                "SELECT grant_json FROM yy_speech_memory_grants WHERE speech_id=?",
                (speech["id"],),
            )
        )
        shared_roots = {}
        from .memory.reflection import reflection_roots

        reflection_refs = tuple(
            EvidenceRef(id=row[0], revision=row[1])
            for row in self.repository.connection.execute(
                "SELECT projection_id,revision FROM yy_speech_reflections WHERE speech_id=? AND historical=0",
                (speech["id"],),
            )
        )
        reflection = reflection_roots(
            self.repository.connection, reflection_refs, now=self.clock()
        )
        historical = tuple(
            EvidenceRef(id=row[0], revision=row[1])
            for row in self.repository.connection.execute(
                "SELECT projection_id,revision FROM yy_speech_reflections WHERE speech_id=? AND historical=1",
                (speech["id"],),
            )
        )
        reflection.update(
            reflection_roots(
                self.repository.connection,
                historical,
                now=self.clock(),
                historical=True,
            )
        )
        if not set(reflection).issubset({ref.id for ref in refs}):
            raise StoreError("STALE_CONTEXT")
        shared_roots.update(reflection)
        if grants:
            identity = self.repository.connection.execute(
                "SELECT account_id,revision,person_id FROM yy_m3x_speech_identity WHERE speech_id=?",
                (speech["id"],),
            ).fetchone()
            target = self.repository.connection.execute(
                "SELECT actor_id FROM yy_evidence WHERE id=? AND scope=? AND status='active'",
                (grants[0].target_evidence_id, speech["scope"]),
            ).fetchone()
            if (
                not identity
                or not target
                or any(
                    (g.target_account_id, g.target_account_revision, g.person_id)
                    != (
                        identity["account_id"],
                        identity["revision"],
                        identity["person_id"],
                    )
                    for g in grants
                )
            ):
                raise StoreError("MEMORY_AUDIENCE_STALE")
            shared_roots.update(
                validate_shared_evidence(
                    self.repository.connection,
                    grants,
                    refs,
                    scope=speech["scope"],
                    actor_id=target[0],
                )
            )
        for ref in refs:
            if not self.repository.connection.execute(
                "SELECT 1 FROM yy_evidence WHERE id=? AND (scope=? OR id=?) AND status='active' AND revision=?",
                (
                    ref.id,
                    speech["scope"],
                    ref.id if ref.id in shared_roots else "",
                    ref.revision,
                ),
            ).fetchone():
                raise StoreError("STALE_CONTEXT")
        if self.repository.connection.execute(
            "SELECT 1 FROM sqlite_master WHERE name='yy_speech_preferences'"
        ).fetchone():
            pref_refs = tuple(
                EvidenceRef(id=row[0], revision=row[1])
                for row in self.repository.connection.execute(
                    "SELECT preference_id,preference_revision FROM yy_speech_preferences WHERE speech_id=?",
                    (speech["id"],),
                )
            )
            if pref_refs:
                from .autonomous_interest import (
                    current_cutoff_seq,
                    validate_preference_refs,
                )

                validate_preference_refs(
                    self.repository.connection,
                    scope=speech["scope"],
                    preference_refs=pref_refs,
                    cutoff=current_cutoff_seq(self.repository.connection),
                    payloads=self.payloads,
                )

    async def record_receipt(self, receipt: Receipt) -> dict:
        """Archive trusted adapter receipt evidence and update segment/parent state.

        Args:
            receipt: Adapter-originated receipt, never model-generated text.

        Returns:
            Current parent state and partial-confirmation counts.

        Raises:
            StoreError: Scope, message identity or receipt semantics are invalid.
        """
        self.repository.require_ready()
        scope = ScopeKey.parse(receipt.scope)
        attempt = self.repository.connection.execute(
            "SELECT a.*,s.scope,s.purpose FROM yy_delivery_attempts a JOIN yy_speeches s ON s.id=a.speech_id WHERE a.id=?",
            (receipt.attempt_id,),
        ).fetchone()
        if attempt is None or attempt["scope"] != receipt.scope:
            raise StoreError("SCOPE_DENIED")
        if receipt.kind in {"confirmed", "read"} and not receipt.platform_message_id:
            raise StoreError("INVALID_RECEIPT")
        if (
            attempt["message_id"]
            and receipt.platform_message_id
            and attempt["message_id"] != receipt.platform_message_id
        ):
            raise StoreError("INVALID_RECEIPT")
        body = json.dumps(
            {"type": "delivery_receipt", **receipt.model_dump()},
            sort_keys=True,
            separators=(",", ":"),
        )
        ref = str(uuid5(NAMESPACE_URL, "receipt-payload:" + receipt.command_id))
        self.payloads.stage(scope=receipt.scope, text=body, reference=ref)
        event = InputEvent(
            command_id=str(
                uuid5(NAMESPACE_URL, "receipt-evidence:" + receipt.command_id)
            ),
            scope=receipt.scope,
            actor=Actor(
                platform_instance=scope.platform_instance,
                account_id=scope.bot_account,
                kind="service",
            ),
            kind="tool_result",
            occurred_at=receipt.occurred_at,
            payload_ref=ref,
            digest=hashlib.sha256(body.encode()).hexdigest(),
            adapter_event_id="receipt:" + receipt.command_id,
        )
        evidence = await self.ingress.accept(event)

        def apply(conn):
            now = self.clock()
            live = conn.execute(
                "SELECT * FROM yy_delivery_attempts WHERE id=?", (receipt.attempt_id,)
            ).fetchone()
            link_evidence(
                conn,
                owner_kind="speech",
                owner_id=live["speech_id"],
                evidence_id=evidence.evidence_id,
                relation="delivery",
            )
            if receipt.kind == "read":
                if live["state"] != "confirmed":
                    raise StoreError("INVALID_RECEIPT")
                conn.execute(
                    "UPDATE yy_speeches SET read_at=?,revision=revision+1,updated_at=? WHERE id=?",
                    (receipt.occurred_at, now, live["speech_id"]),
                )
            elif live["state"] != "confirmed":
                state = {
                    "confirmed": "confirmed",
                    "submitted": "submitted",
                    "unknown": "uncertain",
                    "not_applied": "failed",
                }[receipt.kind]
                if live["state"] == "uncertain" and state == "submitted":
                    state = "uncertain"
                conn.execute(
                    "UPDATE yy_delivery_attempts SET state=?,receipt_ref=?,sent_at=COALESCE(sent_at,?),message_id=COALESCE(?,message_id),revision=revision+1,updated_at=? WHERE id=?",
                    (
                        state,
                        evidence.evidence_id,
                        receipt.occurred_at if receipt.kind != "not_applied" else None,
                        receipt.platform_message_id,
                        now,
                        receipt.attempt_id,
                    ),
                )
                conn.execute(
                    "UPDATE yy_speech_segments SET state=? WHERE speech_id=? AND segment_no=?",
                    (state, live["speech_id"], live["segment_no"]),
                )
                if state in {"confirmed", "uncertain", "failed"}:
                    conn.execute(
                        "UPDATE yy_outbox SET state=?,revision=revision+1,updated_at=? WHERE id=?",
                        (
                            {
                                "confirmed": "acked",
                                "uncertain": "uncertain",
                                "failed": "dead",
                            }[state],
                            now,
                            live["outbox_id"],
                        ),
                    )
                elif state == "submitted" and receipt.platform_message_id:
                    # A platform comment has no next segment. Keep the recorded
                    # submission across restarts while awaiting independent evidence.
                    conn.execute(
                        "UPDATE yy_outbox SET state='acked',revision=revision+1,updated_at=? "
                        "WHERE id=? AND EXISTS(SELECT 1 FROM yy_bilibili_visits WHERE speech_id=?)",
                        (now, live["outbox_id"], live["speech_id"]),
                    )
            states = [
                row[0]
                for row in conn.execute(
                    "SELECT state FROM yy_speech_segments WHERE speech_id=? ORDER BY segment_no",
                    (live["speech_id"],),
                )
            ]
            parent = (
                "confirmed"
                if all(state == "confirmed" for state in states)
                else "uncertain"
                if "uncertain" in states
                or (
                    receipt.kind == "not_applied"
                    and "failed" in states
                    and any(state in {"submitted", "confirmed"} for state in states)
                )
                else "failed"
                if "failed" in states
                else "submitted"
                if any(state in {"confirmed", "submitted"} for state in states)
                else "queued"
            )
            conn.execute(
                "UPDATE yy_speeches SET state=?,message_id=COALESCE(?,message_id),revision=revision+1,updated_at=? WHERE id=?",
                (parent, receipt.platform_message_id, now, live["speech_id"]),
            )
            if receipt.kind in {"submitted", "confirmed", "unknown"} and conn.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='yy_outbound_message_ids'"
            ).fetchone():
                id_state = {
                    "confirmed": "confirmed",
                    "submitted": "submitted",
                    "unknown": "uncertain",
                }[receipt.kind]
                recorded_ids: list[str] = []
                for candidate_id in (
                    receipt.platform_message_id,
                    *(receipt.extra_platform_message_ids or ()),
                ):
                    if isinstance(candidate_id, str):
                        clean_id = candidate_id.strip()
                        if clean_id and clean_id not in recorded_ids:
                            recorded_ids.append(clean_id)
                for step_no, mid in enumerate(recorded_ids):
                    conn.execute(
                        "INSERT INTO yy_outbound_message_ids(scope,message_id,speech_id,attempt_id,segment_no,step_no,state,created_at) "
                        "VALUES(?,?,?,?,?,?,?,?) "
                        "ON CONFLICT(scope,message_id) DO UPDATE SET "
                        "state=CASE WHEN yy_outbound_message_ids.state='confirmed' THEN 'confirmed' ELSE excluded.state END",
                        (
                            receipt.scope,
                            mid,
                            live["speech_id"],
                            receipt.attempt_id,
                            int(live["segment_no"]),
                            step_no,
                            id_state,
                            now,
                        ),
                    )
            conn.execute(
                "INSERT INTO yy_delivery_receipts VALUES(?,?,?,?,?)",
                (
                    receipt.command_id,
                    receipt.attempt_id,
                    evidence.evidence_id,
                    receipt.kind,
                    receipt.occurred_at,
                ),
            )
            share_invalid = conn.execute(
                "SELECT 1 FROM yy_social_shares n "
                "JOIN yy_evidence src ON src.id=n.result_evidence_id "
                "JOIN yy_evidence tgt ON tgt.id=n.target_evidence_id "
                "WHERE n.speech_id=? AND (src.status!='active' OR tgt.status!='active')",
                (live["speech_id"],),
            ).fetchone()
            if share_invalid:
                # The platform outcome remains in the ledger. Revoked material
                # must not become a new root for subsequent target conversations.
                from .memory.evidence import Evidence

                archived = conn.execute(
                    "SELECT revision FROM yy_evidence WHERE id=? AND status='active'",
                    (evidence.evidence_id,),
                ).fetchone()
                if archived:
                    Evidence(self.repository, self.clock)._tombstone_in_transaction(
                        conn,
                        evidence_id=evidence.evidence_id,
                        scope=receipt.scope,
                        expected_revision=archived[0],
                        command_id=receipt.command_id,
                    )
            Commitments.sync_delivery(conn, live["speech_id"], now)
            if self.proactive_breaker_enabled and attempt["purpose"] == "proactive":
                if receipt.kind in {"submitted", "confirmed"}:
                    self.record_proactive_outcome(
                        receipt.scope, succeeded=True, conn=conn
                    )
                elif receipt.kind == "not_applied":
                    self.record_proactive_outcome(
                        receipt.scope,
                        succeeded=False,
                        reason="PROACTIVE_NOT_APPLIED",
                        conn=conn,
                    )
            if conn.execute(
                "SELECT 1 FROM sqlite_master WHERE name='yy_interest_help_requests'"
            ).fetchone():
                if parent in {"submitted", "confirmed"}:
                    conn.execute(
                        "UPDATE yy_interest_help_requests SET state='delivered',revision=revision+1,updated_at=? WHERE speech_id=? AND state='submitted'",
                        (now, live["speech_id"]),
                    )
                elif parent in {"failed", "stale"}:
                    conn.execute(
                        "UPDATE yy_interest_help_requests SET state='deferred_for_next_chat',speech_id=NULL,revision=revision+1,updated_at=? WHERE speech_id=? AND state='submitted'",
                        (now, live["speech_id"]),
                    )
            from .person_verification import sync_verification_outreach_status

            sync_verification_outreach_status(
                conn,
                speech_id=live["speech_id"],
                speech_state=parent,
                now_ms=now,
            )
            return {
                "id": live["speech_id"],
                "state": parent,
                "confirmed_segments": states.count("confirmed"),
                "total_segments": len(states),
                "evidence_id": evidence.evidence_id,
            }

        return self.repository.command(
            receipt.command_id, receipt.model_dump(mode="json"), apply
        )

    def recover(self, *, abandoned: bool = False) -> int:
        """Convert lost claims to uncertain, never prepared for automatic replay.

        Args:
            abandoned: New sole runtime generation has fenced all previous workers.

        Returns:
            Number of claims requiring read-only reconciliation.
        """
        now = self.clock()
        with self.repository.transaction() as conn:
            rows = conn.execute(
                "SELECT * FROM yy_outbox WHERE kind='speech' AND state='claimed' AND (? OR lease_until<=?)",
                (int(abandoned), now),
            ).fetchall()
            for row in rows:
                kept = conn.execute(
                    "SELECT speech_id FROM yy_delivery_attempts "
                    "WHERE outbox_id=? AND state='submitted' AND message_id IS NOT NULL",
                    (row["id"],),
                ).fetchall()
                if kept:
                    # The platform already accepted this segment (message_id on
                    # file); keep it submitted instead of downgrading.
                    conn.execute(
                        "UPDATE yy_outbox SET state='acked',revision=revision+1,updated_at=? WHERE id=?",
                        (now, row["id"]),
                    )
                    conn.execute(
                        "UPDATE yy_delivery_attempts SET state='failed',revision=revision+1,updated_at=? WHERE outbox_id=? AND state='prepared'",
                        (now, row["id"]),
                    )
                    continue
                conn.execute(
                    "UPDATE yy_outbox SET state='uncertain',revision=revision+1,updated_at=? WHERE id=?",
                    (now, row["id"]),
                )
                attempts = conn.execute(
                    "SELECT speech_id,segment_no FROM yy_delivery_attempts WHERE outbox_id=? AND state IN ('prepared','submitted')",
                    (row["id"],),
                ).fetchall()
                conn.execute(
                    "UPDATE yy_delivery_attempts SET state='uncertain',revision=revision+1,updated_at=? WHERE outbox_id=? AND state IN ('prepared','submitted')",
                    (now, row["id"]),
                )
                for attempt in attempts:
                    conn.execute(
                        "UPDATE yy_speech_segments SET state='uncertain' WHERE speech_id=? AND segment_no=?",
                        tuple(attempt),
                    )
                    conn.execute(
                        "UPDATE yy_speeches SET state='uncertain',revision=revision+1,updated_at=? WHERE id=?",
                        (now, attempt["speech_id"]),
                    )
                    from .person_verification import sync_verification_outreach_status

                    sync_verification_outreach_status(
                        conn,
                        speech_id=attempt["speech_id"],
                        speech_state="uncertain",
                        now_ms=now,
                    )
            return len(rows)

    def has_remaining_prepared_segments(self, speech_id: str) -> bool:
        """Return True iff the speech is active and still has unsent prepared segments."""
        self.repository.require_ready()
        return bool(
            self.repository.connection.execute(
                "SELECT 1 FROM yy_speeches s JOIN yy_outbox o ON o.kind='speech' AND o.payload_ref=s.id "
                "WHERE s.id=? AND s.state IN ('queued','submitted') AND o.state='prepared' LIMIT 1",
                (speech_id,),
            ).fetchone()
        )

    def schedule_next_segment_delay(
        self, speech_id: str, segment_no: int, delay_ms: int
    ) -> None:
        """Defer a prepared segment non-blockingly using outbox.next_run_at."""
        self.repository.require_ready()
        if delay_ms <= 0:
            return
        now = self.clock()
        with self.repository.transaction() as conn:
            conn.execute(
                "UPDATE yy_outbox SET next_run_at=?,revision=revision+1,updated_at=? "
                "WHERE kind='speech' AND payload_ref=? AND segment_no=? AND state='prepared'",
                (now + int(delay_ms), now, speech_id, segment_no),
            )
