"""Durable fallback for a direct reply whose original delivery did not apply."""

import hashlib
import json
import re
from dataclasses import dataclass
from uuid import uuid4

from .contracts import EvidenceRef, ScopeKey
from .delivery import strip_local_submission_marker
from .memory.audience import _RESTRICTED
from .memory.links import link_evidence
from .store import StoreError

REMINDER_TEXT = "方便时私聊我一下。"
_GROUP_TOPIC_WINDOW_MS = 5 * 60 * 1000
_GROUP_PRIVATE = re.compile(
    r"私聊|私信|小窗|跨平台|跨账号|另一个账号|小号|同一个人|"
    r"(?:微信|QQ|飞书|群外).{0,8}(?:找我|聊过|联系|告诉|发给|账号)|"
    r"(?:DM|direct message|private chat|alternate account|same account holder)\b",
    re.IGNORECASE,
)
_MESSAGE_FROM_MEMBER = (
    "e.kind='message' AND e.source_type='adapter' AND e.status='active' "
    "AND e.visibility IN ('scope','public') AND json_extract(e.actor_json,'$.kind')='member'"
)
_REVIEWABLE_MESSAGE = (
    "FROM yy_evidence e JOIN yy_payloads p ON p.id=e.payload_ref "
    "AND p.scope=e.scope AND p.owner_evidence_id=e.id AND p.status='active' "
    "WHERE " + _MESSAGE_FROM_MEMBER + " AND e.quoted_sources_json='[]'"
)
_ORIGIN_ONLY_DEPENDENCIES = (
    "yy_speech_kb_dependencies",
    "yy_speech_memory_grants",
    "yy_speech_reflections",
    "yy_speech_work_dependencies",
    "yy_speech_preferences",
    "yy_speech_self_experiences",
)


@dataclass(frozen=True)
class HandoffCandidate:
    kind: str
    scope: str
    session_origin: str
    conversation_revision: int
    priority: int | None = None
    account_id: str | None = None
    binding_revision: int | None = None
    authorization_revision: int | None = None
    member_evidence: EvidenceRef | None = None


class ChannelHandoff:
    """Accept only trusted runtime decisions paired with observed, authorized routes.

    Route and policy callbacks are synchronous checks over available state.
    `scope_allowed` checks authorization for the original scope independently of its transport.
    The caller supplies `origin_unavailable` only for a conclusive, pre-submit
    rejection of this original send. Groups get only `group_materials` as model
    input. The caller decides topic relevance and whether speaking fits the moment.
    """

    def __init__(
        self,
        repository,
        clock,
        resolve_route,
        *,
        scope_allowed=None,
        group_allowed=None,
        relationship_check=None,
        segment_size=1000,
    ):
        if type(segment_size) is not int or not 1 <= segment_size <= 4096:
            raise StoreError("HANDOFF_SEGMENTS_INVALID")
        self.repository = repository
        self.clock = clock
        self.resolve_route = resolve_route
        self.scope_allowed = scope_allowed
        self.group_allowed = group_allowed
        self.relationship_check = relationship_check
        self.segment_size = segment_size

    @staticmethod
    def _known_session(conn, scope):
        return conn.execute(
            "SELECT c.session_origin,c.account_id,a.revision,a.person_id "
            "FROM yy_channel_sessions c JOIN yy_evidence e ON e.id=c.evidence_id AND e.scope=c.scope "
            "JOIN yy_person_accounts a ON a.id=c.account_id WHERE c.scope=? AND "
            + _MESSAGE_FROM_MEMBER,
            (scope,),
        ).fetchone()

    def private_routes(self, person_id):
        """List saved authorizations for the trusted person-management entry point."""
        self.repository.require_ready()
        rows = self.repository.connection.execute(
            "SELECT g.*, (g.binding_revision=a.revision AND g.person_id IS a.person_id) AS binding_current "
            "FROM yy_channel_private_routes g JOIN yy_person_accounts a ON a.id=g.account_id "
            "WHERE g.person_id=? ORDER BY g.priority,g.scope",
            (person_id,),
        )
        return [dict(row) for row in rows]

    def private_route_options(self, person_id):
        """List the verified person's observed private destinations for configuration."""
        self.repository.require_ready()
        conn = self.repository.connection
        observed = conn.execute(
            "SELECT c.scope FROM yy_channel_sessions c JOIN yy_person_accounts a ON a.id=c.account_id "
            "WHERE a.person_id=? ORDER BY c.scope",
            (person_id,),
        )
        options = []
        for row in observed:
            scope = row["scope"]
            if ScopeKey.parse(scope).conversation_type != "private":
                continue
            route = self._known_session(conn, scope)
            if route is not None and route["person_id"] == person_id:
                options.append(
                    {
                        "scope": scope,
                        "account_id": route["account_id"],
                        "available": bool(self.resolve_route(scope)),
                    }
                )
        return options

    def set_private_route(
        self,
        person_id,
        scope,
        *,
        priority,
        expected_revision=0,
        enabled=True,
        expires_at=None,
        verification_ref: str | None = None,
    ):
        """Write a person-specific authorization after the caller checks administrative authority."""
        self.repository.require_ready()
        if (
            ScopeKey.parse(scope).conversation_type != "private"
            or type(priority) is not int
            or priority < 0
            or type(expected_revision) is not int
            or expected_revision < 0
            or type(enabled) is not bool
            or (expires_at is not None and type(expires_at) is not int)
        ):
            raise StoreError("HANDOFF_INVALID_AUTHORIZATION")
        if verification_ref is not None and (
            not isinstance(verification_ref, str)
            or not verification_ref.strip()
            or len(verification_ref) > 256
        ):
            raise StoreError("VERIFICATION_REQUIRED")
        with self.repository.transaction() as conn:
            now = self.clock()
            previous = conn.execute(
                "SELECT * FROM yy_channel_private_routes WHERE person_id=? AND scope=?",
                (person_id, scope),
            ).fetchone()
            if expected_revision != (previous["revision"] if previous else 0):
                raise StoreError("HANDOFF_AUTHORIZATION_STALE")
            if enabled:
                route = self._known_session(conn, scope)
                if route is None or route["person_id"] != person_id:
                    raise StoreError("HANDOFF_TARGET_UNVERIFIED")
                if expires_at is not None and expires_at <= now:
                    raise StoreError("HANDOFF_INVALID_AUTHORIZATION")
                account_id, binding_revision = route["account_id"], route["revision"]
            elif previous is not None:
                account_id, binding_revision = (
                    previous["account_id"],
                    previous["binding_revision"],
                )
            else:
                raise StoreError("HANDOFF_TARGET_UNVERIFIED")
            revision = expected_revision + 1
            conn.execute(
                "INSERT INTO yy_channel_private_routes VALUES(?,?,?,?,?,?,?,?,?) "
                "ON CONFLICT(person_id,scope) DO UPDATE SET account_id=excluded.account_id,"
                "binding_revision=excluded.binding_revision,revision=excluded.revision,priority=excluded.priority,"
                "enabled=excluded.enabled,expires_at=excluded.expires_at,updated_at=excluded.updated_at",
                (
                    person_id,
                    scope,
                    account_id,
                    binding_revision,
                    revision,
                    priority,
                    int(enabled),
                    expires_at,
                    now,
                ),
            )
            if verification_ref is not None:
                audit_id = str(uuid4())
                old_state = (
                    None
                    if previous is None
                    else ("enabled" if previous["enabled"] else "disabled")
                )
                conn.execute(
                    "INSERT INTO yy_audit VALUES(?,?,?,?,?,?,?,?,?,?)",
                    (
                        audit_id,
                        f"handoff-auth:{person_id}:{revision}",
                        "channel_private_route",
                        account_id,
                        old_state,
                        "enabled" if enabled else "disabled",
                        "HANDOFF_PRIVATE_ROUTE_AUTHORIZED"
                        if enabled
                        else "HANDOFF_PRIVATE_ROUTE_REVOKED",
                        "admin",
                        now,
                        hashlib.sha256(verification_ref.strip().encode()).hexdigest(),
                    ),
                )
            return {
                "person_id": person_id,
                "scope": scope,
                "revision": revision,
                "enabled": enabled,
            }

    @staticmethod
    def _speech(conn, speech_id):
        row = conn.execute(
            "SELECT * FROM yy_speeches WHERE id=?", (speech_id,)
        ).fetchone()
        if row is None:
            raise StoreError("HANDOFF_ORIGIN_NOT_FOUND")
        return row

    @staticmethod
    def _original_delivery(conn, speech, now, *, origin_unavailable=False):
        speech_id = speech["id"]
        segments = [
            dict(row)
            for row in conn.execute(
                "SELECT s.segment_no,s.state,o.state AS outbox_state FROM yy_speech_segments s "
                "LEFT JOIN yy_outbox o ON o.kind='speech' AND o.payload_ref=s.speech_id AND o.segment_no=s.segment_no "
                "WHERE s.speech_id=? ORDER BY s.segment_no",
                (speech_id,),
            )
        ]
        by_segment = {segment["segment_no"]: segment for segment in segments}
        for segment in segments:
            segment["attempts"] = []
        attempts = conn.execute(
            "SELECT id,attempt_no,segment_no,state,sent_at,message_id FROM yy_delivery_attempts "
            "WHERE speech_id=? ORDER BY attempt_no",
            (speech_id,),
        ).fetchall()
        attempts_by_id = {}
        for row in attempts:
            attempt = dict(row)
            attempt["receipts"] = []
            attempts_by_id[row["id"]] = attempt
            if row["segment_no"] in by_segment:
                by_segment[row["segment_no"]]["attempts"].append(attempt)
        for row in conn.execute(
            "SELECT r.attempt_id,r.kind,r.evidence_id,r.at,e.status,e.scope,"
            "(e.kind='tool_result' AND e.source_type='adapter' AND e.adapter_event_id='receipt:' || r.command_id "
            "AND json_extract(e.actor_json,'$.kind')='service') AS adapter_receipt "
            "FROM yy_delivery_receipts r JOIN yy_delivery_attempts a ON a.id=r.attempt_id "
            "JOIN yy_evidence e ON e.id=r.evidence_id WHERE a.speech_id=? ORDER BY r.rowid",
            (speech_id,),
        ):
            attempts_by_id[row["attempt_id"]]["receipts"].append(
                {
                    "kind": row["kind"],
                    "evidence_id": row["evidence_id"],
                    "at": row["at"],
                    "active": row["status"] == "active",
                    "trusted": bool(row["adapter_receipt"])
                    and row["scope"] == speech["scope"],
                }
            )
        frozen = conn.execute(
            "SELECT origin_condition FROM yy_channel_handoffs WHERE origin_speech_id=? LIMIT 1",
            (speech_id,),
        ).fetchone()
        accepted = set()
        definitive = bool(attempts_by_id)
        for attempt in attempts_by_id.values():
            kinds = {item["kind"] for item in attempt["receipts"]}
            if attempt["state"] in {"submitted", "confirmed"} or kinds & {
                "submitted",
                "confirmed",
                "read",
            }:
                accepted.add(attempt["segment_no"])
            definitive &= (
                attempt["state"] == "failed"
                and attempt["sent_at"] is None
                and attempt["message_id"] is None
                and attempt["segment_no"] in by_segment
                and kinds == {"not_applied"}
                and any(
                    receipt["active"] and receipt["trusted"]
                    for receipt in attempt["receipts"]
                )
            )
        accepted.update(
            seg["segment_no"]
            for seg in segments
            if seg["state"] in {"submitted", "confirmed"}
        )
        if segments and all(seg["state"] == "confirmed" for seg in segments):
            condition = "confirmed"
        elif accepted:
            condition = "partial" if len(accepted) < len(segments) else "submitted"
        elif speech["expires_at"] <= now or speech["state"] == "stale":
            condition = "expired_or_stale"
        elif (
            not segments
            or speech["state"] in {"submitted", "confirmed", "uncertain", "suppressed"}
            or any(
                seg["outbox_state"] not in {"prepared", "dead"}
                or seg["state"] == "uncertain"
                for seg in segments
            )
        ):
            condition = "awaiting_receipt"
        elif definitive:
            condition = "not_applied"
        elif not attempts and (
            (frozen and frozen["origin_condition"] == "pre_submit_unavailable")
            or (
                origin_unavailable
                and speech["state"] == "queued"
                and all(
                    seg["state"] == "queued" and seg["outbox_state"] == "prepared"
                    for seg in segments
                )
            )
        ):
            condition = "pre_submit_unavailable"
        elif not attempts and speech["state"] == "queued":
            condition = "pending"
        else:
            condition = "awaiting_receipt"
        return {"state": condition, "frozen": frozen is not None, "segments": segments}

    def origin_status(self, speech_id):
        """Summarize actual attempts and segment results without reading message text."""
        conn = self.repository.connection
        return self._original_delivery(
            conn, self._speech(conn, speech_id), self.clock()
        )

    def _origin(self, conn, speech, origin_evidence):
        if self.scope_allowed is not None and not self.scope_allowed(speech["scope"]):
            raise StoreError("HANDOFF_ORIGIN_SCOPE_REVOKED")
        origin = conn.execute(
            "SELECT e.actor_id,a.id AS account_id,a.revision AS binding_revision,a.person_id,"
            "s.account_id AS speech_account,s.revision AS speech_binding,s.person_id AS speech_person "
            "FROM yy_jobs j JOIN yy_evidence e ON e.id=j.payload_ref AND e.scope=j.scope "
            "JOIN yy_m3x_routes r ON r.evidence_id=e.id AND r.scope=e.scope "
            "JOIN yy_person_accounts a ON a.id=r.account_id "
            "LEFT JOIN yy_m3x_speech_identity s ON s.speech_id=? "
            "WHERE j.kind='ingress' AND j.scope=? AND j.dedup_key=? AND e.id=? AND e.revision=? AND "
            + _MESSAGE_FROM_MEMBER,
            (
                speech["id"],
                speech["scope"],
                speech["cause_id"],
                origin_evidence.id,
                origin_evidence.revision,
            ),
        ).fetchone()
        if (
            speech["purpose"] != "direct"
            or origin is None
            or (
                origin["speech_account"] is not None
                and (
                    origin["speech_account"],
                    origin["speech_binding"],
                    origin["speech_person"],
                )
                != (
                    origin["account_id"],
                    origin["binding_revision"],
                    origin["person_id"],
                )
            )
        ):
            raise StoreError("HANDOFF_ORIGIN_STALE")
        return origin

    @staticmethod
    def _private_material(conn, speech, origin, origin_evidence):
        if ScopeKey.parse(speech["scope"]).conversation_type != "private" or any(
            conn.execute(
                f"SELECT 1 FROM {table} WHERE speech_id=? LIMIT 1", (speech["id"],)
            ).fetchone()
            for table in _ORIGIN_ONLY_DEPENDENCIES
        ):
            raise StoreError("HANDOFF_PRIVATE_MATERIAL_DENIED")
        expression = conn.execute(
            "SELECT 1 FROM yy_speech_expression WHERE speech_id=? AND "
            "(quote_target_id IS NOT NULL OR quote_evidence_id IS NOT NULL "
            "OR delivery_mode<>'text' OR media_kind<>'none')",
            (speech["id"],),
        ).fetchone()
        if expression is not None:
            raise StoreError("HANDOFF_PRIVATE_MATERIAL_DENIED")
        refs = {origin_evidence.id: origin_evidence}
        for item in json.loads(speech["source_refs_json"]):
            ref = EvidenceRef.model_validate(item)
            if ref.id in refs and refs[ref.id].revision != ref.revision:
                raise StoreError("HANDOFF_PRIVATE_MATERIAL_DENIED")
            refs[ref.id] = ref
        for ref in refs.values():
            row = conn.execute(
                "SELECT p.text "
                + _REVIEWABLE_MESSAGE
                + " AND e.id=? AND e.revision=? AND e.scope=? AND e.actor_id=? "
                "AND NOT EXISTS(SELECT 1 FROM yy_images i WHERE i.evidence_id=e.id) "
                "AND NOT EXISTS(SELECT 1 FROM yy_temporal_media m WHERE m.evidence_id=e.id)",
                (ref.id, ref.revision, speech["scope"], origin["actor_id"]),
            ).fetchone()
            if row is None and ref.id != origin_evidence.id:
                if ChannelHandoff._private_history_receipt(conn, speech, ref, refs):
                    continue
            if row is None or _RESTRICTED.search(row["text"]):
                raise StoreError("HANDOFF_PRIVATE_MATERIAL_DENIED")
        parts = tuple(
            strip_local_submission_marker(row[0])
            for row in conn.execute(
                "SELECT text FROM yy_speech_segments WHERE speech_id=? ORDER BY segment_no",
                (speech["id"],),
            )
        )
        if any(not part.strip() or _RESTRICTED.search(part) for part in parts):
            raise StoreError("HANDOFF_PRIVATE_MATERIAL_DENIED")
        return parts, tuple(refs.values())

    @staticmethod
    def _private_history_receipt(conn, speech, ref, approved_refs):
        # Short history pins delivery receipts alongside their flattened sources.
        previous = conn.execute(
            "SELECT s.id,s.source_refs_json,g.text FROM yy_evidence e "
            "JOIN yy_delivery_receipts r ON r.evidence_id=e.id "
            "JOIN yy_delivery_attempts a ON a.id=r.attempt_id AND a.segment_no=0 "
            "JOIN yy_speeches s ON s.id=a.speech_id AND s.scope=e.scope "
            "JOIN yy_speech_segments g ON g.speech_id=s.id AND g.segment_no=0 "
            "WHERE e.id=? AND e.revision=? AND e.scope=? AND e.status='active' "
            "AND e.kind='tool_result' AND e.source_type='adapter' "
            "AND e.adapter_event_id='receipt:' || r.command_id "
            "AND json_extract(e.actor_json,'$.kind')='service' "
            "AND r.kind IN ('submitted','confirmed') AND s.id<>? AND s.purpose='direct' "
            "AND (SELECT count(*) FROM yy_speech_segments WHERE speech_id=s.id)=1",
            (ref.id, ref.revision, speech["scope"], speech["id"]),
        ).fetchone()
        if previous is None or _RESTRICTED.search(previous["text"]):
            return False
        if any(conn.execute(
            f"SELECT 1 FROM {table} WHERE speech_id=? LIMIT 1", (previous["id"],),
        ).fetchone() for table in _ORIGIN_ONLY_DEPENDENCIES):
            return False
        sources = json.loads(previous["source_refs_json"])
        return bool(sources) and all(
            approved_refs.get(item["id"]) == EvidenceRef.model_validate(item)
            for item in sources
        )

    @staticmethod
    def _conversation_revision(conn, scope):
        row = conn.execute(
            "SELECT revision FROM yy_conversations WHERE scope=?", (scope,)
        ).fetchone()
        return row[0] if row else 0

    def _group_member(self, conn, scope, person_id, ref=None):
        if person_id is None:
            return None
        now = self.clock()
        params = (scope, person_id, now - _GROUP_TOPIC_WINDOW_MS, now)
        witness_filter = ""
        if ref is not None:
            witness_filter = " AND e.id=? AND e.revision=?"
            params += (ref.id, ref.revision)
        return conn.execute(
            "SELECT e.id,e.revision,a.id AS account_id,a.revision AS binding_revision "
            "FROM yy_m3x_routes r JOIN yy_evidence e ON e.id=r.evidence_id AND e.scope=r.scope "
            "JOIN yy_person_accounts a ON a.id=r.account_id WHERE r.scope=? AND a.person_id=? "
            "AND e.occurred_at BETWEEN ? AND ? AND "
            + _MESSAGE_FROM_MEMBER
            + witness_filter
            + " ORDER BY e.ingest_seq DESC LIMIT 1",
            params,
        ).fetchone()

    @staticmethod
    def _available_slots(conn, speech_id):
        used = {
            row[0]
            for row in conn.execute(
                "SELECT kind FROM yy_channel_handoffs WHERE origin_speech_id=?",
                (speech_id,),
            )
        }
        if used & {"private", "group_reply"}:
            return set()
        if "group_reminder" in used:
            return {"private"}
        return {"private", "group_reply", "group_reminder"}

    def _group_route_allowed(self, scope):
        return self.group_allowed is not None and bool(self.group_allowed(scope))

    def _require_relationship(self, conn, origin, target_account):
        if self.relationship_check is not None:
            self.relationship_check(conn, origin["account_id"], target_account, origin["person_id"])

    def _relationship_current(self, conn, origin, target_account):
        try:
            self._require_relationship(conn, origin, target_account)
        except StoreError as error:
            if error.code != "IDENTITY_STALE":
                raise
            return False
        return True

    def _candidates(self, conn, speech, origin, origin_evidence):
        slots = self._available_slots(conn, speech["id"])
        if "private" in slots and origin["person_id"] is not None:
            try:
                self._private_material(conn, speech, origin, origin_evidence)
            except StoreError as error:
                if error.code != "HANDOFF_PRIVATE_MATERIAL_DENIED":
                    raise
            else:
                for auth in conn.execute(
                    "SELECT * FROM yy_channel_private_routes WHERE person_id=? AND enabled=1 "
                    "AND scope<>? AND (expires_at IS NULL OR expires_at>?) ORDER BY priority,scope",
                    (origin["person_id"], speech["scope"], self.clock()),
                ):
                    scope = auth["scope"]
                    route = self._known_session(conn, scope)
                    if (
                        route is not None
                        and route["person_id"] == origin["person_id"]
                        and route["account_id"] == auth["account_id"]
                        and route["revision"] == auth["binding_revision"]
                        and self.resolve_route(scope)
                        and self._relationship_current(conn, origin, route["account_id"])
                    ):
                        yield HandoffCandidate(
                            "private",
                            scope,
                            route["session_origin"],
                            self._conversation_revision(conn, scope),
                            priority=auth["priority"],
                            account_id=auth["account_id"],
                            binding_revision=auth["binding_revision"],
                            authorization_revision=auth["revision"],
                        )
        if not slots & {"group_reply", "group_reminder"} or self.group_allowed is None:
            return
        for row in conn.execute(
            "SELECT scope FROM yy_channel_sessions WHERE scope<>? ORDER BY scope",
            (speech["scope"],),
        ):
            scope = row["scope"]
            if ScopeKey.parse(
                scope
            ).conversation_type != "group" or not self._group_route_allowed(scope):
                continue
            route = self._known_session(conn, scope)
            if route is None or not self.resolve_route(scope):
                continue
            revision = self._conversation_revision(conn, scope)
            if "group_reply" in slots and self._group_materials(conn, scope, limit=1):
                yield HandoffCandidate(
                    "group_reply", scope, route["session_origin"], revision
                )
            if "group_reminder" in slots:
                member = self._group_member(conn, scope, origin["person_id"])
                if member is not None and self._relationship_current(conn, origin, member["account_id"]):
                    yield HandoffCandidate(
                        "group_reminder",
                        scope,
                        route["session_origin"],
                        revision,
                        account_id=member["account_id"],
                        binding_revision=member["binding_revision"],
                        member_evidence=EvidenceRef(
                            id=member["id"], revision=member["revision"]
                        ),
                    )

    def candidates(self, speech_id, origin_evidence, *, origin_unavailable=False):
        """Return private routes in configured order, then eligible group actions."""
        self.repository.require_ready()
        conn = self.repository.connection
        speech = self._speech(conn, speech_id)
        if self._original_delivery(
            conn, speech, self.clock(), origin_unavailable=origin_unavailable
        )["state"] not in {
            "not_applied",
            "pre_submit_unavailable",
        }:
            return ()
        origin = self._origin(conn, speech, origin_evidence)
        return tuple(self._candidates(conn, speech, origin, origin_evidence))

    def _group_materials(self, conn, scope, *, limit=24, refs=()):
        ids = json.dumps([ref.id for ref in refs]) if refs else None
        now = self.clock()
        candidates = conn.execute(
            "SELECT e.id,e.revision,p.text "
            + _REVIEWABLE_MESSAGE
            + " AND e.scope=? AND e.occurred_at BETWEEN ? AND ? AND length(p.text)<=4096 "
            "AND (? IS NULL OR e.id IN (SELECT value FROM json_each(?))) ORDER BY e.ingest_seq DESC",
            (scope, now - _GROUP_TOPIC_WINDOW_MS, now, ids, ids),
        )
        expected = {ref.id: ref.revision for ref in refs}
        materials = []
        for row in candidates:
            if (expected and expected.get(row["id"]) != row["revision"]) or not row[
                "text"
            ].strip():
                continue
            if _RESTRICTED.search(row["text"]) or _GROUP_PRIVATE.search(row["text"]):
                continue
            materials.append(
                {
                    "ref": EvidenceRef(id=row["id"], revision=row["revision"]),
                    "text": row["text"],
                }
            )
            if len(materials) >= limit:
                break
        return tuple(materials)

    def group_materials(self, candidate, *, limit=24):
        """Supply the group model only with reviewable messages visible in its own group."""
        conn = self.repository.connection
        if (
            candidate.kind != "group_reply"
            or ScopeKey.parse(candidate.scope).conversation_type != "group"
            or not self._group_route_allowed(candidate.scope)
            or not self.resolve_route(candidate.scope)
            or self._conversation_revision(conn, candidate.scope)
            != candidate.conversation_revision
            or type(limit) is not int
            or not 1 <= limit <= 128
        ):
            raise StoreError("HANDOFF_GROUP_CONTEXT_STALE")
        session = self._known_session(conn, candidate.scope)
        if session is None or session["session_origin"] != candidate.session_origin:
            raise StoreError("HANDOFF_ROUTE_UNAVAILABLE")
        return self._group_materials(conn, candidate.scope, limit=limit)

    @staticmethod
    def _freeze_original(conn, speech_id, now):
        conn.execute(
            "UPDATE yy_outbox SET state='dead',revision=revision+1,fence=fence+1,updated_at=? "
            "WHERE kind='speech' AND payload_ref=? AND state='prepared'",
            (now, speech_id),
        )
        conn.execute(
            "UPDATE yy_speech_segments SET state='failed' WHERE speech_id=? AND state='queued'",
            (speech_id,),
        )
        conn.execute(
            "UPDATE yy_speeches SET state='failed',revision=revision+1,updated_at=? WHERE id=? AND state<>'failed'",
            (now, speech_id),
        )

    def enqueue(
        self,
        speech_id,
        origin_evidence,
        candidate,
        *,
        origin_unavailable=False,
        text=None,
        evidence_refs=(),
    ):
        """Freeze the original and enqueue one native outbox path in the same write transaction."""
        self.repository.require_ready()
        with self.repository.transaction() as conn:
            now = self.clock()
            speech = self._speech(conn, speech_id)
            origin = self._origin(conn, speech, origin_evidence)
            existing = conn.execute(
                "SELECT speech_id FROM yy_channel_handoffs WHERE origin_speech_id=? AND kind=? AND target_scope=?",
                (speech_id, candidate.kind, candidate.scope),
            ).fetchone()
            if existing:
                return {"id": existing["speech_id"], "duplicate": True}
            status = self._original_delivery(
                conn, speech, now, origin_unavailable=origin_unavailable
            )
            if status["state"] not in {"not_applied", "pre_submit_unavailable"}:
                raise StoreError("HANDOFF_ORIGIN_MAY_HAVE_SENT")
            if candidate not in self._candidates(conn, speech, origin, origin_evidence):
                raise StoreError("HANDOFF_TARGET_STALE")
            refs = tuple(evidence_refs)
            if candidate.kind == "private":
                if text is not None or refs:
                    raise StoreError("HANDOFF_PRIVATE_MATERIAL_DENIED")
                parts, refs = self._private_material(
                    conn, speech, origin, origin_evidence
                )
            elif candidate.kind == "group_reminder":
                if text is not None or refs:
                    raise StoreError("HANDOFF_REMINDER_CONTENT_DENIED")
                parts = (REMINDER_TEXT,)
            else:
                if (
                    not refs
                    or len(refs) > 128
                    or len({ref.id for ref in refs}) != len(refs)
                    or len(
                        self._group_materials(
                            conn, candidate.scope, limit=len(refs), refs=refs
                        )
                    )
                    != len(refs)
                ):
                    raise StoreError("HANDOFF_GROUP_MATERIAL_DENIED")
                if not isinstance(text, str) or not text.strip() or len(text) > 8192:
                    raise StoreError("HANDOFF_GROUP_CONTENT_DENIED")
                text = strip_local_submission_marker(text).strip()
                if not text or _RESTRICTED.search(text) or _GROUP_PRIVATE.search(text):
                    raise StoreError("HANDOFF_GROUP_CONTENT_DENIED")
                parts = tuple(
                    text[n : n + self.segment_size]
                    for n in range(0, len(text), self.segment_size)
                )
            if (
                not parts
                or len(parts) > 32
                or any(len(part) > self.segment_size for part in parts)
            ):
                raise StoreError("HANDOFF_SEGMENTS_INVALID")
            identity = str(uuid4())
            target_refs = refs if candidate.kind == "group_reply" else ()
            self._freeze_original(conn, speech_id, now)
            conn.execute(
                "INSERT INTO yy_speeches VALUES(?,1,?,?,?,?,?,?,'queued',?,?,NULL,?,NULL)",
                (
                    identity,
                    now,
                    now,
                    candidate.scope,
                    f"handoff:{speech_id}:{candidate.kind}",
                    "direct" if candidate.kind == "private" else "proactive",
                    identity,
                    candidate.conversation_revision,
                    speech["expires_at"],
                    json.dumps([r.model_dump() for r in target_refs]),
                ),
            )
            member = candidate.member_evidence
            conn.execute(
                "INSERT INTO yy_channel_handoffs VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (
                    identity,
                    speech_id,
                    origin_evidence.id,
                    origin_evidence.revision,
                    origin["account_id"],
                    origin["binding_revision"],
                    origin["person_id"],
                    candidate.kind,
                    candidate.scope,
                    candidate.session_origin,
                    candidate.account_id,
                    candidate.binding_revision,
                    candidate.authorization_revision,
                    member.id if member else None,
                    member.revision if member else None,
                    status["state"],
                    now,
                ),
            )
            conn.executemany(
                "INSERT INTO yy_channel_handoff_sources VALUES(?,?,?)",
                ((identity, ref.id, ref.revision) for ref in refs),
            )
            for ref in target_refs:
                link_evidence(
                    conn,
                    owner_kind="speech",
                    owner_id=identity,
                    evidence_id=ref.id,
                    relation="source",
                )
            for number, part in enumerate(parts):
                conn.execute(
                    "INSERT INTO yy_speech_segments VALUES(?,?,?,'queued')",
                    (identity, number, part),
                )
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

    def target_kind(self, speech_id):
        row = self.repository.connection.execute(
            "SELECT kind FROM yy_channel_handoffs WHERE speech_id=?", (speech_id,)
        ).fetchone()
        return row["kind"] if row else None

    def _validate_target(self, conn, handoff, speech, origin, origin_evidence):
        target = handoff["target_scope"]
        session = self._known_session(conn, target)
        if (
            session is None
            or session["session_origin"] != handoff["target_session_origin"]
            or not self.resolve_route(target)
        ):
            raise StoreError("HANDOFF_ROUTE_UNAVAILABLE")
        refs = tuple(
            EvidenceRef(id=row[0], revision=row[1])
            for row in conn.execute(
                "SELECT evidence_id,revision FROM yy_channel_handoff_sources WHERE speech_id=?",
                (handoff["speech_id"],),
            )
        )
        if handoff["kind"] == "private":
            auth = conn.execute(
                "SELECT * FROM yy_channel_private_routes WHERE person_id=? AND scope=? AND enabled=1 "
                "AND (expires_at IS NULL OR expires_at>?)",
                (handoff["person_id"], target, self.clock()),
            ).fetchone()
            if (
                auth is None
                or auth["revision"] != handoff["authorization_revision"]
                or auth["account_id"] != handoff["target_account_id"]
                or auth["binding_revision"] != handoff["target_binding_revision"]
                or session["account_id"] != handoff["target_account_id"]
                or session["revision"] != handoff["target_binding_revision"]
                or session["person_id"] != handoff["person_id"]
            ):
                raise StoreError("HANDOFF_AUTHORIZATION_STALE")
            self._require_relationship(conn, origin, session["account_id"])
            _, live_refs = self._private_material(conn, speech, origin, origin_evidence)
            if set(refs) != set(live_refs):
                raise StoreError("HANDOFF_PRIVATE_MATERIAL_DENIED")
        elif not self._group_route_allowed(target):
            raise StoreError("HANDOFF_GROUP_POLICY_DENIED")
        elif handoff["kind"] == "group_reply":
            if not refs or len(
                self._group_materials(conn, target, limit=len(refs), refs=refs)
            ) != len(refs):
                raise StoreError("HANDOFF_GROUP_MATERIAL_DENIED")
        else:
            member = self._group_member(
                conn,
                target,
                handoff["person_id"],
                EvidenceRef(
                    id=handoff["member_evidence_id"],
                    revision=handoff["member_evidence_revision"],
                ),
            )
            if member is None or (member["account_id"], member["binding_revision"]) != (
                handoff["target_account_id"],
                handoff["target_binding_revision"],
            ):
                raise StoreError("HANDOFF_GROUP_MEMBER_STALE")
            self._require_relationship(conn, origin, member["account_id"])

    def validate_claim(self, claim):
        """Recheck the original, target, all versions and audience immediately before submit."""
        conn = self.repository.connection
        handoff = conn.execute(
            "SELECT * FROM yy_channel_handoffs WHERE speech_id=?", (claim["speech_id"],)
        ).fetchone()
        if handoff is None:
            return
        if claim["scope"] != handoff["target_scope"]:
            raise StoreError("HANDOFF_TARGET_STALE")
        self._validate_handoff(conn, handoff)

    def _validate_handoff(self, conn, handoff):
        speech = self._speech(conn, handoff["origin_speech_id"])
        if speech["expires_at"] <= self.clock():
            raise StoreError("HANDOFF_EXPIRED")
        status = self._original_delivery(conn, speech, self.clock())
        if (
            status["state"] != handoff["origin_condition"]
            or not status["frozen"]
            or any(segment["outbox_state"] != "dead" for segment in status["segments"])
        ):
            raise StoreError("HANDOFF_ORIGIN_MAY_HAVE_SENT")
        origin_evidence = EvidenceRef(
            id=handoff["origin_evidence_id"], revision=handoff["origin_revision"]
        )
        origin = self._origin(conn, speech, origin_evidence)
        if (origin["account_id"], origin["binding_revision"], origin["person_id"]) != (
            handoff["origin_account_id"],
            handoff["origin_binding_revision"],
            handoff["person_id"],
        ):
            raise StoreError("HANDOFF_ORIGIN_STALE")
        self._validate_target(conn, handoff, speech, origin, origin_evidence)

    def status(self, speech_id):
        """Return the original, one body slot and one reminder slot for action diagnostics."""
        conn = self.repository.connection
        paths = []
        for handoff in conn.execute(
            "SELECT * FROM yy_channel_handoffs WHERE origin_speech_id=? ORDER BY created_at,kind",
            (speech_id,),
        ):
            target = self._speech(conn, handoff["speech_id"])
            reason_code = None
            if target["state"] != "confirmed":
                try:
                    self._validate_handoff(conn, handoff)
                except StoreError as error:
                    reason_code = error.code
            paths.append(
                {
                    "speech_id": handoff["speech_id"],
                    "kind": handoff["kind"],
                    "target_scope": handoff["target_scope"],
                    "origin_condition": handoff["origin_condition"],
                    "created_at": handoff["created_at"],
                    "state": target["state"],
                    "reason_code": reason_code,
                    "segments": self._original_delivery(conn, target, self.clock())[
                        "segments"
                    ],
                }
            )
        return {
            "origin": self.origin_status(speech_id),
            "paths": paths,
            "reminder_count": sum(path["kind"] == "group_reminder" for path in paths),
        }
