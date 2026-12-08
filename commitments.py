"""Track explicit promises separately from ordinary desires and delivery drafts."""

import hashlib
import json
import unicodedata
from typing import Literal
from uuid import uuid4
from zoneinfo import ZoneInfo

from pydantic import Field, JsonValue, StrictBool, StrictInt, StrictStr, model_validator

from .contracts import Actor, EvidenceRef, RecipientRef, ScopeKey, StrictContract
from .memory.links import link_evidence
from .store import Repository, StoreError


class CommitmentSpec(StrictContract):
    command_id: StrictStr
    expected_revision: StrictInt = Field(default=0, ge=0, le=0)
    scope: StrictStr
    recipient: RecipientRef
    commitment_group_id: StrictStr | None = Field(
        default=None, min_length=1, max_length=128
    )
    cancellation_authority_ref: StrictStr | None = Field(
        default=None, min_length=1, max_length=1024
    )
    deliverable: StrictStr = Field(min_length=1, max_length=512)
    quote: StrictStr = Field(min_length=1, max_length=512)
    due_at: StrictInt | None = Field(default=None, ge=1)
    timezone: StrictStr = Field(default="Asia/Shanghai", min_length=1, max_length=64)
    source_speech_id: StrictStr | None = None
    source_evidence_id: StrictStr | None = None
    evidence_refs: tuple[EvidenceRef, ...] = Field(default=(), max_length=48)
    self_attributed: StrictBool = False

    @model_validator(mode="after")
    def one_source(self):
        """Require exactly one declaration source; evidence is never inferred."""
        if bool(self.source_speech_id) == bool(self.source_evidence_id):
            raise ValueError("EXACTLY_ONE_SOURCE_REQUIRED")
        return self


class FulfillmentProof(StrictContract):
    """Propose evidence for code verification; this contract grants no fulfillment."""

    commitment_id: StrictStr = Field(min_length=1, max_length=128)
    proof_kind: Literal[
        "read_observation",
        "analysis_delivery",
        "file_delivery",
        "external_action",
        "recipient_acceptance",
    ]
    evidence_refs: tuple[EvidenceRef, ...] = Field(min_length=1, max_length=48)
    target: dict[StrictStr, JsonValue]
    account_ref: StrictStr = Field(min_length=1, max_length=1024)
    deliverable_ref: StrictStr = Field(min_length=1, max_length=1024)
    verifier_version: StrictStr = Field(min_length=1, max_length=128)


class Commitments:
    """Own promise registration, delivery activation and local deadline risk.

    Args:
        repository: Unified state.
        clock: Injected UTC millisecond clock.
        payloads: Scoped evidence body store.
    """

    def __init__(self, repository, clock, payloads, *, authority_verifier=None):
        self.repository, self.clock, self.payloads = repository, clock, payloads
        self.authority_verifier = authority_verifier

    def register(self, spec: CommitmentSpec) -> dict:
        """Register a validated self-declaration without treating submission as delivery.

        Args:
            spec: Structured thinking result tied to an exact own utterance span.

        Returns:
            Promise reference. Unknown attribution stays candidate; it is not active.
        """
        self.repository.require_ready()
        return self.repository.command(
            spec.command_id,
            spec.model_dump(mode="json"),
            lambda conn: self._register_in_transaction(conn, spec),
        )

    def _register_in_transaction(self, conn, spec):
        """Register inside a caller-owned transaction, including renegotiation.

        Args:
            conn: Active unified write transaction.
            spec: Fully validated replacement or initial declaration.

        Returns:
            Persisted promise reference without opening a nested command.
        """
        scope = ScopeKey.parse(spec.scope)
        if spec.recipient.scope != spec.scope:
            raise StoreError("SCOPE_DENIED")
        recipient_ref_json = json.dumps(
            spec.recipient.model_dump(), ensure_ascii=False, separators=(",", ":")
        )
        try:
            ZoneInfo(spec.timezone)
        except (ValueError, KeyError) as error:
            raise StoreError("INVALID_TIMEZONE") from error
        normalized = " ".join(unicodedata.normalize("NFKC", spec.deliverable).split())
        if not normalized:
            raise StoreError("INVALID_INPUT")
        source_key = (
            ("speech:" + spec.source_speech_id)
            if spec.source_speech_id
            else ("evidence:" + spec.source_evidence_id)
        )
        summary = hashlib.sha256(normalized.encode()).hexdigest()

        previous = conn.execute(
            "SELECT * FROM yy_commitments WHERE scope=? AND source_key=? AND recipient_ref_json=? AND summary_digest=?",
            (spec.scope, source_key, recipient_ref_json, summary),
        ).fetchone()
        if previous:
            if (
                previous["due_at"] != spec.due_at
                or previous["timezone"] != spec.timezone
                or previous["commitment_group_id"] != spec.commitment_group_id
                or previous["cancellation_authority_ref"]
                != spec.cancellation_authority_ref
            ):
                raise StoreError("IDEMPOTENCY_CONFLICT")
            return {
                "id": previous["id"],
                "revision": previous["revision"],
                "state": previous["state"],
                "duplicate": True,
            }
        self_id = Actor(
            platform_instance=scope.platform_instance,
            account_id=scope.bot_account,
            kind="bot",
        ).key
        if spec.recipient.kind == "person":
            if spec.recipient.id == self_id:
                raise StoreError("SELF_DESIRE_NOT_COMMITMENT")
            if not conn.execute(
                "SELECT 1 FROM yy_evidence WHERE scope=? AND actor_id=? AND status='active' AND json_extract(actor_json,'$.kind')='member'",
                (spec.scope, spec.recipient.id),
            ).fetchone():
                raise StoreError("UNKNOWN_RECIPIENT")
        if spec.cancellation_authority_ref is not None:
            # Membership alone never grants authority over the whole group.
            if (
                spec.recipient.kind != "group"
                or self.authority_verifier is None
                or self.authority_verifier(
                    spec.scope, spec.cancellation_authority_ref, None
                )
                is not True
            ):
                raise StoreError("UNKNOWN_AUTHORITY")
        refs = list(spec.evidence_refs)
        if spec.source_speech_id:
            speech = conn.execute(
                "SELECT * FROM yy_speeches WHERE id=? AND scope=?",
                (spec.source_speech_id, spec.scope),
            ).fetchone()
            if speech is None:
                raise StoreError("SCOPE_DENIED")
            if speech["purpose"] not in {"direct", "proactive"}:
                raise StoreError("NOT_SELF_DECLARATION")
            text = "".join(
                row[0]
                for row in conn.execute(
                    "SELECT text FROM yy_speech_segments WHERE speech_id=? ORDER BY segment_no",
                    (spec.source_speech_id,),
                )
            )
            state = "pending_delivery"
            if (
                speech["state"] == "confirmed"
                and conn.execute(
                    "SELECT 1 FROM yy_delivery_receipts r JOIN yy_delivery_attempts a ON a.id=r.attempt_id JOIN yy_evidence e ON e.id=r.evidence_id WHERE a.speech_id=? AND r.kind='confirmed' AND e.scope=? AND e.status='active'",
                    (speech["id"], spec.scope),
                ).fetchone()
            ):
                state = "active"
            elif speech["state"] in {"failed", "stale", "suppressed"}:
                state = "rejected"
            refs.extend(
                EvidenceRef.model_validate(ref)
                for ref in json.loads(speech["source_refs_json"])
            )
            if state == "active":
                refs.extend(
                    EvidenceRef(id=row["id"], revision=row["revision"])
                    for row in conn.execute(
                        "SELECT e.id,e.revision FROM yy_delivery_receipts r JOIN yy_delivery_attempts a ON a.id=r.attempt_id JOIN yy_evidence e ON e.id=r.evidence_id WHERE a.speech_id=? AND r.kind='confirmed' AND e.scope=? AND e.status='active'",
                        (speech["id"], spec.scope),
                    )
                )
        else:
            source = conn.execute(
                "SELECT * FROM yy_evidence WHERE id=? AND scope=? AND status='active'",
                (spec.source_evidence_id, spec.scope),
            ).fetchone()
            if source is None:
                raise StoreError("SCOPE_DENIED")
            actor = Actor.model_validate_json(source["actor_json"])
            if (
                actor.kind != "bot"
                or actor.account_id != scope.bot_account
                or actor.platform_instance != scope.platform_instance
                or source["kind"] != "message"
            ):
                raise StoreError("NOT_SELF_DECLARATION")
            text = self.payloads.read(source["payload_ref"], scope=spec.scope)
            state = "active" if source["external_id"] else "candidate"
            refs.append(EvidenceRef(id=source["id"], revision=source["revision"]))
        if spec.quote not in text:
            raise StoreError("INVALID_SOURCE_SPAN")
        for ref in refs:
            if not conn.execute(
                "SELECT 1 FROM yy_evidence WHERE id=? AND scope=? AND revision=? AND status='active'",
                (ref.id, spec.scope, ref.revision),
            ).fetchone():
                raise StoreError("STALE_CONTEXT")
        if not spec.self_attributed:
            state = "candidate"
        identity, now = str(uuid4()), self.clock()
        check_at = (
            min(now + 60000, spec.due_at) if spec.due_at is not None else now + 60000
        )
        conn.execute(
            "INSERT INTO yy_commitments(id,revision,created_at,updated_at,scope,recipient_id,deliverable,state,due_at,timezone,source_speech_id,source_evidence_id,next_check_at,source_key,summary_digest,recipient_ref_json,recipient_classification,commitment_group_id,cancellation_authority_ref) VALUES(?,1,?,?,?,?,?,?,?,?,?,?,?,?,?,?,'verified',?,?)",
            (
                identity,
                now,
                now,
                spec.scope,
                spec.recipient.id,
                spec.deliverable,
                state,
                spec.due_at,
                spec.timezone,
                spec.source_speech_id,
                spec.source_evidence_id,
                check_at,
                source_key,
                summary,
                recipient_ref_json,
                spec.commitment_group_id,
                spec.cancellation_authority_ref,
            ),
        )
        for ref in refs:
            link_evidence(
                conn,
                owner_kind="commitment",
                owner_id=identity,
                evidence_id=ref.id,
                relation="source",
            )
        conn.execute(
            "INSERT INTO yy_audit VALUES(?,?,?,?,?,?,?,?,?,?)",
            (
                str(uuid4()),
                spec.command_id,
                "commitment",
                identity,
                None,
                state,
                "REGISTERED",
                "core",
                now,
                "",
            ),
        )
        return {"id": identity, "revision": 1, "state": state, "duplicate": False}

    @staticmethod
    def sync_delivery(conn, speech_id, now) -> int:
        """Activate pending promises only from the parent's confirmed receipt state.

        Args:
            conn: Existing delivery receipt or startup recovery transaction.
            speech_id: Exact parent speech.
            now: Injected UTC milliseconds.

        Returns:
            Number activated. Partial, submitted, uncertain and read-only drafts do not activate.
        """
        speech = conn.execute(
            "SELECT * FROM yy_speeches WHERE id=?", (speech_id,)
        ).fetchone()
        if speech is None or speech["state"] != "confirmed":
            return 0
        receipts = conn.execute(
            "SELECT DISTINCT r.evidence_id FROM yy_delivery_receipts r JOIN yy_delivery_attempts a ON a.id=r.attempt_id JOIN yy_evidence e ON e.id=r.evidence_id WHERE a.speech_id=? AND r.kind='confirmed' AND e.scope=? AND e.status='active'",
            (speech_id, speech["scope"]),
        ).fetchall()
        if not receipts:
            return 0
        rows = conn.execute(
            "SELECT * FROM yy_commitments WHERE source_speech_id=? AND scope=? AND state='pending_delivery'",
            (speech_id, speech["scope"]),
        ).fetchall()
        for row in rows:
            revision = Repository.compare_and_swap(
                conn,
                table="yy_commitments",
                entity_id=row["id"],
                expected_revision=row["revision"],
                now_ms=now,
                changes={
                    "state": "active",
                    "next_check_at": min(now + 60000, row["due_at"])
                    if row["due_at"] is not None
                    else now + 60000,
                },
            )
            for receipt in receipts:
                link_evidence(
                    conn,
                    owner_kind="commitment",
                    owner_id=row["id"],
                    evidence_id=receipt["evidence_id"],
                    relation="delivery",
                )
            conn.execute(
                "INSERT INTO yy_audit VALUES(?,?,?,?,?,?,?,?,?,?)",
                (
                    str(uuid4()),
                    "commitment-delivery:" + row["id"] + ":" + str(revision),
                    "commitment",
                    row["id"],
                    "pending_delivery",
                    "active",
                    "DELIVERY_CONFIRMED",
                    "core",
                    now,
                    "",
                ),
            )
        return len(rows)

    def recover(self) -> int:
        """Reconcile durable delivery receipts after deletion replay, without sending.

        Returns:
            Number of promises activated from existing confirmed source speeches.
        """
        with self.repository.transaction() as conn:
            ids = [
                row[0]
                for row in conn.execute(
                    "SELECT DISTINCT source_speech_id FROM yy_commitments WHERE state='pending_delivery' AND source_speech_id IS NOT NULL"
                )
            ]
            return sum(
                self.sync_delivery(conn, speech_id, self.clock()) for speech_id in ids
            )

    def check_due(self) -> list[dict]:
        """Persist deadline risk; uncertain declarations stay pending, never cancelled.

        Returns:
            Scope-bound metadata requiring attention. Unknown deadlines remain NULL.
        """
        self.repository.require_ready()
        results = []
        now = self.clock()
        with self.repository.transaction() as conn:
            rows = conn.execute(
                "SELECT * FROM yy_commitments WHERE (state IN ('active','overdue','pending_delivery','candidate') OR (state='failed' AND NOT EXISTS(SELECT 1 FROM yy_speeches s WHERE s.id=notification_speech_id AND s.state='confirmed'))) AND next_check_at<=?",
                (now,),
            ).fetchall()
            for row in rows:
                state = (
                    "overdue"
                    if row["state"] == "active"
                    and row["due_at"] is not None
                    and row["due_at"] <= now
                    else row["state"]
                )
                risk = (
                    row["state"] == "failed"
                    or row["source_invalidated"]
                    or row["due_at"] is None
                    or row["due_at"] <= now
                )
                revision = Repository.compare_and_swap(
                    conn,
                    table="yy_commitments",
                    entity_id=row["id"],
                    expected_revision=row["revision"],
                    now_ms=now,
                    changes={"state": state, "next_check_at": now + 60000},
                )
                if risk:
                    reason = (
                        "FAILURE_NOTICE_PENDING"
                        if state == "failed"
                        else "SOURCE_DELETED"
                        if row["source_invalidated"]
                        else "DEADLINE_UNSPECIFIED"
                        if row["due_at"] is None
                        else "CANDIDATE_REVIEW_DUE"
                        if state == "candidate"
                        else "PENDING_DELIVERY_DUE"
                        if state == "pending_delivery"
                        else "OVERDUE"
                    )
                    results.append(
                        {
                            "id": row["id"],
                            "scope": row["scope"],
                            "state": state,
                            "revision": revision,
                            "due_at": row["due_at"],
                            "reason_code": reason,
                        }
                    )
                if state != row["state"]:
                    conn.execute(
                        "INSERT INTO yy_audit VALUES(?,?,?,?,?,?,?,?,?,?)",
                        (
                            str(uuid4()),
                            "commitment-due:" + row["id"] + ":" + str(revision),
                            "commitment",
                            row["id"],
                            row["state"],
                            state,
                            "DEADLINE_PASSED",
                            "core",
                            now,
                            "",
                        ),
                    )
        return results

    def submit_proof(
        self, *, command_id, scope, expected_revision, proof: FulfillmentProof
    ) -> dict:
        """Verify the narrowly normalized subtitle-read obligation against actual evidence.

        Args:
            command_id: Immutable proof submission.
            scope: Original commitment audience.
            expected_revision: Current active/overdue commitment revision.
            proof: Candidate proof; unsupported or unnormalized requirements fail closed.

        Returns:
            Fulfilled metadata only for ``阅读指定中文字幕：<BV>`` and full observed track.
            Delivery, frames, analysis, files and external-action promises are unsupported.
        """
        from .adapters.bilibili_read import VideoObservation, VideoTarget

        self.repository.require_ready()
        if (
            type(expected_revision) is not int
            or expected_revision < 1
            or proof.proof_kind != "read_observation"
            or proof.verifier_version != "read_observation.subtitle.v1"
        ):
            raise StoreError("FULFILLMENT_VERIFIER_UNAVAILABLE")
        target = VideoTarget.model_validate(proof.target)

        def apply(conn):
            commitment = conn.execute(
                "SELECT * FROM yy_commitments WHERE id=? AND scope=?",
                (proof.commitment_id, scope),
            ).fetchone()
            if (
                commitment is None
                or commitment["state"] not in {"active", "overdue"}
                or commitment["source_invalidated"]
            ):
                raise StoreError("INVALID_TRANSITION")
            if commitment["revision"] != expected_revision:
                raise StoreError("REVISION_CONFLICT")
            # Exact normalized requirements avoid guessing whether prose meant frames,
            # full analysis, delivery to the recipient, or additional external action.
            if commitment["deliverable"] != "阅读指定中文字幕：" + target.resource_id:
                raise StoreError("FULFILLMENT_REQUIREMENTS_UNVERIFIED")
            if commitment["source_speech_id"]:
                declaration = "".join(
                    item[0]
                    for item in conn.execute(
                        "SELECT g.text FROM yy_speech_segments g JOIN yy_speeches s ON s.id=g.speech_id WHERE s.id=? AND s.scope=? AND s.state='confirmed' ORDER BY g.segment_no",
                        (commitment["source_speech_id"], scope),
                    )
                )
            else:
                source = conn.execute(
                    "SELECT payload_ref FROM yy_evidence WHERE id=? AND scope=? AND status='active'",
                    (commitment["source_evidence_id"], scope),
                ).fetchone()
                declaration = (
                    self.payloads.read(source["payload_ref"], scope=scope)
                    if source
                    else ""
                )
            if declaration != "我答应" + commitment["deliverable"]:
                raise StoreError("FULFILLMENT_REQUIREMENTS_UNVERIFIED")
            task = conn.execute(
                "SELECT * FROM yy_tasks WHERE id=? AND scope=? AND origin='commitment' AND origin_id=? AND state='succeeded' AND source_invalidated=0",
                (proof.deliverable_ref, scope, proof.commitment_id),
            ).fetchone()
            if task is None or commitment["task_id"] != task["id"]:
                raise StoreError("FULFILLMENT_TASK_MISMATCH")
            spec = json.loads(task["spec_json"])
            dispatch = conn.execute(
                "SELECT * FROM yy_task_dispatches WHERE task_id=?", (task["id"],)
            ).fetchone()
            step = conn.execute(
                "SELECT * FROM yy_task_steps WHERE task_id=? AND step_no=0",
                (task["id"],),
            ).fetchone()
            if (
                dispatch is None
                or step is None
                or step["capability_id"] != "bilibili.read_subtitle.v1"
                or dispatch["capability_version"] != 1
                or spec["account_ref"] != proof.account_ref
                or dispatch["account_ref"] != proof.account_ref
                or spec["target"] != target.model_dump(mode="json")
            ):
                raise StoreError("FULFILLMENT_TARGET_OR_ACCOUNT_MISMATCH")
            candidate = conn.execute(
                "SELECT * FROM yy_task_candidates WHERE task_id=? AND state='candidate'",
                (task["id"],),
            ).fetchone()
            if candidate is None:
                raise StoreError("FULFILLMENT_EVIDENCE_MISSING")
            refs = {ref.id: ref.revision for ref in proof.evidence_refs}
            if (
                len(refs) != len(proof.evidence_refs)
                or candidate["evidence_id"] not in refs
            ):
                raise StoreError("FULFILLMENT_EVIDENCE_MISSING")
            for ref in proof.evidence_refs:
                if not conn.execute(
                    "SELECT 1 FROM yy_evidence WHERE id=? AND scope=? AND revision=? AND status='active'",
                    (ref.id, scope, ref.revision),
                ).fetchone():
                    raise StoreError("STALE_CONTEXT")
            evidence = conn.execute(
                "SELECT * FROM yy_evidence WHERE id=? AND scope=? AND source_type='executor' AND kind='tool_result' AND status='active'",
                (candidate["evidence_id"], scope),
            ).fetchone()
            if (
                evidence is None
                or step["result_ref"] != evidence["id"]
                or not conn.execute(
                    "SELECT 1 FROM yy_task_events WHERE task_id=? AND evidence_id=?",
                    (task["id"], evidence["id"]),
                ).fetchone()
            ):
                raise StoreError("FULFILLMENT_EVIDENCE_MISSING")
            event = json.loads(self.payloads.read(evidence["payload_ref"], scope=scope))
            observation = VideoObservation.model_validate_json(
                json.dumps(event.get("result"), ensure_ascii=False, allow_nan=False)
            )
            if (
                event.get("status") != "succeeded"
                or event.get("task_id") != task["id"]
                or event.get("remote_run_id") != task["remote_run_id"]
                or event.get("account_identity") != dispatch["account_identity"]
                or event.get("account_ref") != proof.account_ref
                or event.get("target") != proof.target
            ):
                raise StoreError("FULFILLMENT_TARGET_OR_ACCOUNT_MISMATCH")
            if (
                observation.bvid != target.resource_id
                or "subtitles" not in observation.sources
                or observation.truncated
                or observation.coverage != "selected_subtitle_track"
                or not observation.subtitle_language
                or not observation.subtitle_language.startswith("zh")
                or not observation.text.strip()
                or hashlib.sha256(observation.text.encode()).hexdigest()
                != observation.text_digest
            ):
                raise StoreError("OBSERVATION_RANGE_INSUFFICIENT")
            digest = hashlib.sha256(proof.model_dump_json().encode()).hexdigest()
            conn.execute(
                "INSERT INTO yy_commitment_proofs VALUES(?,?,?,?,?,?,?)",
                (
                    str(uuid4()),
                    proof.commitment_id,
                    proof.proof_kind,
                    digest,
                    proof.verifier_version,
                    evidence["id"],
                    task["id"],
                ),
            )
            for ref in proof.evidence_refs:
                link_evidence(
                    conn,
                    owner_kind="commitment",
                    owner_id=proof.commitment_id,
                    evidence_id=ref.id,
                    relation="result",
                )
            revision = Repository.compare_and_swap(
                conn,
                table="yy_commitments",
                entity_id=proof.commitment_id,
                expected_revision=expected_revision,
                now_ms=self.clock(),
                changes={"state": "fulfilled", "fulfillment_ref": evidence["id"]},
            )
            conn.execute(
                "INSERT INTO yy_audit VALUES(?,?,?,?,?,?,?,?,?,?)",
                (
                    str(uuid4()),
                    command_id,
                    "commitment",
                    proof.commitment_id,
                    commitment["state"],
                    "fulfilled",
                    "SUBTITLE_READ_VERIFIED",
                    "core",
                    self.clock(),
                    digest,
                ),
            )
            return {
                "id": proof.commitment_id,
                "revision": revision,
                "state": "fulfilled",
                "proof_evidence_id": evidence["id"],
            }

        return self.repository.command(
            command_id,
            {
                "scope": scope,
                "expected_revision": expected_revision,
                "proof": proof.model_dump(mode="json"),
            },
            apply,
        )

    def renegotiate(
        self,
        *,
        command_id,
        scope,
        commitment_id,
        expected_revision,
        replacement: CommitmentSpec,
        consent_ref: EvidenceRef | None = None,
    ) -> dict:
        """Atomically replace an agreement only after exact delivered terms and consent.

        Args:
            command_id: Immutable negotiation command.
            scope: Original audience; destination changes are unsupported here.
            commitment_id: Old promise whose original deadline must survive.
            expected_revision: Current old promise revision.
            replacement: Full new declaration, including recipient, scope and conditions.
            consent_ref: Original authorized ``同意改期：<canonical terms JSON>`` message.

        Returns:
            Durable proposal, or atomically linked old/new promises after consent.
        """
        self.repository.require_ready()
        if (
            type(expected_revision) is not int
            or expected_revision < 1
            or replacement.scope != scope
            or not replacement.self_attributed
            or not replacement.source_speech_id
        ):
            raise StoreError("INVALID_INPUT")
        terms = json.dumps(
            {
                "recipient": replacement.recipient.model_dump(),
                "deliverable": replacement.deliverable,
                "due_at": replacement.due_at,
                "timezone": replacement.timezone,
            },
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
        )

        def apply(conn):
            old = conn.execute(
                "SELECT * FROM yy_commitments WHERE id=? AND scope=?",
                (commitment_id, scope),
            ).fetchone()
            if (
                old is None
                or old["state"] not in {"active", "overdue"}
                or old["source_invalidated"]
                or not old["recipient_ref_json"]
            ):
                raise StoreError("INVALID_TRANSITION")
            if old["revision"] != expected_revision:
                raise StoreError("REVISION_CONFLICT")
            if (
                RecipientRef.model_validate_json(old["recipient_ref_json"])
                != replacement.recipient
            ):
                raise StoreError("SCOPE_DENIED")
            speech = conn.execute(
                "SELECT * FROM yy_speeches WHERE id=? AND scope=? AND purpose IN ('direct','proactive')",
                (replacement.source_speech_id, scope),
            ).fetchone()
            if speech is None:
                raise StoreError("SCOPE_DENIED")
            text = "".join(
                part[0]
                for part in conn.execute(
                    "SELECT text FROM yy_speech_segments WHERE speech_id=? ORDER BY segment_no",
                    (speech["id"],),
                )
            )
            if terms not in text or replacement.quote not in text:
                raise StoreError("EXACT_NEW_TERMS_REQUIRED")
            for ref in [
                *replacement.evidence_refs,
                *(
                    EvidenceRef.model_validate(ref)
                    for ref in json.loads(speech["source_refs_json"])
                ),
            ]:
                if not conn.execute(
                    "SELECT 1 FROM yy_evidence WHERE id=? AND scope=? AND revision=? AND status='active'",
                    (ref.id, scope, ref.revision),
                ).fetchone():
                    raise StoreError("STALE_CONTEXT")
                link_evidence(
                    conn,
                    owner_kind="commitment",
                    owner_id=commitment_id,
                    evidence_id=ref.id,
                    relation="supports",
                )
            receipt = conn.execute(
                "SELECT e.id,e.ingest_seq FROM yy_delivery_receipts r JOIN yy_delivery_attempts a ON a.id=r.attempt_id JOIN yy_evidence e ON e.id=r.evidence_id WHERE a.speech_id=? AND r.kind='confirmed' AND e.scope=? AND e.status='active' ORDER BY e.ingest_seq DESC LIMIT 1",
                (speech["id"], scope),
            ).fetchone()
            reason = (
                "TERMS_DELIVERY_PENDING"
                if speech["state"] != "confirmed" or receipt is None
                else "RECIPIENT_CONSENT_REQUIRED"
            )
            authorized = False
            if consent_ref is not None:
                evidence = conn.execute(
                    "SELECT * FROM yy_evidence WHERE id=? AND revision=? AND scope=? AND status='active' AND kind='message'",
                    (consent_ref.id, consent_ref.revision, scope),
                ).fetchone()
                if evidence is None:
                    raise StoreError("SCOPE_DENIED")
                actor = Actor.model_validate_json(evidence["actor_json"])
                # Consent must follow delivery of the exact terms, not an old generic agreement.
                if (
                    actor.kind != "member"
                    or self.payloads.read(evidence["payload_ref"], scope=scope).strip()
                    != "同意改期：" + terms
                ):
                    raise StoreError("EXPLICIT_CONSENT_REQUIRED")
                if (
                    receipt is not None
                    and evidence["ingest_seq"] <= receipt["ingest_seq"]
                ):
                    raise StoreError("CONSENT_PRECEDES_TERMS")
                authorized = (
                    replacement.recipient.kind == "person"
                    and actor.key == replacement.recipient.id
                )
                if (
                    replacement.recipient.kind == "group"
                    and old["cancellation_authority_ref"]
                    and self.authority_verifier is not None
                ):
                    authorized = (
                        self.authority_verifier(
                            scope, old["cancellation_authority_ref"], actor.key
                        )
                        is True
                    )
                link_evidence(
                    conn,
                    owner_kind="commitment",
                    owner_id=commitment_id,
                    evidence_id=evidence["id"],
                    relation="supports",
                )
            accepted = authorized and reason != "TERMS_DELIVERY_PENDING"
            request_id = str(uuid4())
            conn.execute(
                "INSERT INTO yy_commitment_requests VALUES(?,?,?,?,?,?,?)",
                (
                    request_id,
                    commitment_id,
                    "renegotiate",
                    consent_ref.id if consent_ref else None,
                    "accepted" if accepted else "pending",
                    "TERMS_ACCEPTED" if accepted else reason,
                    self.clock(),
                ),
            )
            conn.execute(
                "INSERT INTO yy_commitment_renegotiations VALUES(?,?)",
                (request_id, replacement.model_dump_json()),
            )
            if not accepted:
                return {
                    "id": commitment_id,
                    "revision": old["revision"],
                    "state": old["state"],
                    "request_id": request_id,
                    "pending": True,
                }
            new = self._register_in_transaction(conn, replacement)
            if new["id"] == commitment_id or new["state"] != "active":
                raise StoreError("INVALID_REPLACEMENT")
            link_evidence(
                conn,
                owner_kind="commitment",
                owner_id=new["id"],
                evidence_id=consent_ref.id,
                relation="supports",
            )
            revision = Repository.compare_and_swap(
                conn,
                table="yy_commitments",
                entity_id=commitment_id,
                expected_revision=expected_revision,
                now_ms=self.clock(),
                changes={"state": "renegotiated", "renegotiated_to_id": new["id"]},
            )
            conn.execute(
                "INSERT INTO yy_audit VALUES(?,?,?,?,?,?,?,?,?,?)",
                (
                    str(uuid4()),
                    command_id,
                    "commitment",
                    commitment_id,
                    old["state"],
                    "renegotiated",
                    "TERMS_ACCEPTED",
                    actor.key,
                    self.clock(),
                    "",
                ),
            )
            return {
                "id": commitment_id,
                "revision": revision,
                "state": "renegotiated",
                "replacement_id": new["id"],
                "request_id": request_id,
                "pending": False,
            }

        return self.repository.command(
            command_id,
            {
                "scope": scope,
                "commitment_id": commitment_id,
                "expected_revision": expected_revision,
                "replacement": replacement.model_dump(mode="json"),
                "consent_ref": consent_ref.model_dump() if consent_ref else None,
            },
            apply,
        )

    def fail(
        self,
        *,
        command_id,
        scope,
        commitment_id,
        expected_revision,
        reason,
        evidence_refs: tuple[EvidenceRef, ...],
        notification_speech_id,
    ) -> dict:
        """Record inability without erasing the outstanding notification obligation.

        Args:
            command_id: Immutable core decision ID.
            scope: Original audience.
            commitment_id: Active promise being failed.
            expected_revision: Current promise revision.
            reason: Explicit bounded reason retained in the ledger.
            evidence_refs: Active scoped basis for the core decision.
            notification_speech_id: Persisted notification to the original audience.

        Returns:
            Failed status and whether confirmed notification remains outstanding.
        """
        self.repository.require_ready()
        if (
            type(expected_revision) is not int
            or expected_revision < 1
            or not isinstance(reason, str)
            or not reason.strip()
            or len(reason) > 512
            or not evidence_refs
            or len(evidence_refs) > 48
        ):
            raise StoreError("INVALID_INPUT")

        def apply(conn):
            row = conn.execute(
                "SELECT * FROM yy_commitments WHERE id=? AND scope=?",
                (commitment_id, scope),
            ).fetchone()
            if (
                row is None
                or row["state"] not in {"active", "overdue"}
                or row["source_invalidated"]
            ):
                raise StoreError("INVALID_TRANSITION")
            speech = conn.execute(
                "SELECT * FROM yy_speeches WHERE id=? AND scope=?",
                (notification_speech_id, scope),
            ).fetchone()
            if speech is None or speech["state"] in {"failed", "stale", "suppressed"}:
                raise StoreError("NOTIFICATION_REQUIRED")
            text = "".join(
                part[0]
                for part in conn.execute(
                    "SELECT text FROM yy_speech_segments WHERE speech_id=? ORDER BY segment_no",
                    (notification_speech_id,),
                )
            )
            # This deterministic path cannot infer inability from model prose.
            if text != "无法履行承诺：" + row["deliverable"] + "。原因：" + reason:
                raise StoreError("EXPLICIT_FAILURE_REQUIRED")
            for ref in evidence_refs:
                if not conn.execute(
                    "SELECT 1 FROM yy_evidence WHERE id=? AND scope=? AND revision=? AND status='active'",
                    (ref.id, scope, ref.revision),
                ).fetchone():
                    raise StoreError("STALE_CONTEXT")
                link_evidence(
                    conn,
                    owner_kind="commitment",
                    owner_id=commitment_id,
                    evidence_id=ref.id,
                    relation="supports",
                )
            revision = Repository.compare_and_swap(
                conn,
                table="yy_commitments",
                entity_id=commitment_id,
                expected_revision=expected_revision,
                now_ms=self.clock(),
                changes={
                    "state": "failed",
                    "failure_reason": reason,
                    "notification_speech_id": notification_speech_id,
                    "next_check_at": self.clock(),
                },
            )
            conn.execute(
                "INSERT INTO yy_audit VALUES(?,?,?,?,?,?,?,?,?,?)",
                (
                    str(uuid4()),
                    command_id,
                    "commitment",
                    commitment_id,
                    row["state"],
                    "failed",
                    "UNABLE_TO_FULFILL",
                    "core",
                    self.clock(),
                    "",
                ),
            )
            return {
                "id": commitment_id,
                "revision": revision,
                "state": "failed",
                "notification_pending": speech["state"] != "confirmed",
            }

        return self.repository.command(
            command_id,
            {
                "scope": scope,
                "commitment_id": commitment_id,
                "expected_revision": expected_revision,
                "reason": reason,
                "evidence_refs": [ref.model_dump() for ref in evidence_refs],
                "notification_speech_id": notification_speech_id,
            },
            apply,
        )

    def request_cancellation(
        self,
        *,
        command_id,
        scope,
        commitment_id,
        expected_revision,
        evidence_ref: EvidenceRef,
    ) -> dict:
        """Accept a deterministic cancellation statement from the actual recipient.

        Args:
            command_id: Immutable request ID.
            scope: Original audience, never a new disclosure destination.
            commitment_id: Exact promise being cancelled.
            expected_revision: Current promise revision.
            evidence_ref: Original message containing ``取消承诺：<full deliverable>``.

        Returns:
            Cancelled promise or a durable pending request when authority is unknown.
        """
        self.repository.require_ready()

        def apply(conn):
            row = conn.execute(
                "SELECT * FROM yy_commitments WHERE id=? AND scope=?",
                (commitment_id, scope),
            ).fetchone()
            if (
                row is None
                or row["state"] not in {"active", "overdue"}
                or row["source_invalidated"]
            ):
                raise StoreError("INVALID_TRANSITION")
            if (
                type(expected_revision) is not int
                or row["revision"] != expected_revision
            ):
                raise StoreError("REVISION_CONFLICT")
            evidence = conn.execute(
                "SELECT * FROM yy_evidence WHERE id=? AND revision=? AND scope=? AND status='active' AND kind='message'",
                (evidence_ref.id, evidence_ref.revision, scope),
            ).fetchone()
            if evidence is None:
                raise StoreError("SCOPE_DENIED")
            actor = Actor.model_validate_json(evidence["actor_json"])
            if (
                actor.kind != "member"
                or self.payloads.read(evidence["payload_ref"], scope=scope).strip()
                != "取消承诺：" + row["deliverable"]
            ):
                raise StoreError("EXPLICIT_CANCELLATION_REQUIRED")
            recipient = (
                RecipientRef.model_validate_json(row["recipient_ref_json"])
                if row["recipient_ref_json"]
                else None
            )
            authorized = bool(
                recipient and recipient.kind == "person" and recipient.id == actor.key
            )
            if (
                recipient
                and recipient.kind == "group"
                and row["cancellation_authority_ref"]
                and self.authority_verifier is not None
            ):
                authorized = (
                    self.authority_verifier(
                        scope, row["cancellation_authority_ref"], actor.key
                    )
                    is True
                )
            request_id = str(uuid4())
            conn.execute(
                "INSERT INTO yy_commitment_requests VALUES(?,?,?,?,?,?,?)",
                (
                    request_id,
                    commitment_id,
                    "cancel",
                    evidence_ref.id,
                    "accepted" if authorized else "pending",
                    "RECIPIENT_CANCELLED" if authorized else "AUTHORITY_UNVERIFIED",
                    self.clock(),
                ),
            )
            link_evidence(
                conn,
                owner_kind="commitment",
                owner_id=commitment_id,
                evidence_id=evidence_ref.id,
                relation="supports",
            )
            if not authorized:
                return {
                    "id": commitment_id,
                    "revision": row["revision"],
                    "state": row["state"],
                    "request_id": request_id,
                    "pending": True,
                }
            revision = Repository.compare_and_swap(
                conn,
                table="yy_commitments",
                entity_id=commitment_id,
                expected_revision=expected_revision,
                now_ms=self.clock(),
                changes={"state": "cancelled"},
            )
            conn.execute(
                "INSERT INTO yy_audit VALUES(?,?,?,?,?,?,?,?,?,?)",
                (
                    str(uuid4()),
                    command_id,
                    "commitment",
                    commitment_id,
                    row["state"],
                    "cancelled",
                    "RECIPIENT_CANCELLED",
                    actor.key,
                    self.clock(),
                    "",
                ),
            )
            return {
                "id": commitment_id,
                "revision": revision,
                "state": "cancelled",
                "request_id": request_id,
                "pending": False,
            }

        return self.repository.command(
            command_id,
            {
                "scope": scope,
                "commitment_id": commitment_id,
                "expected_revision": expected_revision,
                "evidence_ref": evidence_ref.model_dump(),
            },
            apply,
        )

    def discard_unsent(
        self, *, command_id, scope, commitment_id, expected_revision
    ) -> dict:
        """Discard only a proven unannounced draft, not an uncertain declaration.

        Args:
            command_id: Idempotent command.
            scope: Exact audience.
            commitment_id: Pending promise UUID.
            expected_revision: Current version.

        Returns:
            Cancelled draft metadata; every unresolved attempt blocks this transition.
        """
        self.repository.require_ready()

        def apply(conn):
            row = conn.execute(
                "SELECT * FROM yy_commitments WHERE id=? AND scope=? AND state='pending_delivery'",
                (commitment_id, scope),
            ).fetchone()
            if row is None or not row["source_speech_id"]:
                raise StoreError("INVALID_TRANSITION")
            speech = conn.execute(
                "SELECT state FROM yy_speeches WHERE id=?", (row["source_speech_id"],)
            ).fetchone()
            if (
                speech is None
                or speech[0] not in {"failed", "stale", "suppressed"}
                or conn.execute(
                    "SELECT 1 FROM yy_delivery_attempts WHERE speech_id=? AND state IN ('prepared','submitted','confirmed','uncertain')",
                    (row["source_speech_id"],),
                ).fetchone()
            ):
                raise StoreError("DELIVERY_UNRESOLVED")
            revision = Repository.compare_and_swap(
                conn,
                table="yy_commitments",
                entity_id=commitment_id,
                expected_revision=expected_revision,
                now_ms=self.clock(),
                changes={"state": "cancelled"},
            )
            conn.execute(
                "INSERT INTO yy_audit VALUES(?,?,?,?,?,?,?,?,?,?)",
                (
                    str(uuid4()),
                    command_id,
                    "commitment",
                    commitment_id,
                    "pending_delivery",
                    "cancelled",
                    "UNANNOUNCED_DRAFT",
                    "core",
                    self.clock(),
                    "",
                ),
            )
            return {"id": commitment_id, "revision": revision, "state": "cancelled"}

        return self.repository.command(
            command_id,
            {
                "scope": scope,
                "commitment_id": commitment_id,
                "expected_revision": expected_revision,
            },
            apply,
        )
