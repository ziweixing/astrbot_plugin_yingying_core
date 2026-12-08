"""Persist ordinary desires without granting execution or personality authority."""

import hashlib
import json
import unicodedata
from typing import Literal
from uuid import uuid4

from pydantic import Field, StrictInt, StrictStr

from .contracts import EvidenceRef, ScopeKey, StrictContract
from .memory.links import link_evidence
from .store import Repository, StoreError
from uuid import NAMESPACE_URL, uuid4, uuid5


class DesireProposal(StrictContract):
    topic_key: StrictStr = Field(min_length=1, max_length=256)
    text: StrictStr = Field(min_length=1, max_length=512)
    attention: StrictInt = Field(default=50, ge=0, le=100)
    reconsider_on: tuple[StrictStr, ...] = Field(default=(), max_length=16)
    conditions: dict[StrictStr, StrictStr] = Field(default_factory=dict)


class MindSignal(StrictContract):
    command_id: StrictStr
    expected_revision: StrictInt = Field(default=0, ge=0, le=0)
    scope: StrictStr
    origin: Literal["evidence", "exploratory"] = "evidence"
    evidence_refs: tuple[EvidenceRef, ...] = Field(default=(), max_length=48)
    proposals: tuple[DesireProposal, ...] = Field(default=(), max_length=3)


class Mind:
    """Own desire state only; proposals never start a task or invoke a model.

    Args:
        repository: Unified state.
        clock: Injected UTC millisecond clock.
    """

    def __init__(self, repository, clock):
        self.repository, self.clock = repository, clock

    def propose(self, signal: MindSignal) -> list[dict]:
        """Validate a scoped signal and commit zero to three spark candidates.

        Args:
            signal: Trusted source binding plus strictly validated model proposals.

        Returns:
            Persisted references, including an empty list for a valid empty decision.
        """
        self.repository.require_ready()
        if signal.scope != "internal/yingying":
            ScopeKey.parse(signal.scope)
        if signal.origin == "evidence" and not signal.evidence_refs:
            raise StoreError("EVIDENCE_REQUIRED")

        def apply(conn):
            for ref in signal.evidence_refs:
                if not conn.execute(
                    "SELECT 1 FROM yy_evidence WHERE id=? AND scope=? AND revision=? AND status='active'",
                    (ref.id, signal.scope, ref.revision),
                ).fetchone():
                    raise StoreError("SCOPE_DENIED")
            refs = []
            for proposal in signal.proposals:
                key = (
                    unicodedata.normalize("NFKC", proposal.topic_key).strip().casefold()
                )
                if (
                    not key
                    or not proposal.text.strip()
                    or len(proposal.conditions) > 16
                    or any(
                        not name or len(name) > 64 or len(value) > 512
                        for name, value in proposal.conditions.items()
                    )
                    or any(
                        not name or len(name) > 64 for name in proposal.reconsider_on
                    )
                ):
                    raise StoreError("INVALID_INPUT")
                key = hashlib.sha256(key.encode()).hexdigest()
                previous = conn.execute(
                    "SELECT * FROM yy_desires WHERE scope=? AND topic_key=? AND state IN ('spark','later','ready','active')",
                    (signal.scope, key),
                ).fetchone()
                if previous:
                    if previous["source_invalidated"]:
                        raise StoreError("SOURCE_DELETED")
                    refs.append(
                        {
                            "id": previous["id"],
                            "revision": previous["revision"],
                            "duplicate": True,
                        }
                    )
                    continue
                identity, now = str(uuid4()), self.clock()
                conditions = {
                    "reconsider_on": proposal.reconsider_on,
                    "values": proposal.conditions,
                }
                conn.execute(
                    "INSERT INTO yy_desires VALUES(?,1,?,?,?,?,?,?,'spark','PROPOSED',?,?,NULL,?,NULL,0)",
                    (
                        identity,
                        now,
                        now,
                        signal.scope,
                        key,
                        proposal.text,
                        signal.origin,
                        proposal.attention,
                        now,
                        json.dumps(conditions),
                    ),
                )
                for key, value in proposal.conditions.items():
                    conn.execute(
                        "INSERT INTO yy_desire_cues VALUES(?,?,?)",
                        (identity, key, hashlib.sha256(value.encode()).hexdigest()),
                    )
                for ref in signal.evidence_refs:
                    link_evidence(
                        conn,
                        owner_kind="desire",
                        owner_id=identity,
                        evidence_id=ref.id,
                        relation="source",
                    )
                conn.execute(
                    "INSERT INTO yy_audit VALUES(?,?,?,?,?,?,?,?,?,?)",
                    (
                        str(uuid4()),
                        signal.command_id,
                        "desire",
                        identity,
                        None,
                        "spark",
                        "PROPOSED",
                        "core",
                        now,
                        "",
                    ),
                )
                refs.append({"id": identity, "revision": 1, "duplicate": False})
            return {"desires": refs}

        return self.repository.command(
            signal.command_id, signal.model_dump(mode="json"), apply
        )["desires"]

    def transition(
        self,
        *,
        command_id,
        scope,
        desire_id,
        expected_revision,
        state,
        reason="choice",
        next_review_at=None,
    ) -> dict:
        """Apply an explicit local choice without bypassing an active task.

        Args:
            command_id: Idempotent mutation identity.
            scope: Exact audience, or internal/yingying.
            desire_id: Desire UUID.
            expected_revision: Required current version.
            state: Requested state, constrained by the specification.
            reason: choice, resource, fulfilled, irrelevant or tempo (paced rewrite).
            next_review_at: Optional future local review, never a promise deadline.

        Returns:
            Updated desire reference. Resource blocking cannot mean personal avoidance.
        """
        self.repository.require_ready()
        if type(expected_revision) is not int or expected_revision < 1:
            raise StoreError("INVALID_REVISION")
        if next_review_at is not None and (
            type(next_review_at) is not int or next_review_at < 0
        ):
            raise StoreError("INVALID_INPUT")
        if (
            reason not in {"choice", "resource", "fulfilled", "irrelevant", "tempo"}
            or state == "avoid"
            and reason == "resource"
        ):
            raise StoreError("INVALID_TRANSITION")
        allowed = {
            "spark": {"later", "ready", "avoid", "faded"},
            "later": {"later", "ready", "avoid", "faded"},
            "ready": {"later", "avoid"},
            "active": {"satisfied", "later", "avoid"},
        }
        payload = {
            "scope": scope,
            "desire_id": desire_id,
            "expected_revision": expected_revision,
            "state": state,
            "reason": reason,
            "next_review_at": next_review_at,
        }

        def apply(conn):
            row = conn.execute(
                "SELECT * FROM yy_desires WHERE id=? AND scope=?", (desire_id, scope)
            ).fetchone()
            if row is None or row["source_invalidated"]:
                raise StoreError("SCOPE_DENIED")
            if row["revision"] != expected_revision:
                raise StoreError("REVISION_CONFLICT")
            if state not in allowed.get(row["state"], set()):
                raise StoreError("INVALID_TRANSITION")
            if row["active_task_id"]:
                if not conn.execute(
                    "SELECT 1 FROM sqlite_master WHERE name='yy_tasks'"
                ).fetchone():
                    raise StoreError("CAPABILITY_UNAVAILABLE")
                task = conn.execute(
                    "SELECT state FROM yy_tasks WHERE id=? AND scope=?",
                    (row["active_task_id"], scope),
                ).fetchone()
                if task is None or task["state"] not in {
                    "succeeded",
                    "failed",
                    "cancelled",
                    "expired",
                }:
                    raise StoreError("RESOURCE_BUSY")
            revision = Repository.compare_and_swap(
                conn,
                table="yy_desires",
                entity_id=desire_id,
                expected_revision=expected_revision,
                now_ms=self.clock(),
                changes={
                    "state": state,
                    "reason_code": reason.upper(),
                    "next_review_at": next_review_at,
                    "active_task_id": None,
                },
            )
            conn.execute(
                "INSERT INTO yy_audit VALUES(?,?,?,?,?,?,?,?,?,?)",
                (
                    str(uuid4()),
                    command_id,
                    "desire",
                    desire_id,
                    row["state"],
                    state,
                    reason.upper(),
                    "core",
                    self.clock(),
                    "",
                ),
            )
            return {"id": desire_id, "revision": revision, "state": state}

        return self.repository.command(command_id, payload, apply)

    def reconsider(
        self,
        *,
        command_id,
        scope,
        desire_id,
        expected_revision,
        changes: dict[str, str],
        evidence_refs=(),
    ) -> dict:
        """Emit one review for changed conditions/evidence, preserving terminal history.

        Args:
            command_id: Idempotent signal identity.
            scope: Exact audience.
            desire_id: Existing desire.
            expected_revision: Required version when a review is actually emitted.
            changes: Application-observed condition values; identical values do nothing.
            evidence_refs: New same-scope evidence, with pinned revisions.

        Returns:
            Whether a durable review was emitted. No model call is made here.
        """
        self.repository.require_ready()
        if (
            type(expected_revision) is not int
            or expected_revision < 1
            or not isinstance(changes, dict)
            or len(changes) > 16
            or any(
                type(k) is not str or type(v) is not str or len(k) > 64 or len(v) > 512
                for k, v in changes.items()
            )
        ):
            raise StoreError("INVALID_INPUT")
        payload = {
            "scope": scope,
            "desire_id": desire_id,
            "expected_revision": expected_revision,
            "changes": changes,
            "evidence_refs": [r.model_dump() for r in evidence_refs],
        }

        def apply(conn):
            row = conn.execute(
                "SELECT * FROM yy_desires WHERE id=? AND scope=?", (desire_id, scope)
            ).fetchone()
            if row is None or row["source_invalidated"]:
                raise StoreError("SCOPE_DENIED")
            if row["revision"] != expected_revision:
                raise StoreError("REVISION_CONFLICT")
            conditions = json.loads(row["conditions_json"])
            changed = []
            for key, value in changes.items():
                if key not in conditions["reconsider_on"]:
                    continue
                digest = hashlib.sha256(value.encode()).hexdigest()
                previous = conn.execute(
                    "SELECT value_digest FROM yy_desire_cues WHERE desire_id=? AND cue_key=?",
                    (desire_id, key),
                ).fetchone()
                if previous is None or previous[0] != digest:
                    changed.append((key, digest))
            new_refs = []
            for ref in evidence_refs:
                if not conn.execute(
                    "SELECT 1 FROM yy_evidence WHERE id=? AND scope=? AND status='active' AND revision=?",
                    (ref.id, scope, ref.revision),
                ).fetchone():
                    raise StoreError("SCOPE_DENIED")
                if not conn.execute(
                    "SELECT 1 FROM yy_evidence_links WHERE owner_kind='desire' AND owner_id=? AND evidence_id=?",
                    (desire_id, ref.id),
                ).fetchone():
                    new_refs.append(ref)
            if not changed and not new_refs:
                return {"id": desire_id, "changed": False, "revision": row["revision"]}
            state = (
                "spark"
                if row["state"] in {"satisfied", "avoid", "faded"}
                else row["state"]
            )
            if conn.execute(
                "SELECT 1 FROM yy_desires WHERE id!=? AND scope=? AND topic_key=? AND state IN ('spark','later','ready','active')",
                (desire_id, scope, row["topic_key"]),
            ).fetchone():
                raise StoreError("TOPIC_ACTIVE")
            revision = Repository.compare_and_swap(
                conn,
                table="yy_desires",
                entity_id=desire_id,
                expected_revision=expected_revision,
                now_ms=self.clock(),
                changes={
                    "state": state,
                    "last_cue_at": self.clock(),
                    "next_review_at": None,
                    "reason_code": "NEW_CUE",
                },
            )
            for key, digest in changed:
                conn.execute(
                    "INSERT INTO yy_desire_cues VALUES(?,?,?) ON CONFLICT(desire_id,cue_key) DO UPDATE SET value_digest=excluded.value_digest",
                    (desire_id, key, digest),
                )
            for ref in new_refs:
                link_evidence(
                    conn,
                    owner_kind="desire",
                    owner_id=desire_id,
                    evidence_id=ref.id,
                    relation="source",
                )
            job = str(uuid4())
            conn.execute(
                "INSERT INTO yy_jobs(id,revision,created_at,updated_at,kind,scope,dedup_key,payload_ref,priority,state,due_at) VALUES(?,1,?,?,'mind_review',?,?,?,40,'pending',?)",
                (
                    job,
                    self.clock(),
                    self.clock(),
                    scope,
                    "mind-review:" + desire_id + ":" + str(revision),
                    desire_id,
                    self.clock(),
                ),
            )
            conn.execute(
                "INSERT INTO yy_audit VALUES(?,?,?,?,?,?,?,?,?,?)",
                (
                    str(uuid4()),
                    command_id,
                    "desire",
                    desire_id,
                    row["state"],
                    state,
                    "NEW_CUE",
                    "core",
                    self.clock(),
                    "",
                ),
            )
            return {
                "id": desire_id,
                "changed": True,
                "revision": revision,
                "state": state,
                "job_id": job,
            }

        return self.repository.command(command_id, payload, apply)

    def continue_interest(
        self,
        *,
        command_id: str,
        scope: str,
        desire_id: str,
        expected_revision: int,
        note: str,
        support_refs: tuple[EvidenceRef, ...] = (),
        question: str = "",
        basis: str = "",
    ) -> dict:
        """Continue an existing desire explicitly by ID using active same-scope support refs."""
        self.repository.require_ready()
        if (
            not isinstance(desire_id, str)
            or not desire_id.strip()
            or type(expected_revision) is not int
            or expected_revision < 1
            or not isinstance(note, str)
            or not note.strip()
            or len(note.strip()) > 512
            or not isinstance(question, str)
            or len(question.strip()) > 256
            or not isinstance(basis, str)
            or len(basis.strip()) > 512
        ):
            raise StoreError("INVALID_INPUT")
        if not support_refs:
            raise StoreError("EVIDENCE_REQUIRED")
        if scope != "internal/yingying":
            ScopeKey.parse(scope)
        clean_note = note.strip()
        clean_question = question.strip()
        clean_basis = basis.strip()
        payload = {
            "scope": scope,
            "desire_id": desire_id,
            "expected_revision": expected_revision,
            "note": clean_note,
            "question": clean_question,
            "basis": clean_basis,
            "support_refs": [r.model_dump() for r in support_refs],
        }

        def apply(conn):
            row = conn.execute(
                "SELECT * FROM yy_desires WHERE id=? AND scope=?", (desire_id, scope)
            ).fetchone()
            if row is None or row["source_invalidated"]:
                raise StoreError("SCOPE_DENIED")
            if row["revision"] != expected_revision:
                raise StoreError("REVISION_CONFLICT")
            if row["active_task_id"]:
                if not conn.execute(
                    "SELECT 1 FROM sqlite_master WHERE name='yy_tasks'"
                ).fetchone():
                    raise StoreError("CAPABILITY_UNAVAILABLE")
                task = conn.execute(
                    "SELECT state FROM yy_tasks WHERE id=? AND scope=?",
                    (row["active_task_id"], scope),
                ).fetchone()
                if task is None or task["state"] not in {
                    "succeeded",
                    "failed",
                    "cancelled",
                    "expired",
                }:
                    raise StoreError("RESOURCE_BUSY")
            for ref in support_refs:
                if not conn.execute(
                    "SELECT 1 FROM yy_evidence WHERE id=? AND scope=? AND status='active' AND revision=?",
                    (ref.id, scope, ref.revision),
                ).fetchone():
                    raise StoreError("SCOPE_DENIED")
            reopened = row["state"] in {"satisfied", "avoid", "faded"}
            state = "spark" if reopened else row["state"]
            if reopened and conn.execute(
                "SELECT 1 FROM yy_desires WHERE id!=? AND scope=? AND topic_key=? AND state IN ('spark','later','ready','active')",
                (desire_id, scope, row["topic_key"]),
            ).fetchone():
                raise StoreError("TOPIC_ACTIVE")
            conditions = json.loads(row["conditions_json"])
            values = dict(conditions.get("values") or {})
            values["latest_note"] = clean_note
            if clean_question:
                values["question"] = clean_question
            if clean_basis:
                values["basis"] = clean_basis
            updated_conditions = {
                "reconsider_on": conditions.get("reconsider_on", ()),
                "values": values,
            }
            now = self.clock()
            revision = Repository.compare_and_swap(
                conn,
                table="yy_desires",
                entity_id=desire_id,
                expected_revision=expected_revision,
                now_ms=now,
                changes={
                    "state": state,
                    "last_cue_at": now,
                    "next_review_at": None if state in ("spark", "later") else row["next_review_at"],
                    "reason_code": "INTEREST_CONTINUED",
                    "conditions_json": json.dumps(updated_conditions, ensure_ascii=False),
                },
            )
            for ref in support_refs:
                link_evidence(
                    conn,
                    owner_kind="desire",
                    owner_id=desire_id,
                    evidence_id=ref.id,
                    relation="supports",
                )
            dedup_key = "mind-continue:" + desire_id + ":" + str(revision)
            job_id = str(uuid5(NAMESPACE_URL, "yingying:" + dedup_key))
            conn.execute(
                "INSERT INTO yy_jobs(id,revision,created_at,updated_at,kind,scope,dedup_key,payload_ref,priority,state,due_at) "
                "VALUES(?,1,?,?,'mind_review',?,?,?,40,'pending',?) ON CONFLICT(dedup_key) DO NOTHING",
                (job_id, now, now, scope, dedup_key, desire_id, now),
            )
            conn.execute(
                "INSERT INTO yy_audit VALUES(?,?,?,?,?,?,?,?,?,?)",
                (
                    str(uuid4()),
                    command_id,
                    "desire",
                    desire_id,
                    row["state"],
                    state,
                    "INTEREST_CONTINUED",
                    "core",
                    now,
                    "",
                ),
            )
            return {
                "id": desire_id,
                "revision": revision,
                "state": state,
                "job_id": job_id,
            }

        return self.repository.command(command_id, payload, apply)

    def record_wait_state(
        self,
        *,
        command_id: str,
        scope: str,
        desire_id: str,
        expected_revision: int,
        wait_reason: str,
        capability_hint: str = "",
        blocked_cap_sig: str = "",
        revisable_view: str = "",
        updated_question: str = "",
        next_review_at: int | None = None,
    ) -> dict:
        """Persist explicit wait_reason while keeping a desire alive without fading."""
        self.repository.require_ready()
        if (
            not isinstance(desire_id, str)
            or not desire_id.strip()
            or type(expected_revision) is not int
            or expected_revision < 1
            or wait_reason
            not in {"parked_by_choice", "waiting_clue", "missing_capability"}
            or not isinstance(capability_hint, str)
            or len(capability_hint.strip()) > 128
            or not isinstance(blocked_cap_sig, str)
            or len(blocked_cap_sig) > 512
            or not isinstance(revisable_view, str)
            or len(revisable_view.strip()) > 512
            or not isinstance(updated_question, str)
            or len(updated_question.strip()) > 256
            or (
                next_review_at is not None
                and (type(next_review_at) is not int or next_review_at < 0)
            )
        ):
            raise StoreError("INVALID_INPUT")
        payload = {
            "scope": scope,
            "desire_id": desire_id,
            "expected_revision": expected_revision,
            "wait_reason": wait_reason,
            "capability_hint": capability_hint.strip(),
            "blocked_cap_sig": blocked_cap_sig,
            "revisable_view": revisable_view.strip(),
            "updated_question": updated_question.strip(),
            "next_review_at": next_review_at,
        }

        def apply(conn):
            row = conn.execute(
                "SELECT * FROM yy_desires WHERE id=? AND scope=?", (desire_id, scope)
            ).fetchone()
            if row is None or row["source_invalidated"]:
                raise StoreError("SCOPE_DENIED")
            if row["revision"] != expected_revision:
                raise StoreError("REVISION_CONFLICT")
            if row["state"] not in {"spark", "later", "ready", "active"}:
                raise StoreError("INVALID_TRANSITION")
            if row["active_task_id"]:
                if not conn.execute(
                    "SELECT 1 FROM sqlite_master WHERE name='yy_tasks'"
                ).fetchone():
                    raise StoreError("CAPABILITY_UNAVAILABLE")
                task = conn.execute(
                    "SELECT state FROM yy_tasks WHERE id=? AND scope=?",
                    (row["active_task_id"], scope),
                ).fetchone()
                if task is None or task["state"] not in {
                    "succeeded",
                    "failed",
                    "cancelled",
                    "expired",
                }:
                    raise StoreError("RESOURCE_BUSY")
            conditions = json.loads(row["conditions_json"])
            values = dict(conditions.get("values") or {})
            values["wait_reason"] = wait_reason
            if capability_hint.strip():
                values["capability_hint"] = capability_hint.strip()
            else:
                values.pop("capability_hint", None)
            if wait_reason == "missing_capability" and blocked_cap_sig:
                values["blocked_cap_sig"] = blocked_cap_sig
            elif wait_reason != "missing_capability":
                values.pop("blocked_cap_sig", None)
            if revisable_view.strip():
                values["revisable_view"] = revisable_view.strip()
            if updated_question.strip():
                values["question"] = updated_question.strip()
            updated_conditions = {
                "reconsider_on": conditions.get("reconsider_on", ()),
                "values": values,
            }
            reason_code = {
                "parked_by_choice": "PARKED_BY_CHOICE",
                "waiting_clue": "WAITING_CLUE",
                "missing_capability": "MISSING_CAPABILITY",
            }[wait_reason]
            now = self.clock()
            revision = Repository.compare_and_swap(
                conn,
                table="yy_desires",
                entity_id=desire_id,
                expected_revision=expected_revision,
                now_ms=now,
                changes={
                    "state": "later",
                    "reason_code": reason_code,
                    "next_review_at": next_review_at,
                    "active_task_id": None,
                    "conditions_json": json.dumps(
                        updated_conditions, ensure_ascii=False
                    ),
                },
            )
            conn.execute(
                "INSERT INTO yy_audit VALUES(?,?,?,?,?,?,?,?,?,?)",
                (
                    str(uuid4()),
                    command_id,
                    "desire",
                    desire_id,
                    row["state"],
                    "later",
                    reason_code,
                    "core",
                    now,
                    "",
                ),
            )
            return {"id": desire_id, "revision": revision, "state": "later"}

        return self.repository.command(command_id, payload, apply)

    def apply_interest_result(
        self,
        *,
        command_id: str,
        scope: str,
        desire_id: str,
        expected_revision: int,
        interest_effect: str,
        revisable_view: str = "",
        updated_question: str = "",
        next_review_at: int | None = None,
        evidence_refs: tuple[EvidenceRef, ...] = (),
    ) -> dict:
        """Apply validated result-return interest effect using CAS on desire revision."""
        self.repository.require_ready()
        if (
            not isinstance(desire_id, str)
            or not desire_id.strip()
            or type(expected_revision) is not int
            or expected_revision < 1
            or interest_effect
            not in {
                "satisfied",
                "paused",
                "continued",
                "question_changed",
                "faded",
                "no_change",
            }
            or not isinstance(revisable_view, str)
            or len(revisable_view.strip()) > 512
            or not isinstance(updated_question, str)
            or len(updated_question.strip()) > 256
            or (
                next_review_at is not None
                and (type(next_review_at) is not int or next_review_at < 0)
            )
        ):
            raise StoreError("INVALID_INPUT")
        payload = {
            "scope": scope,
            "desire_id": desire_id,
            "expected_revision": expected_revision,
            "interest_effect": interest_effect,
            "revisable_view": revisable_view.strip(),
            "updated_question": updated_question.strip(),
            "next_review_at": next_review_at,
            "evidence_refs": [r.model_dump() for r in evidence_refs],
        }

        def apply(conn):
            row = conn.execute(
                "SELECT * FROM yy_desires WHERE id=? AND scope=?", (desire_id, scope)
            ).fetchone()
            if row is None or row["source_invalidated"]:
                raise StoreError("SCOPE_DENIED")
            if row["revision"] != expected_revision:
                raise StoreError("REVISION_CONFLICT")
            if row["active_task_id"]:
                if not conn.execute(
                    "SELECT 1 FROM sqlite_master WHERE name='yy_tasks'"
                ).fetchone():
                    raise StoreError("CAPABILITY_UNAVAILABLE")
                task = conn.execute(
                    "SELECT state FROM yy_tasks WHERE id=? AND scope=?",
                    (row["active_task_id"], scope),
                ).fetchone()
                if task is None or task["state"] not in {
                    "succeeded",
                    "failed",
                    "cancelled",
                    "expired",
                }:
                    raise StoreError("RESOURCE_BUSY")
            for ref in evidence_refs:
                if not conn.execute(
                    "SELECT 1 FROM yy_evidence WHERE id=? AND scope=? AND status='active' AND revision=?",
                    (ref.id, scope, ref.revision),
                ).fetchone():
                    raise StoreError("SCOPE_DENIED")
            conditions = json.loads(row["conditions_json"])
            values = dict(conditions.get("values") or {})
            if revisable_view.strip():
                values["revisable_view"] = revisable_view.strip()
            if interest_effect == "satisfied":
                state, reason_code = "satisfied", "FULFILLED"
                values.pop("wait_reason", None)
                values.pop("capability_hint", None)
            elif interest_effect == "faded":
                state, reason_code = "faded", "CHOICE"
                values.pop("wait_reason", None)
                values.pop("capability_hint", None)
            elif interest_effect == "paused":
                state, reason_code = "later", "PARKED_BY_CHOICE"
                values["wait_reason"] = "parked_by_choice"
                values.pop("capability_hint", None)
            elif interest_effect in {"continued", "question_changed"}:
                state = "later"
                reason_code = (
                    "QUESTION_CHANGED"
                    if interest_effect == "question_changed"
                    else "INTEREST_CONTINUED"
                )
                values.pop("wait_reason", None)
                values.pop("capability_hint", None)
                if updated_question.strip():
                    values["question"] = updated_question.strip()
            else:
                state = (
                    row["state"]
                    if row["state"] in {"spark", "later"}
                    else "later"
                )
                reason_code = "RESULT_REVIEWED"
            updated_conditions = {
                "reconsider_on": conditions.get("reconsider_on", ()),
                "values": values,
            }
            now = self.clock()
            revision = Repository.compare_and_swap(
                conn,
                table="yy_desires",
                entity_id=desire_id,
                expected_revision=expected_revision,
                now_ms=now,
                changes={
                    "state": state,
                    "reason_code": reason_code,
                    "next_review_at": next_review_at,
                    "active_task_id": None,
                    "conditions_json": json.dumps(
                        updated_conditions, ensure_ascii=False
                    ),
                },
            )
            for ref in evidence_refs:
                link_evidence(
                    conn,
                    owner_kind="desire",
                    owner_id=desire_id,
                    evidence_id=ref.id,
                    relation="supports",
                )
            conn.execute(
                "INSERT INTO yy_audit VALUES(?,?,?,?,?,?,?,?,?,?)",
                (
                    str(uuid4()),
                    command_id,
                    "desire",
                    desire_id,
                    row["state"],
                    state,
                    reason_code,
                    "core",
                    now,
                    "",
                ),
            )
            return {"id": desire_id, "revision": revision, "state": state}

        return self.repository.command(command_id, payload, apply)
