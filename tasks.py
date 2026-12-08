"""Persist constrained tasks and dispatch intent before any executor can run."""

import hashlib
import json
from typing import Literal
from uuid import UUID, uuid4

from pydantic import Field, JsonValue, StrictInt, StrictStr, model_validator

from .contracts import EvidenceRef, ScopeKey, StrictContract
from .memory.links import link_evidence
from .policy import ActionBudget, ActionRequest, action_payload_hash
from .store import Repository, StoreError


class TaskSpec(StrictContract):
    schema_version: Literal[1] = 1
    task_id: StrictStr
    origin: Literal["desire", "commitment", "user_request"]
    origin_id: StrictStr = Field(min_length=1, max_length=128)
    origin_revision: StrictInt = Field(ge=1)
    scope: StrictStr
    goal: StrictStr = Field(min_length=1, max_length=512)
    principal: StrictStr = Field(default="yingying", min_length=1, max_length=128)
    capability_id: StrictStr
    account_ref: StrictStr
    target: dict[StrictStr, JsonValue]
    arguments: dict[StrictStr, JsonValue] = Field(default_factory=dict)
    allowed_actions: tuple[StrictStr, ...] = Field(min_length=1, max_length=8)
    action: StrictStr
    grant_id: StrictStr
    grant_version: StrictInt = Field(ge=1)
    budget: ActionBudget
    deadline_at: StrictInt = Field(ge=1)
    stop_conditions: tuple[StrictStr, ...] = Field(min_length=1, max_length=16)
    evidence_refs: tuple[EvidenceRef, ...] = Field(default=(), max_length=48)
    share_policy: Literal["candidate_only"] = "candidate_only"

    @model_validator(mode="after")
    def canonical(self):
        """Require a stable UUID and explicit task action within its own limits.

        Returns:
            Validated constrained task specification.
        """
        if str(UUID(self.task_id)) != self.task_id:
            raise ValueError("INVALID_TASK_ID")
        if self.scope != "internal/yingying":
            ScopeKey.parse(self.scope)
        if self.action not in self.allowed_actions:
            raise ValueError("ACTION_DENIED")
        if not {"login_required", "rate_limited", "target_mismatch"} <= set(
            self.stop_conditions
        ):
            raise ValueError("REQUIRED_STOP_CONDITIONS")
        return self

    def action_request(self) -> ActionRequest:
        """Build the exact policy input without broadening the task.

        Returns:
            Pure authorization request for this task's initial step.
        """
        return ActionRequest(
            principal=self.principal,
            capability_id=self.capability_id,
            account_ref=self.account_ref,
            target=self.target,
            arguments=self.arguments,
            action=self.action,
            payload_hash=action_payload_hash(self.arguments),
            grant_id=self.grant_id,
            grant_version=self.grant_version,
            allowed_actions=self.allowed_actions,
            budget=self.budget,
        )


class Tasks:
    """Own task creation and atomic origin/dispatch binding, without executors.

    Args:
        repository: Unified state.
        clock: Injected millisecond clock.
        policy: Current grant/capability intersection service.
    """

    def __init__(self, repository, clock, policy):
        self.repository, self.clock, self.policy = repository, clock, policy

    def create(self, *, command_id, spec: TaskSpec) -> dict:
        """Create ready task plus dispatch intent in the same transaction.

        Args:
            command_id: Immutable application command.
            spec: Exact origin revision and constrained task.

        Returns:
            Persisted task state; no network request or execution has occurred.
        """
        self.repository.require_ready()
        spec = TaskSpec.model_validate_json(spec.model_dump_json())
        serialized = json.dumps(
            spec.model_dump(mode="json"),
            sort_keys=True,
            ensure_ascii=False,
            separators=(",", ":"),
        )
        digest = hashlib.sha256(serialized.encode()).hexdigest()
        decision = self.policy.authorize(spec.action_request())

        def apply(conn):
            previous = conn.execute(
                "SELECT * FROM yy_tasks WHERE id=?", (spec.task_id,)
            ).fetchone()
            if previous:
                if previous["spec_digest"] != digest:
                    raise StoreError("IDEMPOTENCY_CONFLICT")
                return {
                    "id": previous["id"],
                    "revision": previous["revision"],
                    "state": previous["state"],
                    "duplicate": True,
                }
            now = self.clock()
            if (
                spec.deadline_at <= now
                or spec.deadline_at > now + spec.budget.max_wall_ms
            ):
                raise StoreError("INVALID_TASK_DEADLINE")
            owner_table = {
                "desire": "yy_desires",
                "commitment": "yy_commitments",
                "user_request": "yy_user_task_requests",
            }[spec.origin]
            owner = conn.execute(
                f"SELECT * FROM {owner_table} WHERE id=? AND scope=?",
                (spec.origin_id, spec.scope),
            ).fetchone()
            if owner is None or owner["source_invalidated"]:
                raise StoreError("SCOPE_DENIED")
            if owner["revision"] != spec.origin_revision:
                raise StoreError("REVISION_CONFLICT")
            if owner["state"] not in (
                {"ready"}
                if spec.origin in {"desire", "user_request"}
                else {"active", "overdue"}
            ):
                raise StoreError("ORIGIN_NOT_READY")
            task_column = "task_id" if spec.origin == "commitment" else "active_task_id"
            if owner[task_column] is not None:
                raise StoreError("ORIGIN_TASK_EXISTS")
            if spec.origin == "user_request":
                if spec.target.get("resource_id") != owner["target_bvid"] or not any(
                    ref.id == owner["source_evidence_id"] for ref in spec.evidence_refs
                ):
                    raise StoreError("USER_REQUEST_MISMATCH")
            for ref in spec.evidence_refs:
                if not conn.execute(
                    "SELECT 1 FROM yy_evidence WHERE id=? AND scope=? AND revision=? AND status='active'",
                    (ref.id, spec.scope, ref.revision),
                ).fetchone():
                    raise StoreError("STALE_CONTEXT")
            state = {
                "allow": "ready",
                "deny": "blocked_policy",
                "needs_approval": "awaiting_approval",
            }[decision["decision"]]
            reason = decision["reason_code"]
            # Recheck the authoritative version inside the commit window.
            if (
                state in {"ready", "awaiting_approval"}
                and not conn.execute(
                    "SELECT 1 FROM yy_grants WHERE id=? AND revision=? AND revoked_at IS NULL AND (expires_at IS NULL OR expires_at>?)",
                    (spec.grant_id, spec.grant_version, now),
                ).fetchone()
            ):
                state = "blocked_policy"
                reason = "GRANT_REVOKED_OR_EXPIRED"
            priority = 20 if spec.origin == "commitment" else 40
            if (
                spec.origin == "commitment"
                and owner["due_at"] is not None
                and owner["due_at"] <= now + 60000
            ):
                priority = 5
            conn.execute(
                "INSERT INTO yy_tasks(id,revision,created_at,updated_at,origin,origin_id,scope,goal,spec_json,spec_digest,state,priority,deadline_at) VALUES(?,1,?,?,?,?,?,?,?,?,?,?,?)",
                (
                    spec.task_id,
                    now,
                    now,
                    spec.origin,
                    spec.origin_id,
                    spec.scope,
                    spec.goal,
                    serialized,
                    digest,
                    state,
                    priority,
                    spec.deadline_at,
                ),
            )
            # Origin evidence remains pinned even if omitted from a task proposal.
            refs = {ref.id for ref in spec.evidence_refs}
            refs.update(
                row[0]
                for row in conn.execute(
                    "SELECT evidence_id FROM yy_evidence_links WHERE owner_kind=? AND owner_id=?",
                    (spec.origin, spec.origin_id),
                )
            )
            for evidence_id in refs:
                link_evidence(
                    conn,
                    owner_kind="task",
                    owner_id=spec.task_id,
                    evidence_id=evidence_id,
                    relation="source",
                )
            if state == "ready":
                changes = {task_column: spec.task_id}
                if spec.origin in {"desire", "user_request"}:
                    changes["state"] = "active"
                Repository.compare_and_swap(
                    conn,
                    table=owner_table,
                    entity_id=spec.origin_id,
                    expected_revision=spec.origin_revision,
                    now_ms=now,
                    changes=changes,
                )
                conn.execute(
                    "INSERT INTO yy_task_steps VALUES(?,0,?,'prepared',NULL,NULL)",
                    (spec.task_id, spec.capability_id),
                )
                conn.execute(
                    "INSERT INTO yy_outbox VALUES(?,1,?,?,'task_dispatch',?,?,'prepared',0,?,NULL,NULL,0,0)",
                    (str(uuid4()), now, now, spec.task_id, spec.task_id, now),
                )
            conn.execute(
                "INSERT INTO yy_audit VALUES(?,?,?,?,?,?,?,?,?,?)",
                (
                    str(uuid4()),
                    command_id,
                    "task",
                    spec.task_id,
                    "proposed",
                    state,
                    reason,
                    "core",
                    now,
                    digest,
                ),
            )
            return {
                "id": spec.task_id,
                "revision": 1,
                "state": state,
                "duplicate": False,
            }

        return self.repository.command(command_id, spec.model_dump(mode="json"), apply)

    def recover(self, *, abandoned=False) -> int:
        """Fence lost dispatches into uncertain; never infer that no work happened.

        Args:
            abandoned: New sole runtime generation owns all previous local claims.

        Returns:
            Number of dispatch claims made uncertain. No executor is contacted.
        """
        now = self.clock()
        with self.repository.transaction() as conn:
            rows = conn.execute(
                "SELECT * FROM yy_outbox WHERE kind='task_dispatch' AND state='claimed' AND (? OR lease_until<=?)",
                (int(abandoned), now),
            ).fetchall()
            for row in rows:
                conn.execute(
                    "UPDATE yy_outbox SET state='uncertain',revision=revision+1,updated_at=? WHERE id=?",
                    (now, row["id"]),
                )
                conn.execute(
                    "UPDATE yy_tasks SET state='uncertain',revision=revision+1,updated_at=? WHERE id=? AND state IN ('ready','running','verifying','cancelling','blocked_external')",
                    (now, row["payload_ref"]),
                )
            conn.execute(
                "UPDATE yy_outbox SET state='dead',revision=revision+1,updated_at=? WHERE kind='task_dispatch' AND state='prepared' AND payload_ref IN (SELECT id FROM yy_tasks WHERE state='ready' AND deadline_at<=?)",
                (now, now),
            )
            conn.execute(
                "UPDATE yy_tasks SET state='expired',revision=revision+1,updated_at=? WHERE state='ready' AND deadline_at<=?",
                (now, now),
            )
            return len(rows)
