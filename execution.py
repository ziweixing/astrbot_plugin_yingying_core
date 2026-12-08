"""Fenced read-only task submission and atomic normalized executor events."""

import asyncio
import hashlib
import json
from typing import Literal
from uuid import NAMESPACE_URL, uuid4, uuid5

from pydantic import Field, JsonValue, StrictBool, StrictInt, StrictStr

from .contracts import StrictContract
from .memory.links import link_evidence
from .store import StoreError
from .tasks import TaskSpec


class Submission(StrictContract):
    task_id: StrictStr
    dispatch_id: StrictStr
    remote_run_id: StrictStr = Field(min_length=1, max_length=128)
    accepted: StrictBool


class ExecutorEvent(StrictContract):
    task_id: StrictStr
    remote_run_id: StrictStr
    event_id: StrictStr = Field(min_length=1, max_length=128)
    seq: StrictInt = Field(ge=1)
    status: Literal["progress", "succeeded", "failed", "cancelled"]
    account_ref: StrictStr
    account_identity: StrictStr
    target: dict[StrictStr, JsonValue]
    result: dict[StrictStr, JsonValue] | None = None


class CancelAck(StrictContract):
    remote_run_id: StrictStr
    cancel_id: StrictStr
    status: Literal["requested", "acknowledged", "unsupported"]


class ReadExecution:
    """Run explicitly bound non-model read executors; writes remain unavailable.

    Args:
        repository: Unified state.
        clock: Injected millisecond clock.
        scheduler: Current-generation resource leases.
        policy: Exact installed capabilities and account/grant checker.
        ingress: Trusted atomic result archival service.
    """

    def __init__(self, repository, clock, scheduler, policy, ingress):
        self.repository, self.clock, self.scheduler = repository, clock, scheduler
        self.policy, self.ingress = policy, ingress
        self.bindings = {}

    def bind(self, *, capability_id, executor_id, executor) -> None:
        """Bind one reviewed executor in host code, never from a model tool.

        Args:
            capability_id: Exact installed read capability.
            executor_id: Stable executor identity checked during recovery.
            executor: submit/poll implementation with explicit protocol/usage markers.

        Raises:
            StoreError: Capability is write/unknown, executor is unmetered, or rebinding.
        """
        cap = self.policy.capabilities.get(capability_id)
        if cap is None or cap.action_kind != "read" or cap.side_effect != "none":
            raise StoreError("READ_EXECUTOR_REQUIRED")
        if (
            not isinstance(executor_id, str)
            or not executor_id
            or len(executor_id) > 128
            or getattr(executor, "protocol_version", None) != 1
            or getattr(executor, "uses_model", None) is not False
        ):
            raise StoreError("EXECUTOR_PROTOCOL_OR_METERING_UNVERIFIED")
        if capability_id in self.bindings:
            raise StoreError("EXECUTOR_ALREADY_BOUND")
        self.bindings[capability_id] = (executor_id, executor)

    def _validate(self, task_id, *, claim=None):
        """Validate the actual submission boundary without trusting an old allow.

        Args:
            task_id: Persisted task.
            claim: Optional exact dispatch fence registered before network access.

        Returns:
            Task row, immutable spec, and fresh policy decision.
        """
        self.repository.require_ready()
        conn = self.repository.connection
        row = conn.execute("SELECT * FROM yy_tasks WHERE id=?", (task_id,)).fetchone()
        if row is None or row["source_invalidated"] or not row["spec_json"]:
            raise StoreError("SOURCE_DELETED")
        if row["deadline_at"] <= self.clock():
            raise StoreError("TASK_DEADLINE")
        if row["state"] != ("running" if claim else "ready"):
            raise StoreError("TASK_NOT_DISPATCHABLE")
        spec = TaskSpec.model_validate_json(row["spec_json"])
        table, column = {
            "desire": ("yy_desires", "active_task_id"),
            "commitment": ("yy_commitments", "task_id"),
            "user_request": ("yy_user_task_requests", "active_task_id"),
        }[spec.origin]
        owner = conn.execute(
            f"SELECT * FROM {table} WHERE id=? AND scope=?",
            (spec.origin_id, spec.scope),
        ).fetchone()
        if (
            owner is None
            or owner["source_invalidated"]
            or owner[column] != task_id
            or owner["state"]
            not in (
                {"active", "overdue"} if spec.origin == "commitment" else {"active"}
            )
        ):
            raise StoreError("ORIGIN_CHANGED")
        if conn.execute(
            "SELECT 1 FROM yy_evidence_links l JOIN yy_evidence e ON e.id=l.evidence_id WHERE l.owner_kind='task' AND l.owner_id=? AND (e.status!='active' OR e.scope!=?)",
            (task_id, spec.scope),
        ).fetchone():
            raise StoreError("SOURCE_DELETED")
        decision = self.policy.authorize(spec.action_request())
        if decision["decision"] != "allow":
            raise StoreError(decision["reason_code"])
        if claim is not None:
            self.scheduler.validate(claim["lease"])
            if (
                not conn.execute(
                    "SELECT 1 FROM yy_outbox WHERE id=? AND kind='task_dispatch' AND state='claimed' AND fence=? AND lease_owner=? AND lease_until>?",
                    (claim["id"], claim["fence"], claim["worker"], self.clock()),
                ).fetchone()
                or row["fence"] != claim["fence"]
            ):
                raise StoreError("STALE_EXECUTOR")
        return row, spec, decision

    async def submit(self, task_id) -> dict:
        """Register one dispatch before invoking an explicitly bound read executor.

        Args:
            task_id: Ready task ID.

        Returns:
            Running or uncertain state; timeout/cancellation never auto-resubmits.
        """
        _, spec, decision = self._validate(task_id)
        binding = self.bindings.get(spec.capability_id)
        if binding is None:
            raise StoreError("EXECUTOR_UNBOUND")
        executor_id, executor = binding
        lease = self.scheduler.acquire(
            "executor:autonomy", task_id, ttl_ms=30000, priority=30
        )
        claim = None
        try:
            with self.repository.transaction() as conn:
                _, spec, decision = self._validate(task_id)
                if conn.execute(
                    "SELECT 1 FROM yy_tasks WHERE id!=? AND state IN ('running','verifying','uncertain','cancelling','blocked_external') AND NOT(origin='user_request' AND state='uncertain')",
                    (task_id,),
                ).fetchone():
                    raise StoreError("EXECUTOR_UNRESOLVED")
                outbox = conn.execute(
                    "SELECT * FROM yy_outbox WHERE kind='task_dispatch' AND payload_ref=? AND state='prepared'",
                    (task_id,),
                ).fetchone()
                if outbox is None:
                    raise StoreError("DISPATCH_UNAVAILABLE")
                now, worker = self.clock(), str(uuid4())
                fence = outbox["fence"] + 1
                conn.execute(
                    "UPDATE yy_outbox SET state='claimed',lease_owner=?,lease_until=?,fence=?,attempt_count=attempt_count+1,revision=revision+1,updated_at=? WHERE id=?",
                    (
                        worker,
                        min(now + 20000, spec.deadline_at),
                        fence,
                        now,
                        outbox["id"],
                    ),
                )
                conn.execute(
                    "UPDATE yy_tasks SET state='running',fence=?,revision=revision+1,updated_at=? WHERE id=?",
                    (fence, now, task_id),
                )
                conn.execute(
                    "INSERT INTO yy_task_dispatches VALUES(?,?,?,?,?,?,?,?)",
                    (
                        task_id,
                        outbox["id"],
                        executor_id,
                        spec.account_ref,
                        decision["account_identity"],
                        decision["account_version"],
                        decision["capability_version"],
                        now,
                    ),
                )
                conn.execute(
                    "UPDATE yy_task_steps SET state='running' WHERE task_id=? AND step_no=0",
                    (task_id,),
                )
                conn.execute(
                    "INSERT INTO yy_audit VALUES(?,?,?,?,?,?,?,?,?,?)",
                    (
                        str(uuid4()),
                        outbox["id"],
                        "task",
                        task_id,
                        "ready",
                        "running",
                        "DISPATCH_REGISTERED",
                        "core",
                        now,
                        "",
                    ),
                )
                claim = {
                    "id": outbox["id"],
                    "fence": fence,
                    "worker": worker,
                    "lease": lease,
                }
            # No await separates this check from the sole executor entry point.
            self._validate(task_id, claim=claim)
            result = await asyncio.wait_for(
                executor.submit(spec, claim["id"]),
                timeout=max(0.001, min(20, (spec.deadline_at - self.clock()) / 1000)),
            )
            result = Submission.model_validate(result)
            if (
                not result.accepted
                or result.task_id != task_id
                or result.dispatch_id != claim["id"]
            ):
                raise StoreError("SUBMISSION_UNVERIFIED")
            # Save a known run even when authority changed while submit was in flight.
            # This is control metadata for reconciliation, not permission to continue.
            with self.repository.transaction() as conn:
                if (
                    conn.execute(
                        "UPDATE yy_tasks SET remote_run_id=?,revision=revision+1,updated_at=? WHERE id=? AND fence=?",
                        (result.remote_run_id, self.clock(), task_id, claim["fence"]),
                    ).rowcount
                    != 1
                ):
                    raise StoreError("STALE_EXECUTOR")
                conn.execute(
                    "INSERT INTO yy_task_controls(task_id,next_poll_at) VALUES(?,?) ON CONFLICT(task_id) DO UPDATE SET next_poll_at=excluded.next_poll_at",
                    (task_id, self.clock() + 30000),
                )
            # A late response cannot revive a deleted, revoked or fenced submission.
            self._validate(task_id, claim=claim)
            with self.repository.transaction() as conn:
                conn.execute(
                    "UPDATE yy_outbox SET state='acked',revision=revision+1,updated_at=? WHERE id=? AND fence=?",
                    (self.clock(), claim["id"], claim["fence"]),
                )
            return {
                "id": task_id,
                "state": "running",
                "remote_run_id": result.remote_run_id,
            }
        except BaseException:
            if claim is not None:
                with self.repository.transaction() as conn:
                    conn.execute(
                        "UPDATE yy_outbox SET state='uncertain',revision=revision+1,updated_at=? WHERE id=? AND fence=? AND state='claimed'",
                        (self.clock(), claim["id"], claim["fence"]),
                    )
                    conn.execute(
                        "UPDATE yy_tasks SET state='uncertain',revision=revision+1,updated_at=? WHERE id=? AND fence=? AND state='running'",
                        (self.clock(), task_id, claim["fence"]),
                    )
            raise
        finally:
            self.scheduler.release(lease)

    async def poll(self, task_id) -> dict:
        """Poll a saved run read-only and atomically commit events with its cursor.

        Args:
            task_id: Previously accepted task, including after grant revocation.

        Returns:
            Current task status and last committed seq. No share is sent automatically.
        """
        self.repository.require_ready()
        conn = self.repository.connection
        row = conn.execute("SELECT * FROM yy_tasks WHERE id=?", (task_id,)).fetchone()
        dispatch = conn.execute(
            "SELECT * FROM yy_task_dispatches WHERE task_id=?", (task_id,)
        ).fetchone()
        if row is None or dispatch is None or not row["remote_run_id"]:
            raise StoreError("REMOTE_RUN_UNKNOWN")
        redacted = bool(row["source_invalidated"])
        spec = TaskSpec.model_validate_json(row["spec_json"]) if not redacted else None
        step = conn.execute(
            "SELECT capability_id FROM yy_task_steps WHERE task_id=? AND step_no=0",
            (task_id,),
        ).fetchone()
        if step is None:
            raise StoreError("EXECUTOR_UNBOUND")
        binding = self.bindings.get(step["capability_id"])
        if binding is None or binding[0] != dispatch["executor_id"]:
            raise StoreError("EXECUTOR_UNBOUND")
        cap = self.policy.capabilities[step["capability_id"]]
        if cap.version != dispatch["capability_version"]:
            raise StoreError("CAPABILITY_VERSION_CHANGED")
        # Reconciliation stays available after deadline or revocation; no new submit.
        batch = await asyncio.wait_for(
            binding[1].poll(row["remote_run_id"], row["remote_cursor"]), timeout=20
        )
        if not isinstance(batch, (tuple, list)) or len(batch) > 16:
            raise StoreError("INVALID_EVENT_BATCH")
        events = [ExecutorEvent.model_validate(item) for item in batch]
        with self.repository.transaction() as conn:
            current = conn.execute(
                "SELECT * FROM yy_tasks WHERE id=?", (task_id,)
            ).fetchone()
            if (
                current["fence"] != row["fence"]
                or current["remote_run_id"] != row["remote_run_id"]
            ):
                raise StoreError("STALE_EXECUTOR")
            redacted = bool(current["source_invalidated"])
            cursor, state = current["remote_cursor"], current["state"]
            for event in events:
                body = json.dumps(
                    event.model_dump(mode="json"),
                    sort_keys=True,
                    ensure_ascii=False,
                    separators=(",", ":"),
                    allow_nan=False,
                )
                digest = hashlib.sha256(body.encode()).hexdigest()
                old = conn.execute(
                    "SELECT * FROM yy_task_events WHERE task_id=? AND event_id=?",
                    (task_id, event.event_id),
                ).fetchone()
                if old:
                    if old["digest"] != digest:
                        raise StoreError("IDEMPOTENCY_CONFLICT")
                    continue
                if (
                    event.task_id != task_id
                    or event.remote_run_id != row["remote_run_id"]
                    or event.account_ref != dispatch["account_ref"]
                    or event.account_identity != dispatch["account_identity"]
                    or (not redacted and event.target != spec.target)
                ):
                    raise StoreError("EXECUTOR_IDENTITY_MISMATCH")
                if event.seq != cursor + 1:
                    raise StoreError("EXECUTOR_EVENT_GAP")
                if state not in {
                    "running",
                    "uncertain",
                    "blocked_external",
                    "cancelling",
                    "verifying",
                }:
                    raise StoreError("TERMINAL_EVENT_CONFLICT")
                if event.status == "succeeded" and not redacted:
                    validated = cap.result_schema.model_validate_json(
                        json.dumps(event.result, ensure_ascii=False, allow_nan=False)
                    ).model_dump(mode="json")
                    if validated != event.result:
                        raise StoreError("RESULT_SCHEMA_MISMATCH")
                if redacted:
                    body = json.dumps(
                        {
                            "task_id": task_id,
                            "remote_run_id": event.remote_run_id,
                            "event_id": event.event_id,
                            "seq": event.seq,
                            "status": event.status,
                            "redacted": True,
                        },
                        sort_keys=True,
                    )
                evidence_id = self.ingress.task_result(
                    conn,
                    task_id=task_id,
                    event_id=event.event_id,
                    body=body,
                    control_only=redacted,
                )
                conn.execute(
                    "INSERT INTO yy_task_events VALUES(?,?,?,?,?)",
                    (task_id, event.event_id, event.seq, digest, evidence_id),
                )
                link_evidence(
                    conn,
                    owner_kind="task",
                    owner_id=task_id,
                    evidence_id=evidence_id,
                    relation="result",
                )
                old_state = state
                if event.status != "progress":
                    # Terminal read evidence is verified before task completion.
                    conn.execute(
                        "UPDATE yy_tasks SET state='verifying' WHERE id=?", (task_id,)
                    )
                    state = (
                        "cancelled"
                        if event.status == "cancelled" and old_state == "cancelling"
                        else "succeeded"
                        if event.status == "succeeded" and not redacted
                        else "failed"
                    )
                    if event.status == "succeeded" and not redacted:
                        conn.execute(
                            "INSERT INTO yy_task_candidates(task_id,evidence_id,state) VALUES(?,?,'candidate')",
                            (task_id, evidence_id),
                        )
                    conn.execute(
                        "UPDATE yy_task_steps SET state=?,result_ref=? WHERE task_id=? AND step_no=0",
                        (state, evidence_id, task_id),
                    )
                cursor = event.seq
                conn.execute(
                    "INSERT INTO yy_audit VALUES(?,?,?,?,?,?,?,?,?,?)",
                    (
                        str(uuid4()),
                        "task-event:" + evidence_id,
                        "task",
                        task_id,
                        old_state,
                        state,
                        "EXECUTOR_" + event.status.upper(),
                        "core",
                        self.clock(),
                        digest,
                    ),
                )
            conn.execute(
                "UPDATE yy_tasks SET state=?,remote_cursor=?,revision=revision+1,updated_at=? WHERE id=?",
                (state, cursor, self.clock(), task_id),
            )
            conn.execute(
                "UPDATE yy_task_controls SET next_poll_at=? WHERE task_id=?",
                (self.clock() + 30000, task_id),
            )
        return {"id": task_id, "state": state, "cursor": cursor}

    async def cancel(self, task_id) -> dict:
        """Persist cancellation intent; only exact acknowledged cancellation is final.

        Args:
            task_id: Persisted task. Unknown submissions remain uncertain without a run ID.

        Returns:
            cancelled, cancelling or uncertain. No new task or dispatch is created.
        """
        self.repository.require_ready()
        with self.repository.transaction() as conn:
            task = conn.execute(
                "SELECT * FROM yy_tasks WHERE id=?", (task_id,)
            ).fetchone()
            if task is None:
                raise StoreError("INVALID_INPUT")
            if task["state"] in {"cancelled", "succeeded", "failed", "expired"}:
                return {"id": task_id, "state": task["state"]}
            if task["state"] == "ready":
                if conn.execute(
                    "SELECT 1 FROM yy_outbox WHERE kind='task_dispatch' AND payload_ref=? AND state!='prepared'",
                    (task_id,),
                ).fetchone():
                    raise StoreError("DISPATCH_UNRESOLVED")
                conn.execute(
                    "UPDATE yy_tasks SET state='cancelled',cancel_requested_at=?,revision=revision+1,updated_at=? WHERE id=?",
                    (self.clock(), self.clock(), task_id),
                )
                conn.execute(
                    "UPDATE yy_task_steps SET state='cancelled' WHERE task_id=? AND state='prepared'",
                    (task_id,),
                )
                conn.execute(
                    "INSERT INTO yy_audit VALUES(?,?,?,?,?,?,?,?,?,?)",
                    (
                        str(uuid4()),
                        "cancel-ready:" + task_id,
                        "task",
                        task_id,
                        "ready",
                        "cancelled",
                        "CANCELLED_BEFORE_DISPATCH",
                        "core",
                        self.clock(),
                        "",
                    ),
                )
                conn.execute(
                    "UPDATE yy_outbox SET state='dead',revision=revision+1,updated_at=? WHERE kind='task_dispatch' AND payload_ref=? AND state='prepared'",
                    (self.clock(), task_id),
                )
                return {"id": task_id, "state": "cancelled"}
            if task["state"] not in {
                "running",
                "cancelling",
                "uncertain",
                "blocked_external",
            }:
                raise StoreError("INVALID_TRANSITION")
            conn.execute(
                "UPDATE yy_tasks SET cancel_requested_at=COALESCE(cancel_requested_at,?),revision=revision+1,updated_at=? WHERE id=?",
                (self.clock(), self.clock(), task_id),
            )
            conn.execute(
                "INSERT INTO yy_audit VALUES(?,?,?,?,?,?,?,?,?,?)",
                (
                    str(uuid4()),
                    "cancel-request:" + task_id,
                    "task",
                    task_id,
                    task["state"],
                    task["state"],
                    "CANCEL_REQUESTED",
                    "core",
                    self.clock(),
                    "",
                ),
            )
            if not task["remote_run_id"]:
                conn.execute(
                    "UPDATE yy_tasks SET state='uncertain' WHERE id=?", (task_id,)
                )
                return {"id": task_id, "state": "uncertain"}
            dispatch = conn.execute(
                "SELECT * FROM yy_task_dispatches WHERE task_id=?", (task_id,)
            ).fetchone()
            step = conn.execute(
                "SELECT capability_id FROM yy_task_steps WHERE task_id=? AND step_no=0",
                (task_id,),
            ).fetchone()
            binding = self.bindings.get(step["capability_id"]) if step else None
            cap = self.policy.capabilities.get(step["capability_id"]) if step else None
            if (
                binding is None
                or dispatch is None
                or binding[0] != dispatch["executor_id"]
                or cap.version != dispatch["capability_version"]
            ):
                raise StoreError("EXECUTOR_UNBOUND")
            cancel_id = str(
                uuid5(
                    NAMESPACE_URL,
                    "yingying:cancel:" + task_id + ":" + str(task["fence"]),
                )
            )
            conn.execute(
                "INSERT INTO yy_task_controls VALUES(?,?,?,'prepared') ON CONFLICT(task_id) DO UPDATE SET cancel_id=excluded.cancel_id",
                (task_id, self.clock() + 30000, cancel_id),
            )
            if not cap.supports_cancel:
                conn.execute(
                    "UPDATE yy_task_controls SET cancel_status='unsupported' WHERE task_id=?",
                    (task_id,),
                )
                conn.execute(
                    "UPDATE yy_tasks SET state='uncertain' WHERE id=?", (task_id,)
                )
                return {"id": task_id, "state": "uncertain"}
            # Unknown runs may only be reconciled by status, not inferred cancelled.
            if task["state"] in {"running", "cancelling"}:
                conn.execute(
                    "UPDATE yy_tasks SET state='cancelling' WHERE id=?", (task_id,)
                )
        try:
            ack = CancelAck.model_validate(
                await asyncio.wait_for(
                    binding[1].cancel(task["remote_run_id"], cancel_id), timeout=20
                )
            )
            if ack.cancel_id != cancel_id or ack.remote_run_id != task["remote_run_id"]:
                raise StoreError("CANCEL_ACK_MISMATCH")
            with self.repository.transaction() as conn:
                current = conn.execute(
                    "SELECT * FROM yy_tasks WHERE id=?", (task_id,)
                ).fetchone()
                if (
                    current["fence"] != task["fence"]
                    or current["remote_run_id"] != task["remote_run_id"]
                ):
                    raise StoreError("STALE_EXECUTOR")
                conn.execute(
                    "UPDATE yy_task_controls SET cancel_status=?,next_poll_at=? WHERE task_id=?",
                    (ack.status, self.clock() + 30000, task_id),
                )
                if current["state"] == "cancelling":
                    state = (
                        "cancelled"
                        if ack.status == "acknowledged"
                        else "uncertain"
                        if ack.status == "unsupported"
                        else "cancelling"
                    )
                    conn.execute(
                        "UPDATE yy_tasks SET state=?,revision=revision+1,updated_at=? WHERE id=?",
                        (state, self.clock(), task_id),
                    )
                else:
                    state = current["state"]
                if state == "cancelled":
                    conn.execute(
                        "UPDATE yy_task_steps SET state='cancelled' WHERE task_id=? AND state IN ('prepared','running')",
                        (task_id,),
                    )
                conn.execute(
                    "INSERT INTO yy_audit VALUES(?,?,?,?,?,?,?,?,?,?)",
                    (
                        str(uuid4()),
                        cancel_id,
                        "task",
                        task_id,
                        current["state"],
                        state,
                        "CANCEL_" + ack.status.upper(),
                        "core",
                        self.clock(),
                        "",
                    ),
                )
            return {"id": task_id, "state": state}
        except BaseException:
            with self.repository.transaction() as conn:
                conn.execute(
                    "UPDATE yy_task_controls SET cancel_status='unknown' WHERE task_id=?",
                    (task_id,),
                )
                conn.execute(
                    "UPDATE yy_tasks SET state='uncertain',revision=revision+1,updated_at=? WHERE id=? AND state='cancelling' AND fence=?",
                    (self.clock(), task_id, task["fence"]),
                )
            raise
