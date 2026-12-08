"""Persist local jobs and fenced resource leases without invoking models."""

from collections.abc import Callable
from uuid import uuid4

from .contracts import ScopeKey
from .store import Repository, StoreError


class Scheduler:
    """Own short transactional queue and lease operations.

    Args:
        repository: Unified database.
        clock: Injected UTC epoch-millisecond clock.
    """

    def __init__(self, repository: Repository, clock: Callable[[], int]):
        self.repository, self.clock = repository, clock

    def acquire(
        self,
        resource: str,
        holder: str,
        *,
        ttl_ms: int,
        priority: int = 30,
        preempt: bool = False,
        preemptible: bool = False,
    ) -> dict:
        """Acquire/renew a resource; only conversation work can be preempted.

        Args:
            resource: Application resource key.
            holder: Unique worker/job identity.
            ttl_ms: Positive bounded lease duration.
            priority: Lower values win conversation preemption.
            preempt: Permit a higher-priority conversation to fence its predecessor.
            preemptible: Permit direct input to interrupt this generation lease.

        Returns:
            Lease with a monotonically increasing fence.

        Raises:
            StoreError: Resource is busy or input is invalid.
        """
        if (
            not resource
            or not holder
            or type(ttl_ms) is not int
            or not 1 <= ttl_ms <= 300000
        ):
            raise StoreError("INVALID_INPUT")
        now = self.clock()
        with self.repository.transaction() as conn:
            previous = conn.execute(
                "SELECT * FROM yy_leases WHERE resource_key=?", (resource,)
            ).fetchone()
            if (
                previous
                and previous["holder_id"] != holder
                and previous["expires_at"] > now
            ):
                if not (
                    preempt
                    and previous["preemptible"]
                    and resource.startswith("conversation:")
                    and priority < previous["priority"]
                ):
                    raise StoreError("RESOURCE_BUSY")
            fence = (
                previous["fence"]
                if previous
                and previous["holder_id"] == holder
                and previous["expires_at"] > now
                else (previous["fence"] + 1 if previous else 1)
            )
            conn.execute(
                "INSERT INTO yy_leases VALUES(?,?,?,?,?,?) ON CONFLICT(resource_key) DO UPDATE SET holder_id=excluded.holder_id,expires_at=excluded.expires_at,fence=excluded.fence,priority=excluded.priority,preemptible=excluded.preemptible",
                (resource, holder, now + ttl_ms, fence, priority, int(preemptible)),
            )
            return {
                "resource": resource,
                "holder": holder,
                "fence": fence,
                "expires_at": now + ttl_ms,
            }

    def validate(self, lease: dict) -> None:
        """Reject an expired, replaced or released executor.

        Args:
            lease: Previously acquired lease.

        Raises:
            StoreError: Fence, holder or expiry is no longer current.
        """
        if not self.repository.connection.execute(
            "SELECT 1 FROM yy_leases WHERE resource_key=? AND holder_id=? AND fence=? AND expires_at>?",
            (lease["resource"], lease["holder"], lease["fence"], self.clock()),
        ).fetchone():
            raise StoreError("STALE_EXECUTOR")

    def release(self, lease: dict) -> None:
        """Release only this fence, retaining the monotonic counter.

        Args:
            lease: Lease to release; a stale release cannot affect its successor.
        """
        with self.repository.transaction() as conn:
            conn.execute(
                "UPDATE yy_leases SET expires_at=0 WHERE resource_key=? AND holder_id=? AND fence=?",
                (lease["resource"], lease["holder"], lease["fence"]),
            )

    def offer(
        self,
        *,
        command_id: str,
        scope: str,
        kind: str,
        dedup_key: str,
        payload_ref: str,
        priority: int,
        due_at: int,
        expires_at: int | None = None,
    ) -> dict:
        """Offer immutable deduplicated work; returning a row never dispatches it.

        Args:
            command_id: Idempotent command identity.
            scope: Trusted audience.
            kind: Registered local job kind.
            dedup_key: Stable cause-specific key.
            payload_ref: Protected application reference.
            priority: Lower values run first.
            due_at: UTC deadline for eligibility.
            expires_at: Optional absolute expiry.

        Returns:
            Persisted job identity and duplicate flag.
        """
        self.repository.require_ready()
        ScopeKey.parse(scope)
        payload = {
            "scope": scope,
            "kind": kind,
            "dedup_key": dedup_key,
            "payload_ref": payload_ref,
            "priority": priority,
            "due_at": due_at,
            "expires_at": expires_at,
            "expected_revision": 0,
        }

        def apply(conn):
            previous = conn.execute(
                "SELECT * FROM yy_jobs WHERE dedup_key=?", (dedup_key,)
            ).fetchone()
            if previous:
                if (previous["scope"], previous["kind"], previous["payload_ref"]) != (
                    scope,
                    kind,
                    payload_ref,
                ):
                    raise StoreError("IDEMPOTENCY_CONFLICT")
                return {"id": previous["id"], "duplicate": True}
            identity, now = str(uuid4()), self.clock()
            conn.execute(
                "INSERT INTO yy_jobs(id,revision,created_at,updated_at,kind,scope,dedup_key,payload_ref,priority,state,due_at,expires_at) VALUES(?,1,?,?,?,?,?,?,?,'pending',?,?)",
                (
                    identity,
                    now,
                    now,
                    kind,
                    scope,
                    dedup_key,
                    payload_ref,
                    priority,
                    due_at,
                    expires_at,
                ),
            )
            return {"id": identity, "duplicate": False}

        return self.repository.command(command_id, payload, apply)

    def claim(
        self,
        worker: str,
        *,
        ttl_ms: int = 30000,
        kinds: tuple[str, ...] = ("ingress",),
        scope: str | None = None,
        job_id: str | None = None,
    ) -> dict | None:
        """Claim one due local job, ordered by priority and age.

        Args:
            worker: Unique executor identity.
            ttl_ms: Claim duration.
            kinds: Explicit handler kinds; unknown work remains queued.

        Returns:
            Claimed job or None. Expired claims get a new fence.
        """
        self.repository.require_ready()
        if not kinds or not 1 <= ttl_ms <= 300000:
            raise StoreError("INVALID_INPUT")
        now = self.clock()
        with self.repository.transaction() as conn:
            conn.execute(
                "UPDATE yy_jobs SET state='expired',revision=revision+1,updated_at=? WHERE state IN ('pending','claimed') AND expires_at IS NOT NULL AND expires_at<=?",
                (now, now),
            )
            conn.execute(
                "UPDATE yy_jobs SET state='pending',lease_owner=NULL,revision=revision+1,updated_at=? WHERE state='claimed' AND lease_until<=?",
                (now, now),
            )
            row = conn.execute(
                "SELECT * FROM yy_jobs WHERE state='pending' AND due_at<=? AND kind IN ("
                + ",".join("?" for _ in kinds)
                + ") AND (? IS NULL OR scope=?) AND (? IS NULL OR id=?) ORDER BY CASE WHEN priority=20 AND expires_at IS NOT NULL AND expires_at<=? THEN 5 WHEN priority IN (40,60) THEN max(30,priority-max(0,(?-created_at)/1800000)) ELSE priority END,due_at,created_at,id LIMIT 1",
                (now, *kinds, scope, scope, job_id, job_id, now + 60000, now),
            ).fetchone()
            if row is None:
                return None
            conn.execute(
                "UPDATE yy_jobs SET state='claimed',lease_owner=?,lease_until=?,fence=fence+1,attempts=attempts+1,revision=revision+1,updated_at=? WHERE id=?",
                (worker, now + ttl_ms, now, row["id"]),
            )
            return dict(
                conn.execute(
                    "SELECT * FROM yy_jobs WHERE id=?", (row["id"],)
                ).fetchone()
            )

    def finish(self, job: dict) -> None:
        """Acknowledge only the current non-expired job claim.

        Args:
            job: Claimed row, including worker and fence.

        Raises:
            StoreError: Old workers cannot complete a replacement claim.
        """
        self.end(job, state="completed", reason="COMPLETED")

    def end(self, job: dict, *, state: str, reason: str) -> None:
        """Persist a terminal local-job outcome under its current fence.

        Args:
            job: Active claim.
            state: completed, failed or cancelled.
            reason: Safe application reason code.
        """
        self.repository.require_ready()
        if state not in {"completed", "failed", "cancelled"}:
            raise StoreError("INVALID_INPUT")
        with self.repository.transaction() as conn:
            count = conn.execute(
                "UPDATE yy_jobs SET state=?,reason_code=?,revision=revision+1,updated_at=? WHERE id=? AND state='claimed' AND fence=? AND lease_owner=? AND lease_until>?",
                (
                    state,
                    reason,
                    self.clock(),
                    job["id"],
                    job["fence"],
                    job["lease_owner"],
                    self.clock(),
                ),
            ).rowcount
            if count != 1:
                raise StoreError("STALE_EXECUTOR")

    def defer(self, job: dict, *, delay_ms: int = 500, on_defer=None) -> None:
        """Return local work to the queue atomically with an optional state update.

        Args:
            job: Current fenced claim.
            delay_ms: Non-negative backoff delay before the job becomes due again.
            on_defer: Optional update in the transaction that releases the claim.
        """
        if type(delay_ms) is not int or delay_ms < 0:
            raise StoreError("INVALID_INPUT")
        with self.repository.transaction() as conn:
            if (
                conn.execute(
                    "UPDATE yy_jobs SET state='pending',lease_owner=NULL,lease_until=NULL,due_at=?,revision=revision+1,updated_at=? WHERE id=? AND state='claimed' AND fence=? AND lease_owner=?",
                    (
                        self.clock() + delay_ms,
                        self.clock(),
                        job["id"],
                        job["fence"],
                        job["lease_owner"],
                    ),
                ).rowcount
                != 1
            ):
                raise StoreError("STALE_EXECUTOR")
            if on_defer is not None:
                on_defer(conn)
