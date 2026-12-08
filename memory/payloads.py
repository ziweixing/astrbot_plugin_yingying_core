"""Own scoped raw evidence bodies in the same authoritative SQLite database."""

import hashlib
import sqlite3
from collections.abc import Callable
from uuid import uuid4

from ..contracts import ScopeKey
from ..store import Repository, StoreError


class Payloads:
    """Stage adapter input and persist it with its evidence and ingress job.

    Args:
        repository: Unified memory database, never a second long-term store.
        clock: Injected epoch-millisecond clock.
    """

    def __init__(self, repository: Repository, clock: Callable[[], int]):
        self.repository, self.clock = repository, clock
        self.staged: dict[str, tuple[str, str]] = {}

    def stage(self, *, scope: str, text: str, reference: str | None = None) -> str:
        """Allocate an opaque reference to temporary adapter input.

        Args:
            scope: Trusted adapter audience.
            text: Raw text, bounded to 64 KiB UTF-8 per payload.
            reference: Optional stable adapter-owned reference for recovery.

        Returns:
            New UUID reference. No database writes or pathname interpretation occur.
        """
        self.repository.require_ready()
        if scope != "internal/yingying":
            ScopeKey.parse(scope)
        if (
            not isinstance(text, str)
            or len(text.encode("utf-8")) > 65536
            or len(self.staged) >= 512
        ):
            raise StoreError("INVALID_INPUT")
        ref = reference or str(uuid4())
        if ref in self.staged and self.staged[ref] != (scope, text):
            raise StoreError("IDEMPOTENCY_CONFLICT")
        self.staged[ref] = (scope, text)
        return ref

    def discard(self, ref: str) -> None:
        """Drop temporary input after acceptance or explicit adapter cancellation.

        Args:
            ref: Staged reference; absent values are harmless.
        """
        self.staged.pop(ref, None)

    def materialize(
        self,
        conn: sqlite3.Connection,
        *,
        ref: str,
        scope: str,
        evidence_id: str,
        expected_digest: str | None = None,
    ) -> None:
        """Persist a staged body in the caller's ingress transaction only.

        Args:
            conn: Existing transaction connection from the unified repository.
            ref: Opaque staged reference.
            scope: Evidence audience, checked independently of the pointer.
            evidence_id: Sole owning evidence row.
            expected_digest: Optional SHA-256 from the adapter input contract.

        Raises:
            StoreError: Scope, ownership, digest or transaction validation failed.
        """
        if conn is not self.repository.connection or not conn.in_transaction:
            raise StoreError("INVALID_INPUT")
        stored = conn.execute(
            "SELECT scope,owner_evidence_id,digest,status FROM yy_payloads WHERE id=?",
            (ref,),
        ).fetchone()
        if stored:
            if (
                stored["scope"] != scope
                or stored["owner_evidence_id"] != evidence_id
                or stored["status"] != "active"
            ):
                raise StoreError("SCOPE_DENIED")
            if expected_digest is not None and stored["digest"] != expected_digest:
                raise StoreError("IDEMPOTENCY_CONFLICT")
            return
        pending = self.staged.get(ref)
        if pending is None or pending[0] != scope:
            raise StoreError("SCOPE_DENIED")
        digest = hashlib.sha256(pending[1].encode()).hexdigest()
        if expected_digest is not None and digest != expected_digest:
            raise StoreError("IDEMPOTENCY_CONFLICT")
        now = self.clock()
        conn.execute(
            "INSERT INTO yy_payloads VALUES(?,1,?,?,?,?,?,?,'active')",
            (ref, now, now, scope, evidence_id, pending[1], digest),
        )

    def read(self, ref: str, *, scope: str) -> str:
        """Read a live body only through its exact scope and active owner.

        Args:
            ref: Opaque body reference, never a filesystem path.
            scope: Authorized audience.

        Returns:
            Source text.

        Raises:
            StoreError: Body is absent, deleted or belongs to another audience.
        """
        self.repository.require_ready()
        if scope != "internal/yingying":
            ScopeKey.parse(scope)
        row = self.repository.connection.execute(
            "SELECT p.text FROM yy_payloads p JOIN yy_evidence e ON e.id=p.owner_evidence_id "
            "WHERE p.id=? AND p.scope=? AND e.scope=? AND p.status='active' AND e.status='active'",
            (ref, scope, scope),
        ).fetchone()
        if row is None:
            raise StoreError("SCOPE_DENIED")
        return row[0]
