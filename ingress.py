"""Atomic archival and scheduling of trusted input, without dispatching."""

from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Callable
from uuid import NAMESPACE_URL, uuid4, uuid5

from .contracts import Actor, IngestResult, InputEvent, ScopeKey
from .store import Repository, StoreError


class Ingress:
    """Persist input from an adapter bound by the runtime.

    Args:
        repository: Unified state repository.
        clock: Injected UTC epoch-millisecond clock.
        payloads: Optional protected payload store used by the bound runtime.
    """

    def __init__(
        self, repository: Repository, clock: Callable[[], int], *, payloads=None
    ):
        self.repository = repository
        self.clock = clock
        self.payloads = payloads

    def task_result(
        self, conn, *, task_id: str, event_id: str, body: str, control_only=False
    ) -> str:
        """Archive a bound executor event inside the cursor owner's transaction.

        Args:
            conn: Existing unified write transaction.
            task_id: Persisted task; its scope is authoritative.
            event_id: Stable executor event identity within this task.
            body: Bounded normalized event, not a public message envelope.
            control_only: Retain only non-content status after source deletion.

        Returns:
            Evidence ID, atomically persisted with payload and ingress work.
        """
        if (
            conn is not self.repository.connection
            or not conn.in_transaction
            or self.payloads is None
        ):
            raise StoreError("INVALID_INPUT")
        task = conn.execute("SELECT * FROM yy_tasks WHERE id=?", (task_id,)).fetchone()
        if control_only:
            data = json.loads(body)
            if data.get("redacted") is not True or set(data) != {
                "task_id",
                "remote_run_id",
                "event_id",
                "seq",
                "status",
                "redacted",
            }:
                raise StoreError("INVALID_CONTROL_EVENT")
        if task is None or (task["source_invalidated"] and not control_only):
            raise StoreError("SOURCE_DELETED")
        scope, now = task["scope"], self.clock()
        if scope == "internal/yingying":
            actor = Actor(
                platform_instance="internal", account_id="yingying", kind="service"
            )
        else:
            parsed = ScopeKey.parse(scope)
            actor = Actor(
                platform_instance=parsed.platform_instance,
                account_id=parsed.bot_account,
                kind="service",
            )
        identity = str(
            uuid5(NAMESPACE_URL, "yingying:task-result:" + task_id + ":" + event_id)
        )
        ref = str(uuid5(NAMESPACE_URL, "yingying:task-payload:" + identity))
        digest = hashlib.sha256(body.encode()).hexdigest()
        old = conn.execute(
            "SELECT * FROM yy_evidence WHERE id=?", (identity,)
        ).fetchone()
        if old:
            if old["scope"] != scope or old["digest"] != digest:
                raise StoreError("IDEMPOTENCY_CONFLICT")
            if old["status"] != "active":
                raise StoreError("SOURCE_DELETED")
            return identity
        self.payloads.stage(scope=scope, text=body, reference=ref)
        try:
            conn.execute(
                "INSERT INTO yy_evidence(id,revision,created_at,updated_at,kind,scope,visibility,actor_id,occurred_at,external_id,adapter_event_id,payload_ref,digest,status,source_type,ingest_seq,actor_json,quoted_sources_json,priority_hint) VALUES(?,1,?,?,'tool_result',?,?,?,?,NULL,?,?,?,'active','executor',(SELECT COALESCE(max(ingest_seq),0)+1 FROM yy_evidence),?,'[]',1)",
                (
                    identity,
                    now,
                    now,
                    scope,
                    "internal" if scope == "internal/yingying" else "scope",
                    actor.key,
                    now,
                    "task-event:" + identity,
                    ref,
                    digest,
                    actor.model_dump_json(),
                ),
            )
            self.payloads.materialize(
                conn, ref=ref, scope=scope, evidence_id=identity, expected_digest=digest
            )
            if not control_only:
                conn.execute(
                    "INSERT INTO yy_evidence_dependencies SELECT ?,e.id,e.revision FROM yy_evidence_links l JOIN yy_evidence e ON e.id=l.evidence_id WHERE l.owner_kind='task' AND l.owner_id=? AND l.relation='source'",
                    (identity, task_id),
                )
            conn.execute(
                "INSERT INTO yy_jobs(id,revision,created_at,updated_at,kind,scope,dedup_key,payload_ref,priority,state,due_at) VALUES(?,1,?,?,'ingress',?,?,?,30,'pending',?)",
                (str(uuid4()), now, now, scope, "ingress:" + identity, identity, now),
            )
            conn.execute(
                "INSERT INTO yy_audit VALUES(?,?,?,?,?,?,?,?,?,?)",
                (
                    str(uuid4()),
                    "task-event:" + identity,
                    "evidence",
                    identity,
                    None,
                    "active",
                    "EXECUTOR_RESULT",
                    "core",
                    now,
                    digest,
                ),
            )
        finally:
            self.payloads.discard(ref)
        return identity

    async def accept(
        self,
        event: InputEvent,
        *,
        directed: bool | None = None,
        message_ttl_ms: int | None = None,
        group_entry_kind: str | None = None,
        images: tuple = (),
        media: tuple = (),
    ) -> IngestResult:
        """Archive once and enqueue one local processing job atomically.

        Args:
            event: Validated adapter input, never a model-supplied identity.
            directed: Trusted explicit mention/private-message route, if known.
            group_entry_kind: Classification of the trusted group input, for diagnostics.

        Returns:
            Evidence and job references. A duplicate does not enqueue again.

        Raises:
            StoreError: An identity was reused for incompatible evidence.
            sqlite3.Error: Storage failed; no job can be dispatched.
        """
        self.repository.require_ready()
        if directed is not None and (
            type(directed) is not bool or event.kind != "message"
        ):
            raise StoreError("INVALID_INPUT")
        if message_ttl_ms is not None and (
            event.kind != "message"
            or type(message_ttl_ms) is not int
            or message_ttl_ms <= 0
        ):
            raise StoreError("INVALID_INPUT")
        now = self.clock()

        def apply(conn):
            if event.external_message_id:
                previous = conn.execute(
                    "SELECT * FROM yy_evidence WHERE scope=? AND kind=? AND external_id=?",
                    (event.scope, event.kind, event.external_message_id),
                ).fetchone()
            else:
                previous = conn.execute(
                    "SELECT * FROM yy_evidence WHERE scope=? AND kind=? "
                    "AND external_id IS NULL AND adapter_event_id=?",
                    (event.scope, event.kind, event.adapter_event_id),
                ).fetchone()
            if previous:
                if previous["status"] == "active" and (
                    previous["digest"] != event.digest
                    or previous["actor_id"] != event.actor.key
                ):
                    raise StoreError("IDEMPOTENCY_CONFLICT")
                job = conn.execute(
                    "SELECT id FROM yy_jobs WHERE dedup_key=?",
                    ("ingress:" + previous["id"],),
                ).fetchone()
                if not job:
                    raise StoreError("STORAGE_UNAVAILABLE")
                route = conn.execute(
                    "SELECT directed FROM yy_input_routes WHERE evidence_id=?",
                    (previous["id"],),
                ).fetchone()
                if directed is not None and (
                    route is None or route[0] != int(directed)
                ):
                    raise StoreError("IDEMPOTENCY_CONFLICT")
                return {
                    "evidence_id": previous["id"],
                    "revision": previous["revision"],
                    "job_id": job["id"],
                    "duplicate": True,
                }
            evidence_id, job_id = str(uuid4()), str(uuid4())
            if event.kind == "message":
                conn.execute(
                    "INSERT INTO yy_conversations VALUES(?,1) ON CONFLICT(scope) DO UPDATE SET revision=revision+1",
                    (event.scope,),
                )
            conn.execute(
                "INSERT INTO yy_evidence (id,revision,created_at,updated_at,kind,scope,"
                "visibility,actor_id,occurred_at,external_id,adapter_event_id,payload_ref,"
                "digest,status,source_type,actor_json,quoted_sources_json,ingest_seq) "
                "VALUES (?,1,?,?,?,?, 'scope',?,?,?,?,?,?,'active','adapter',?,?,"
                "(SELECT COALESCE(max(ingest_seq),0)+1 FROM yy_evidence))",
                (
                    evidence_id,
                    now,
                    now,
                    event.kind,
                    event.scope,
                    event.actor.key,
                    event.occurred_at,
                    event.external_message_id,
                    event.adapter_event_id,
                    event.payload_ref,
                    event.digest,
                    event.actor.model_dump_json(),
                    json.dumps([q.model_dump() for q in event.quoted_sources]),
                ),
            )
            if directed is not None:
                conn.execute(
                    "INSERT INTO yy_input_routes VALUES(?,?)",
                    (evidence_id, int(directed)),
                )
            if images:
                from .images import store_images

                store_images(conn, evidence_id, images, now_ms=now)
            if media:
                from .temporal_media import store_media

                store_media(conn, evidence_id, media)
            if self.payloads is not None:
                self.payloads.materialize(
                    conn,
                    ref=event.payload_ref,
                    scope=event.scope,
                    evidence_id=evidence_id,
                    expected_digest=event.digest,
                )
                for quote in event.quoted_sources:
                    self.payloads.materialize(
                        conn,
                        ref=quote.payload_ref,
                        scope=event.scope,
                        evidence_id=evidence_id,
                    )
            text = (
                self.payloads.read(event.payload_ref, scope=event.scope)
                if self.payloads is not None
                else ""
            )
            high_value = event.kind == "tool_result" or bool(
                re.search(r"更正|纠正|我(?:答应|保证|承诺)|记住|改口", text)
            )
            conn.execute(
                "UPDATE yy_evidence SET priority_hint=? WHERE id=?",
                (int(high_value), evidence_id),
            )
            conn.execute(
                "INSERT INTO yy_jobs (id,revision,created_at,updated_at,kind,scope,"
                "dedup_key,payload_ref,priority,state,due_at,expires_at) "
                "VALUES (?,1,?,?,'ingress',?,?,?,10,'pending',?,?)",
                (
                    job_id,
                    now,
                    now,
                    event.scope,
                    "ingress:" + evidence_id,
                    evidence_id,
                    now,
                    now + message_ttl_ms if message_ttl_ms is not None else None,
                ),
            )
            if group_entry_kind is not None:
                conn.execute(
                    "INSERT INTO yy_group_turn_inputs(job_id,entry_kind) VALUES(?,?)",
                    (job_id, group_entry_kind),
                )
            conn.execute(
                "INSERT INTO yy_audit VALUES(?,?,?,?,?,?,?,?,?,?)",
                (
                    str(uuid4()),
                    event.command_id,
                    "evidence",
                    evidence_id,
                    None,
                    "active",
                    "INGRESS_ACCEPTED",
                    "adapter",
                    now,
                    event.digest,
                ),
            )
            return {
                "evidence_id": evidence_id,
                "revision": 1,
                "job_id": job_id,
                "duplicate": False,
            }

        result = IngestResult.model_validate(
            self.repository.command(
                event.command_id,
                {
                    **event.model_dump(mode="json"),
                    **({"directed": directed} if directed is not None else {}),
                    **(
                        {"image_positions": [item.position for item in images]}
                        if images
                        else {}
                    ),
                    **(
                        {"media_positions": [item.position for item in media]}
                        if media
                        else {}
                    ),
                },
                apply,
            )
        )
        if self.payloads is not None:
            for ref in (
                event.payload_ref,
                *(quote.payload_ref for quote in event.quoted_sources),
            ):
                self.payloads.discard(ref)
        return result
