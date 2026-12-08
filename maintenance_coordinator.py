"""Memory consolidation scheduling, recovery, and rolling summary coordinator."""

from datetime import datetime
from uuid import NAMESPACE_URL
from uuid import uuid4
from uuid import uuid5
import asyncio
import hashlib
import json
import sqlite3

from .contracts import ModelParameters, ScopeKey
from .memory.consolidation import PreparedConsolidation
from .store import StoreError


class MaintenanceCoordinator:
    """Coordinate runtime operations against the unified runtime instance."""

    def __init__(self, runtime) -> None:
        self.runtime = runtime

    def _ensure_db_healthy(self) -> bool:
        """Check disk headroom before maintenance; return False on low disk, raise on corrupt."""
        rt = self.runtime
        if rt.repository.corrupt:
            rt.state = "corrupt"
            if getattr(rt, "log_buffer", None) is not None:
                rt.log_buffer.record(
                    "ERROR",
                    f"Database read-only lock active before maintenance: {rt.repository.corrupt_reason}",
                    source="store",
                    code="DB_CORRUPT_READ_ONLY",
                    timestamp_ms=rt.clock(),
                )
            raise StoreError("DB_CORRUPT_READ_ONLY")
        if "check_health" in rt.repository.__dict__:
            health = rt.repository.check_health()
            if health["status"] == "corrupt":
                rt.state = "corrupt"
                if getattr(rt, "log_buffer", None) is not None:
                    rt.log_buffer.record(
                        "ERROR",
                        f"Database quick_check failed before maintenance: {health['reason']}",
                        source="store",
                        code="DB_CORRUPT_READ_ONLY",
                        timestamp_ms=rt.clock(),
                    )
                raise StoreError("DB_CORRUPT_READ_ONLY")
            if health["disk_low"]:
                if getattr(rt, "log_buffer", None) is not None:
                    rt.log_buffer.record(
                        "WARN",
                        f"Skipping background maintenance due to low disk space ({health['free_bytes']} bytes)",
                        source="maintenance",
                        code="DISK_SPACE_LOW",
                        timestamp_ms=rt.clock(),
                    )
                return False
            return True
        disk = rt.repository.check_disk_space(checked_at=rt.clock())
        if disk["disk_low"]:
            if getattr(rt, "log_buffer", None) is not None:
                rt.log_buffer.record(
                    "WARN",
                    f"Skipping background maintenance due to low disk space ({disk['free_bytes']} bytes)",
                    source="maintenance",
                    code="DISK_SPACE_LOW",
                    timestamp_ms=rt.clock(),
                )
            return False
        return True

    def schedule_maintenance(self) -> dict | None:
        """Persist one due extraction and its original request without model calls.

        Returns:
            New job identity or None. Failed windows require explicit local recovery;
            scanning never starts a paid retry merely because new evidence arrives.
        """
        rt = self.runtime
        rt.require_ready()
        if not self._ensure_db_healthy():
            return None
        if rt.release_profile is not None and not rt.release_profile.memory_enabled:
            return None
        if rt.release_profile and rt.release_profile.maintenance_recovery_once:
            return None
        if not rt.maintenance_limit:
            return None
        qq_mem = bool(
            rt.release_profile is not None
            and rt.release_profile.version == "mvp0-plugin-qq-v1"
            and rt.release_profile.memory_enabled
        )
        excluded = []
        while True:
            window = rt.consolidation.next_window(
                exclude_scopes=tuple(excluded),
                only_scope=rt.release_profile.owned_scope
                if rt.release_profile
                and rt.release_profile.version != "mvp0-plugin-qq-v1"
                else None,
                allow_drain=bool(qq_mem and rt.release_profile.memory_drain_enabled),
            )
            if window is None:
                return None
            excluded.append(window.scope)
            if rt.release_profile and not rt.release_profile.allows_scope(
                window.scope
            ):
                continue
            placeholders = ",".join("?" for _ in window.evidence_ids)
            if rt.repository.connection.execute(
                "SELECT 1 FROM yy_jobs j JOIN yy_maintenance_sources s ON s.job_id=j.id WHERE j.kind='consolidate' AND j.scope=? AND j.state='failed' AND NOT EXISTS (WITH RECURSIVE descendants(id) AS (SELECT recovery_job_id FROM yy_maintenance_recoveries WHERE failed_job_id=j.id UNION ALL SELECT r.recovery_job_id FROM yy_maintenance_recoveries r JOIN descendants d ON r.failed_job_id=d.id) SELECT 1 FROM descendants d JOIN yy_jobs child ON child.id=d.id WHERE child.state='completed') AND s.evidence_id IN ("
                + placeholders
                + ") LIMIT 1",
                (window.scope, *window.evidence_ids),
            ).fetchone():
                continue
            if rt.repository.connection.execute(
                "SELECT 1 FROM yy_jobs WHERE kind='consolidate' AND scope=? AND state IN ('pending','claimed')",
                (window.scope,),
            ).fetchone():
                continue
            progress = [
                dict(row)
                for row in rt.repository.connection.execute(
                    "SELECT * FROM yy_fragment_progress WHERE scope=? AND complete=0 ORDER BY evidence_id",
                    (window.scope,),
                )
            ]
            digest = hashlib.sha256(
                json.dumps(
                    {"window": window.model_dump(mode="json"), "progress": progress},
                    sort_keys=True,
                ).encode()
            ).hexdigest()
            key = "consolidate:" + window.scope + ":" + digest
            if rt.repository.connection.execute(
                "SELECT 1 FROM yy_jobs WHERE dedup_key=?", (key,)
            ).fetchone():
                continue
            identity = str(uuid5(NAMESPACE_URL, key))
            prepared = rt.consolidation.prepare(
                window,
                payloads=rt.payloads,
                command_id="extract:" + identity,
                root_task=identity,
                provider_id=rt.provider_id,
                model=rt.model,
                deadline=rt.clock() + 60000,
                parameters=ModelParameters(thinking="disabled")
                if getattr(rt.gateway.adapter, "disable_maintenance_thinking", False)
                else None,
                input_cap=None if rt.token_limits_disabled else 4000,
                output_cap=None
                if rt.token_limits_disabled
                else 4096
                if getattr(rt.gateway.adapter, "disable_maintenance_thinking", False)
                else 600,
                persona_text=rt.current_persona().text,
                enhanced_prompt=bool(
                    rt.release_profile is not None
                    and rt.release_profile.version == "mvp0-plugin-qq-v1"
                    and rt.release_profile.memory_enabled
                    and rt.release_profile.memory_extraction_v2_enabled
                ),
                include_self_experience=bool(
                    qq_mem and rt.release_profile.self_experience_enabled
                ),
            )
            if rt.release_profile is not None:
                prepared = prepared.model_copy(
                    update={
                        "request": prepared.request.model_copy(
                            update={"profile": "m2-consolidate-v1"}
                        )
                    }
                )
            now = rt.clock()

            def apply(conn):
                conn.execute(
                    "INSERT INTO yy_jobs(id,revision,created_at,updated_at,kind,scope,dedup_key,payload_ref,priority,state,due_at,expires_at) VALUES(?,1,?,?,'consolidate',?,?,?,30,'pending',?,NULL)",
                    (
                        identity,
                        now,
                        now,
                        window.scope,
                        key,
                        identity,
                        now,
                    ),
                )
                conn.execute(
                    "INSERT INTO yy_maintenance_requests VALUES(?,?,?,'active')",
                    (identity, window.scope, prepared.model_dump_json()),
                )
                for ref in prepared.request.packet.evidence_refs:
                    conn.execute(
                        "INSERT INTO yy_maintenance_sources VALUES(?,?)",
                        (identity, ref.id),
                    )
                if window.reason_code == "DRAIN_LONG_TAIL" and rt._has_table(
                    conn, "yy_maintenance_drain_state"
                ):
                    conn.execute(
                        "INSERT INTO yy_maintenance_drain_state VALUES(1,?,?,1,?) "
                        "ON CONFLICT(id) DO UPDATE SET last_run_at=excluded.last_run_at,"
                        "last_scope=excluded.last_scope,"
                        "rotated_count=yy_maintenance_drain_state.rotated_count+1,"
                        "updated_at=excluded.updated_at",
                        (now, window.scope, now),
                    )
                return {"id": identity, "scope": window.scope}

            return rt.repository.command("schedule:" + identity, {"key": key}, apply)

    def recover_failed_maintenance(
        self,
        *,
        failed_job_id: str,
        expected_revision: int,
        command_id: str,
        operator_id: str,
        capability,
    ) -> dict:
        """Queue one explicitly authorized retry without changing the failed ledger.

        Only locally authorized, settled invalid-output failures are eligible. The
        original sources, scope, revisions and watermark are revalidated; a new
        paid call is never made by this method or by ordinary scheduling.
        """
        rt = self.runtime
        rt.require_ready()
        self._ensure_db_healthy()
        if capability is not rt.maintenance_recovery_capability:
            raise StoreError("ADMIN_CAPABILITY_REQUIRED")
        if (
            not isinstance(failed_job_id, str)
            or not failed_job_id.strip()
            or len(failed_job_id) > 128
            or not isinstance(operator_id, str)
            or not operator_id.strip()
            or len(operator_id) > 128
            or not isinstance(command_id, str)
            or not command_id.strip()
            or len(command_id) > 128
            or type(expected_revision) is not int
            or expected_revision < 1
        ):
            raise StoreError("INVALID_INPUT")
        if not rt.maintenance_limit or (
            rt.release_profile and not rt.release_profile.memory_enabled
        ):
            raise StoreError("MEMORY_DISABLED")
        command_payload = {
            "failed_job_id": failed_job_id,
            "expected_revision": expected_revision,
            "operator_id": operator_id,
        }
        previous = rt.repository.connection.execute(
            "SELECT payload_hash,result_json FROM yy_commands WHERE command_id=?",
            ("maintenance-recovery:" + command_id,),
        ).fetchone()
        if previous:
            digest = hashlib.sha256(
                json.dumps(
                    command_payload,
                    sort_keys=True,
                    separators=(",", ":"),
                    ensure_ascii=False,
                    allow_nan=False,
                ).encode()
            ).hexdigest()
            if previous["payload_hash"] != digest:
                raise StoreError("IDEMPOTENCY_CONFLICT")
            return json.loads(previous["result_json"])
        row = rt.repository.connection.execute(
            "SELECT j.*,m.prepared_json,m.status AS request_status FROM yy_jobs j "
            "JOIN yy_maintenance_requests m ON m.job_id=j.id WHERE j.id=?",
            (failed_job_id,),
        ).fetchone()
        if (
            not row
            or row["kind"] != "consolidate"
            or row["state"] != "failed"
            or row["reason_code"] != "INVALID_MODEL_OUTPUT"
            or row["revision"] != expected_revision
            or row["request_status"] != "active"
        ):
            raise StoreError("MAINTENANCE_RECOVERY_INELIGIBLE")
        if rt.release_profile and not rt.release_profile.allows_scope(row["scope"]):
            raise StoreError("SCOPE_DENIED")
        old = PreparedConsolidation.model_validate_json(row["prepared_json"])
        if (
            old.window.scope != row["scope"]
            or old.request.packet.scope != row["scope"]
            or old.request.root_task != failed_job_id
            or tuple(
                ref.id
                for ref in old.request.packet.evidence_refs[
                    : len(old.window.evidence_ids)
                ]
            )
            != old.window.evidence_ids
        ):
            raise StoreError("STALE_CONTEXT")
        identity = str(uuid5(NAMESPACE_URL, "maintenance-recovery:" + failed_job_id))
        prepared = rt.consolidation.prepare(
            old.window,
            payloads=rt.payloads,
            command_id="extract:" + identity,
            root_task=identity,
            provider_id=rt.provider_id,
            model=rt.model,
            deadline=rt.clock() + 60000,
            parameters=ModelParameters(thinking="disabled")
            if getattr(rt.gateway.adapter, "disable_maintenance_thinking", False)
            else None,
            input_cap=None if rt.token_limits_disabled else 4000,
            output_cap=None
            if rt.token_limits_disabled
            else 4096
            if getattr(rt.gateway.adapter, "disable_maintenance_thinking", False)
            else 600,
            persona_text=rt.current_persona().text,
        )
        if prepared.window != old.window:
            raise StoreError("STALE_CONTEXT")
        if rt.release_profile is not None:
            prepared = prepared.model_copy(
                update={
                    "request": prepared.request.model_copy(
                        update={"profile": "m2-consolidate-v1"}
                    )
                }
            )
        now = rt.clock()

        def apply(conn):
            live = conn.execute(
                "SELECT * FROM yy_jobs WHERE id=?", (failed_job_id,)
            ).fetchone()
            if (
                not live
                or live["state"] != "failed"
                or live["reason_code"] != "INVALID_MODEL_OUTPUT"
                or live["revision"] != expected_revision
                or live["scope"] != old.window.scope
            ):
                raise StoreError("MAINTENANCE_RECOVERY_INELIGIBLE")
            if conn.execute(
                "SELECT 1 FROM yy_maintenance_recoveries WHERE failed_job_id=?",
                (failed_job_id,),
            ).fetchone():
                raise StoreError("MAINTENANCE_RECOVERY_ALREADY_REQUESTED")
            calls = conn.execute(
                "SELECT id,state,request_digest FROM yy_model_calls WHERE root_task_id=? AND scope=?",
                (failed_job_id, live["scope"]),
            ).fetchall()
            if (
                len(calls) != 1
                or calls[0]["state"] != "completed"
                or calls[0]["request_digest"]
                != hashlib.sha256(old.request.model_dump_json().encode()).hexdigest()
                or not conn.execute(
                    "SELECT 1 FROM yy_call_attempts WHERE call_id=? AND state='settled'",
                    (calls[0]["id"],),
                ).fetchone()
                or conn.execute(
                    "SELECT 1 FROM yy_call_attempts WHERE call_id=? AND state!='settled'",
                    (calls[0]["id"],),
                ).fetchone()
            ):
                raise StoreError("MAINTENANCE_RECOVERY_UNSETTLED")
            watermark = conn.execute(
                "SELECT revision FROM yy_memory_watermarks WHERE scope=?",
                (live["scope"],),
            ).fetchone()
            if (watermark[0] if watermark else 0) != old.window.expected_revision:
                raise StoreError("STALE_CONTEXT")
            for ref in old.request.packet.evidence_refs:
                if not conn.execute(
                    "SELECT 1 FROM yy_evidence WHERE id=? AND revision=? AND status='active'",
                    (ref.id, ref.revision),
                ).fetchone():
                    raise StoreError("STALE_CONTEXT")
            from .memory.reflection import reflection_roots

            authorized = reflection_roots(
                conn, old.request.packet.reflection_refs, now=now
            )
            for ref in old.request.packet.evidence_refs:
                if (
                    not conn.execute(
                        "SELECT 1 FROM yy_evidence WHERE id=? AND scope=?",
                        (ref.id, live["scope"]),
                    ).fetchone()
                    and ref.id not in authorized
                ):
                    raise StoreError("STALE_CONTEXT")
            if conn.execute(
                "SELECT 1 FROM yy_jobs WHERE kind='consolidate' AND scope=? AND state IN ('pending','claimed')",
                (live["scope"],),
            ).fetchone():
                raise StoreError("RESOURCE_BUSY")
            conn.execute(
                "INSERT INTO yy_jobs(id,revision,created_at,updated_at,kind,scope,dedup_key,payload_ref,priority,state,due_at,expires_at) VALUES(?,1,?,?,'consolidate',?,?,?,30,'pending',?,NULL)",
                (
                    identity,
                    now,
                    now,
                    live["scope"],
                    "maintenance-recovery:" + failed_job_id,
                    identity,
                    now,
                ),
            )
            conn.execute(
                "INSERT INTO yy_maintenance_requests VALUES(?,?,?,'active')",
                (identity, live["scope"], prepared.model_dump_json()),
            )
            for ref in prepared.request.packet.evidence_refs:
                conn.execute(
                    "INSERT INTO yy_maintenance_sources VALUES(?,?)", (identity, ref.id)
                )
            conn.execute(
                "INSERT INTO yy_maintenance_recoveries VALUES(?,?,?,?,?)",
                (failed_job_id, identity, operator_id, command_id, now),
            )
            return {
                "id": identity,
                "scope": live["scope"],
                "failed_job_id": failed_job_id,
            }

        return rt.repository.command(
            "maintenance-recovery:" + command_id, command_payload, apply
        )

    def _recover_maintenance_receipts(self) -> int:
        """Reconcile committed batches before job expiry, without reading results.

        Returns:
            Jobs completed from exact batch-command and request-digest evidence.
            Startup calls this only after deletion replay and writer fencing.
        """
        rt = self.runtime
        recovered = 0
        with rt.repository.transaction() as conn:
            rows = conn.execute(
                "SELECT j.id,j.scope,m.prepared_json FROM yy_jobs j JOIN yy_maintenance_requests m ON m.job_id=j.id WHERE j.kind='consolidate' AND j.state IN ('pending','claimed','expired') AND m.status='active' AND (? IS NULL OR j.scope=?)",
                (
                    rt.release_profile.owned_scope
                    if rt.release_profile
                    and rt.release_profile.version != "mvp0-plugin-qq-v1"
                    else None,
                    rt.release_profile.owned_scope
                    if rt.release_profile
                    and rt.release_profile.version != "mvp0-plugin-qq-v1"
                    else None,
                ),
            ).fetchall()
            for row in rows:
                if rt.release_profile and not rt.release_profile.allows_scope(
                    row["scope"]
                ):
                    continue
                try:
                    prepared = PreparedConsolidation.model_validate_json(
                        row["prepared_json"]
                    )
                    request = prepared.request
                    if (
                        request.root_task != row["id"]
                        or request.packet.scope != row["scope"]
                        or prepared.window.scope != row["scope"]
                    ):
                        continue
                    batch_id = str(
                        uuid5(
                            NAMESPACE_URL, "yingying:consolidate:" + request.command_id
                        )
                    )
                    if not conn.execute(
                        "SELECT 1 FROM yy_commands WHERE command_id=?", (batch_id,)
                    ).fetchone():
                        continue
                    command = conn.execute(
                        "SELECT result_json FROM yy_commands WHERE command_id=?",
                        (request.command_id,),
                    ).fetchone()
                    if command is None:
                        continue
                    call_id = json.loads(command[0])["call_id"]
                    call = conn.execute(
                        "SELECT request_digest FROM yy_model_calls WHERE id=? AND scope=? AND root_task_id=? AND state='completed' AND result_redacted=0",
                        (call_id, row["scope"], row["id"]),
                    ).fetchone()
                    if (
                        call is None
                        or call[0]
                        != hashlib.sha256(
                            request.model_dump_json().encode()
                        ).hexdigest()
                    ):
                        continue
                except (ValueError, KeyError, TypeError):
                    continue
                conn.execute(
                    "UPDATE yy_jobs SET state='completed',reason_code='BATCH_RECEIPT_RECOVERED',lease_owner=NULL,lease_until=NULL,revision=revision+1,updated_at=? WHERE id=?",
                    (rt.clock(), row["id"]),
                )
                recovered += 1
        return recovered

    async def run_maintenance_next(self) -> bool:
        """Run one persistent extraction through the existing gateway and claims.

        Returns:
            Whether a job was claimed. Maintenance never sends platform messages.
        """
        rt = self.runtime
        rt.require_ready()
        if not self._ensure_db_healthy():
            return False
        if not rt.maintenance_limit:
            return False
        rt._recover_maintenance_receipts()
        recovery_target = None
        if rt.release_profile and rt.release_profile.maintenance_recovery_once:
            authorized = rt.repository.connection.execute(
                "SELECT recovery_job_id FROM yy_maintenance_recoveries WHERE failed_job_id=?",
                (rt.release_profile.maintenance_recovery_once,),
            ).fetchone()
            if authorized is None:
                return False
            recovery_target = authorized[0]
        job = rt.scheduler.claim(
            rt.owner + ":memory:" + str(uuid4()),
            ttl_ms=90000,
            kinds=("consolidate",),
            scope=rt.release_profile.owned_scope
            if rt.release_profile
            and rt.release_profile.version != "mvp0-plugin-qq-v1"
            else None,
            job_id=recovery_target,
        )
        if job is None:
            return False
        if rt.release_profile and not rt.release_profile.allows_scope(job["scope"]):
            rt.scheduler.end(job, state="cancelled", reason="SCOPE_DENIED")
            return True
        rt.maintaining.add(asyncio.current_task())
        leases = []
        try:
            try:
                for resource in ("memory:consolidate:" + job["scope"], "model:shared"):
                    leases.append(
                        rt.scheduler.acquire(
                            resource, job["id"], ttl_ms=90000, priority=30
                        )
                    )
            except StoreError as error:
                if error.code != "RESOURCE_BUSY":
                    raise
                rt.scheduler.defer(job)
                return True
            row = rt.repository.connection.execute(
                "SELECT * FROM yy_maintenance_requests WHERE job_id=?", (job["id"],)
            ).fetchone()
            if row is None or row["status"] != "active" or row["scope"] != job["scope"]:
                raise StoreError("STALE_CONTEXT")
            prepared = PreparedConsolidation.model_validate_json(row["prepared_json"])
            if (
                prepared.window.scope != job["scope"]
                or prepared.request.root_task != job["id"]
            ):
                raise StoreError("SCOPE_DENIED")
            day = (
                datetime.fromtimestamp(rt.clock() / 1000, rt.gateway.timezone)
                .date()
                .isoformat()
            )
            rt.gateway.configure_bucket(
                period=day,
                category="total",
                limit=None if rt.token_limits_disabled else rt.daily_limit,
            )
            rt.gateway.configure_bucket(
                period=day,
                category="purpose:consolidate",
                limit=None if rt.token_limits_disabled else rt.maintenance_limit,
            )
            rt.gateway.configure_bucket(
                period=job["id"],
                category="task",
                limit=None if rt.token_limits_disabled else rt.maintenance_limit,
            )
            for lease in leases:
                rt.scheduler.validate(lease)
            if not rt.repository.connection.execute(
                "SELECT 1 FROM yy_model_calls WHERE root_task_id=?", (job["id"],)
            ).fetchone():
                # Queue waiting does not consume the model's absolute invocation timeout.
                # Once any call is registered, recovery must reuse the exact request.
                prepared = prepared.model_copy(
                    update={
                        "request": prepared.request.model_copy(
                            update={"deadline": rt.clock() + 60000}
                        )
                    }
                )
                with rt.repository.transaction() as conn:
                    if not conn.execute(
                        "SELECT 1 FROM yy_jobs WHERE id=? AND state='claimed' AND fence=? AND lease_owner=? AND lease_until>?",
                        (job["id"], job["fence"], job["lease_owner"], rt.clock()),
                    ).fetchone():
                        raise StoreError("STALE_EXECUTOR")
                    if (
                        conn.execute(
                            "UPDATE yy_maintenance_requests SET prepared_json=? WHERE job_id=? AND status='active'",
                            (prepared.model_dump_json(), job["id"]),
                        ).rowcount
                        != 1
                    ):
                        raise StoreError("STALE_CONTEXT")
            consolidate_result = await rt.consolidation.run_prepared(
                prepared,
                gateway=rt.gateway,
                payloads=rt.payloads,
                emit_proposal_jobs=rt.release_profile is None,
            )
            for lease in leases:
                rt.scheduler.validate(lease)
            rt.scheduler.finish(job)
            await self._post_consolidation_index(
                scope=job["scope"], claim_ids=consolidate_result.get("claim_ids") or ()
            )
        except (sqlite3.Error, asyncio.CancelledError):
            current = rt.repository.connection.execute(
                "SELECT state FROM yy_jobs WHERE id=?", (job["id"],)
            ).fetchone()
            if current and current[0] == "claimed":
                rt.scheduler.defer(job)
            raise
        except Exception as error:
            current = rt.repository.connection.execute(
                "SELECT state FROM yy_jobs WHERE id=?", (job["id"],)
            ).fetchone()
            if current and current[0] == "claimed":
                rt.scheduler.end(
                    job,
                    state="failed",
                    reason=error.code
                    if isinstance(error, StoreError)
                    else "EXTRACTION_FAILED",
                )
            if not isinstance(error, StoreError):
                raise StoreError("EXTRACTION_FAILED") from error
            raise
        finally:
            rt.maintaining.discard(asyncio.current_task())
            for lease in reversed(leases):
                rt.scheduler.release(lease)
        return True

    def _maybe_schedule_rolling_summary(self, scope: str, packet) -> None:
        rt = self.runtime
        try:
            if (
                rt.release_profile is None
                or rt.release_profile.version != "mvp0-plugin-qq-v1"
                or not rt.release_profile.memory_enabled
                or not rt.release_profile.rolling_summary_enabled
            ):
                return
            if rt.rolling_summary.should_schedule(
                scope,
                trigger_messages=rt.release_profile.rolling_summary_trigger_messages,
                keep_recent=rt.release_profile.rolling_summary_keep_recent,
                trimmed_history_blocks=int(
                    packet.token_breakdown.get("trimmed_history_blocks", 0)
                ),
            ):
                rt.schedule_rolling_summary(scope)
        except Exception:
            # Never fail or roll back an already-finished directed/proactive turn.
            pass

    def schedule_rolling_summary(self, scope: str) -> str | None:
        """Schedule one background rolling summary compaction job for scope if idle."""
        rt = self.runtime
        rt.require_ready()
        if not self._ensure_db_healthy():
            return None
        if (
            rt.release_profile is None
            or rt.release_profile.version != "mvp0-plugin-qq-v1"
            or not rt.release_profile.memory_enabled
            or not rt.release_profile.rolling_summary_enabled
            or not rt.release_profile.allows_scope(scope)
        ):
            return None
        if rt.repository.connection.execute(
            "SELECT 1 FROM yy_jobs WHERE kind='rolling_summary' AND scope=? AND state IN ('pending','claimed')",
            (scope,),
        ).fetchone():
            return None
        identity = str(uuid4())
        prepared = rt.rolling_summary.prepare(
            scope,
            command_id="rolling-summary:" + identity,
            root_task=identity,
            provider_id=rt.provider_id,
            model=rt.model,
            deadline=rt.clock() + 60000,
            keep_recent=rt.release_profile.rolling_summary_keep_recent,
            ttl_ms=rt.release_profile.rolling_summary_ttl_hours * 3600 * 1000,
            parameters=ModelParameters(thinking="disabled")
            if getattr(rt.gateway.adapter, "disable_maintenance_thinking", False)
            else None,
            input_cap=None if rt.token_limits_disabled else 4000,
            output_cap=None
            if rt.token_limits_disabled
            else 4096
            if getattr(rt.gateway.adapter, "disable_maintenance_thinking", False)
            else 700,
        )
        if prepared is None:
            return None
        key = (
            f"rolling_summary:{scope}:{prepared.expected_revision}:{prepared.watermark_seq}"
        )
        now = rt.clock()
        try:
            with rt.repository.transaction() as conn:
                if conn.execute(
                    "SELECT 1 FROM yy_jobs WHERE dedup_key=? OR (kind='rolling_summary' AND scope=? AND state IN ('pending','claimed'))",
                    (key, scope),
                ).fetchone():
                    return None
                conn.execute(
                    "INSERT INTO yy_jobs(id,revision,created_at,updated_at,kind,scope,dedup_key,payload_ref,priority,state,due_at,expires_at) "
                    "VALUES(?,1,?,?,'rolling_summary',?,?,?,60,'pending',?,NULL)",
                    (identity, now, now, scope, key, prepared.model_dump_json(), now),
                )
        except sqlite3.IntegrityError:
            return None
        rt.wakeup.set()
        return identity

    async def run_rolling_summary_next(self) -> bool:
        """Claim and execute one background rolling summary job without blocking direct chats."""
        rt = self.runtime
        rt.require_ready()
        if not self._ensure_db_healthy():
            return False
        if (
            rt.release_profile is None
            or rt.release_profile.version != "mvp0-plugin-qq-v1"
            or not rt.release_profile.memory_enabled
            or not rt.release_profile.rolling_summary_enabled
        ):
            return False
        job = rt.scheduler.claim(
            rt.owner + ":rolling-summary:" + str(uuid4()),
            ttl_ms=60000,
            kinds=("rolling_summary",),
        )
        if job is None:
            return False
        leases = []
        try:
            try:
                for resource in (
                    "memory:rolling_summary:" + job["scope"],
                    "model:shared",
                ):
                    leases.append(
                        rt.scheduler.acquire(
                            resource, job["id"], ttl_ms=60000, priority=60
                        )
                    )
            except StoreError as error:
                if error.code != "RESOURCE_BUSY":
                    raise
                rt.scheduler.defer(job)
                return True
            prepared = rt._PreparedRollingSummary.model_validate_json(
                job["payload_ref"]
            )
            if prepared.scope != job["scope"] or prepared.request.root_task != job["id"]:
                raise StoreError("SCOPE_DENIED")
            day = (
                datetime.fromtimestamp(rt.clock() / 1000, rt.gateway.timezone)
                .date()
                .isoformat()
            )
            budget_cap = (
                None
                if rt.token_limits_disabled
                else (rt.maintenance_limit or rt.daily_limit)
            )
            rt.gateway.configure_bucket(
                period=day,
                category="total",
                limit=None if rt.token_limits_disabled else rt.daily_limit,
            )
            rt.gateway.configure_bucket(
                period=day, category="purpose:consolidate", limit=budget_cap
            )
            rt.gateway.configure_bucket(
                period=job["id"], category="task", limit=budget_cap
            )
            for lease in leases:
                rt.scheduler.validate(lease)
            if not rt.repository.connection.execute(
                "SELECT 1 FROM yy_model_calls WHERE root_task_id=?", (job["id"],)
            ).fetchone():
                prepared = prepared.model_copy(
                    update={
                        "request": prepared.request.model_copy(
                            update={"deadline": rt.clock() + 60000}
                        )
                    }
                )
            result = await rt.gateway.invoke(prepared.request)
            if result.tool_calls:
                raise StoreError("INVALID_MODEL_OUTPUT")
            rt.require_ready()
            for lease in leases:
                rt.scheduler.validate(lease)
            rt.rolling_summary.commit(prepared, result.content)
            self._maybe_collect_expression_candidates(scope=job["scope"])
            rt.scheduler.finish(job)
            return True
        except asyncio.CancelledError:
            rt.scheduler.end(job, state="cancelled", reason="CANCELLED")
            raise
        except Exception as error:
            code = error.code if isinstance(error, StoreError) else "MODEL_FAILED"
            rt.rolling_summary.record_failure(
                job["scope"], error_code=code, command_id=job["id"]
            )
            rt.scheduler.end(job, state="failed", reason=code)
            return True
        finally:
            for lease in reversed(leases):
                rt.scheduler.release(lease)

    async def _post_consolidation_index(self, *, scope: str, claim_ids) -> None:
        """Best-effort post-commit vector indexing and person-weight refresh."""
        rt = self.runtime
        self._maybe_collect_expression_candidates(scope=scope)
        if not claim_ids:
            return
        conn = rt.repository.connection
        try:
            ph = ",".join("?" for _ in claim_ids)
            rows = conn.execute(
                f"SELECT * FROM yy_claims WHERE id IN ({ph}) AND scope=? AND status IN ('active','disputed')",
                (*claim_ids, scope),
            ).fetchall()
            if not rows:
                return
            if (
                rt.release_profile is not None
                and rt.release_profile.version == "mvp0-plugin-qq-v1"
                and rt.release_profile.memory_enabled
                and rt.release_profile.memory_vector_enabled
            ):
                from .memory.index import MemoryIndex

                idx = MemoryIndex(rt.repository, rt.clock)
                texts = []
                targets = []
                for row in rows:
                    spans = [
                        r[0]
                        for r in conn.execute(
                            "SELECT span FROM yy_claim_spans WHERE claim_id=? LIMIT 2",
                            (row["id"],),
                        ).fetchall()
                    ]
                    texts.append(idx.claim_text_for_embedding(row, spans))
                    targets.append(row)
                embedded = await rt._embed_texts(texts)
                if embedded is not None:
                    model_ver, vectors = embedded
                    for row, vec in zip(targets, vectors):
                        prev = conn.execute(
                            "SELECT revision FROM yy_embeddings WHERE claim_id=? AND model_version=?",
                            (row["id"], model_ver),
                        ).fetchone()
                        idx.put_vector(
                            command_id=f"vec:{row['id']}:{row['revision']}:{model_ver}",
                            expected_revision=prev["revision"] if prev else 0,
                            scope=scope,
                            claim_id=row["id"],
                            claim_revision=row["revision"],
                            model_version=model_ver,
                            vector=tuple(float(v) for v in vec),
                        )
            from .memory.person_weight import compute_person_weight

            subjects = sorted({row["subject_id"] for row in rows if row["subject_id"]})
            with rt.repository.transaction() as tconn:
                for subj in subjects:
                    compute_person_weight(
                        tconn,
                        scope=scope,
                        subject_id=subj,
                        now_ms=rt.clock(),
                        persist=True,
                    )
        except Exception as err:
            try:
                with rt.repository.transaction() as aconn:
                    aconn.execute(
                        "INSERT INTO yy_audit VALUES(?,?,?,?,?,?,?,?,?,?)",
                        (
                            str(uuid4()),
                            f"vec-degrade:{scope}:{rt.clock()}",
                            "embedding",
                            scope,
                            None,
                            "degraded",
                            "EMBEDDING_DEGRADED",
                            "maintenance",
                            rt.clock(),
                            str(err)[:120],
                        ),
                    )
            except Exception:
                pass

    def _maybe_collect_expression_candidates(self, *, scope: str) -> None:
        """Best-effort harvesting of pending group-expression candidates during maintenance."""
        rt = self.runtime
        try:
            if (
                rt.release_profile is None
                or rt.release_profile.version != "mvp0-plugin-qq-v1"
                or not rt.release_profile.group_expression_enabled
                or not rt.release_profile.group_expression_auto_candidates_enabled
                or ScopeKey.parse(scope).conversation_type != "group"
            ):
                return
            from .group_expression import extract_group_expression_candidates

            conn = rt.repository.connection
            rows = conn.execute(
                "SELECT id, payload_ref, occurred_at FROM yy_evidence "
                "WHERE scope=? AND kind='message' AND status='active' "
                "AND ingest_seq>COALESCE((SELECT cutoff_seq FROM yy_memory_reset WHERE id=1),0) "
                "ORDER BY ingest_seq DESC LIMIT 24",
                (scope,),
            ).fetchall()
            if not rows:
                return
            messages = [
                {
                    "evidence_id": row["id"],
                    "text": rt.payloads.read(row["payload_ref"], scope=scope),
                    "occurred_at": row["occurred_at"],
                }
                for row in reversed(rows)
            ]
            candidates = extract_group_expression_candidates(messages)
            if candidates:
                rt.group_expressions.record_candidates(scope, candidates)
        except Exception:
            pass
