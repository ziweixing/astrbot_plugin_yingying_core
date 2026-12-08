"""Compose policy, tasks, dispatch, executor events and evidence offline."""

import asyncio
import sqlite3
from dataclasses import replace
from uuid import uuid4

import pytest
from astrbot_plugin_yingying_core.execution import CancelAck, ExecutorEvent, Submission
from astrbot_plugin_yingying_core.mind import DesireProposal, MindSignal
from astrbot_plugin_yingying_core.store import StoreError
from test_model_invocation import invocation as invocation
from test_runtime_integration import SCOPE
from test_runtime_integration import configured as configured
from test_tasks import prepared


class Executor:
    protocol_version = 1
    uses_model = False

    def __init__(self):
        self.submissions = []
        self.events = []
        self.hold = None
        self.started = asyncio.Event()

    async def submit(self, spec, dispatch_id):
        self.submissions.append((spec, dispatch_id))
        self.started.set()
        if self.hold:
            await self.hold.wait()
        return Submission(
            task_id=spec.task_id,
            dispatch_id=dispatch_id,
            remote_run_id="run:" + spec.task_id,
            accepted=True,
        )

    async def poll(self, run_id, cursor):
        return self.events

    def event(self, spec, seq, status="progress", **updates):
        data = {
            "task_id": spec.task_id,
            "remote_run_id": "run:" + spec.task_id,
            "event_id": "event:" + str(seq),
            "seq": seq,
            "status": status,
            "account_ref": spec.account_ref,
            "account_identity": "actual-id",
            "target": spec.target,
            "result": {"external_id": "read-object"} if status == "succeeded" else None,
        }
        data.update(updates)
        return ExecutorEvent(**data)

    async def cancel(self, run_id, cancel_id):
        return CancelAck(
            remote_run_id=run_id, cancel_id=cancel_id, status=self.cancel_status
        )


def test_real_read_task_loop_duplicate_completion_and_restart(configured):
    async def run():
        runtime, spec, _ = await prepared(configured)
        executor = Executor()
        runtime.execution.bind(
            capability_id=spec.capability_id, executor_id="fixture", executor=executor
        )
        runtime.tasks.create(command_id="task", spec=spec)
        submitted = await runtime.submit_task(spec.task_id)
        assert submitted["state"] == "running"
        executor.events = [
            executor.event(spec, 1),
            executor.event(spec, 2, "succeeded"),
        ]
        result = await runtime.poll_task(spec.task_id)
        assert result == {"id": spec.task_id, "state": "succeeded", "cursor": 2}
        executor.events = [
            event.model_copy(
                update={"target": dict(reversed(list(event.target.items())))}
            )
            for event in executor.events
        ]
        await runtime.poll_task(spec.task_id)
        db = runtime.repository.connection
        assert db.execute("SELECT count(*) FROM yy_task_events").fetchone()[0] == 2
        assert db.execute("SELECT count(*) FROM yy_task_candidates").fetchone()[0] == 1
        evidence = db.execute(
            "SELECT e.* FROM yy_task_candidates c JOIN yy_evidence e ON e.id=c.evidence_id"
        ).fetchone()
        assert evidence["source_type"] == "executor" and evidence["scope"] == SCOPE
        assert (
            runtime.evidence.get(evidence["id"], scope="fixture/bot/group/other")
            is None
        )
        while await runtime.run_next():
            pass
        assert await runtime.send_next() is None
        assert not configured.provider.requests and not configured.platform.sent
        assert len(executor.submissions) == 1
        await runtime.close()
        restored = configured.create()
        await restored.start(deletion_manifest=(), legacy_writers_stopped=True)
        assert (
            restored.repository.connection.execute(
                "SELECT state,remote_cursor FROM yy_tasks"
            ).fetchone()[0]
            == "succeeded"
        )
        with pytest.raises(StoreError, match="TASK_NOT_DISPATCHABLE"):
            await restored.submit_task(spec.task_id)
        await restored.close()

    asyncio.run(run())


def test_event_gap_and_transaction_failure_roll_back_evidence_and_cursor(configured):
    async def run():
        runtime, spec, _ = await prepared(configured)
        executor = Executor()
        runtime.execution.bind(
            capability_id=spec.capability_id, executor_id="fixture", executor=executor
        )
        runtime.tasks.create(command_id="task", spec=spec)
        await runtime.submit_task(spec.task_id)
        executor.events = [
            executor.event(spec, 1),
            executor.event(spec, 3, "succeeded"),
        ]
        with pytest.raises(StoreError, match="EXECUTOR_EVENT_GAP"):
            await runtime.poll_task(spec.task_id)
        db = runtime.repository.connection
        assert db.execute("SELECT remote_cursor FROM yy_tasks").fetchone()[0] == 0
        assert (
            db.execute(
                "SELECT count(*) FROM yy_evidence WHERE source_type='executor'"
            ).fetchone()[0]
            == 0
        )
        executor.events = [executor.event(spec, 1, "succeeded")]
        db.execute(
            "CREATE TEMP TRIGGER reject_cursor BEFORE UPDATE ON main.yy_tasks WHEN NEW.remote_cursor>0 BEGIN SELECT RAISE(ABORT,'fixture cursor rollback'); END"
        )
        with pytest.raises(sqlite3.IntegrityError):
            await runtime.poll_task(spec.task_id)
        assert db.execute("SELECT count(*) FROM yy_task_candidates").fetchone()[0] == 0
        assert (
            db.execute(
                "SELECT count(*) FROM yy_evidence WHERE source_type='executor'"
            ).fetchone()[0]
            == 0
        )
        db.execute("DROP TRIGGER reject_cursor")
        assert (await runtime.poll_task(spec.task_id))["state"] == "succeeded"
        assert len(executor.submissions) == 1
        await runtime.close()

    asyncio.run(run())


@pytest.mark.parametrize(
    "change",
    [
        {"account_identity": "wrong"},
        {"target": {"site": "fixture", "resource_id": "other"}},
        {"task_id": "other-task"},
        {"result": {"external_id": 123}},
    ],
)
def test_wrong_account_target_task_or_result_cannot_complete(configured, change):
    async def run():
        runtime, spec, _ = await prepared(configured)
        executor = Executor()
        runtime.execution.bind(
            capability_id=spec.capability_id, executor_id="fixture", executor=executor
        )
        runtime.tasks.create(command_id="task", spec=spec)
        await runtime.submit_task(spec.task_id)
        executor.events = [executor.event(spec, 1, "succeeded", **change)]
        with pytest.raises((StoreError, ValueError)):
            await runtime.poll_task(spec.task_id)
        assert (
            runtime.repository.connection.execute(
                "SELECT remote_cursor FROM yy_tasks"
            ).fetchone()[0]
            == 0
        )
        await runtime.close()

    asyncio.run(run())


def test_shutdown_cancels_submit_and_restart_keeps_uncertain(configured):
    async def run():
        runtime, spec, _ = await prepared(configured)
        executor = Executor()
        executor.hold = asyncio.Event()
        runtime.execution.bind(
            capability_id=spec.capability_id, executor_id="fixture", executor=executor
        )
        runtime.tasks.create(command_id="task", spec=spec)
        task = asyncio.create_task(runtime.submit_task(spec.task_id))
        await executor.started.wait()
        await runtime.close()
        assert task.cancelled()
        restored = configured.create()
        await restored.start(deletion_manifest=(), legacy_writers_stopped=True)
        assert (
            restored.repository.connection.execute(
                "SELECT state FROM yy_tasks"
            ).fetchone()[0]
            == "uncertain"
        )
        assert (
            restored.repository.connection.execute(
                "SELECT state FROM yy_outbox WHERE kind='task_dispatch'"
            ).fetchone()[0]
            == "uncertain"
        )
        with pytest.raises(StoreError, match="TASK_NOT_DISPATCHABLE"):
            await restored.submit_task(spec.task_id)
        assert len(executor.submissions) == 1
        await restored.close()

    asyncio.run(run())


def test_revocation_during_submission_preserves_known_run_for_read_only_poll(
    configured,
):
    async def run():
        runtime, spec, _ = await prepared(configured)
        executor = Executor()
        executor.hold = asyncio.Event()
        runtime.execution.bind(
            capability_id=spec.capability_id, executor_id="fixture", executor=executor
        )
        runtime.tasks.create(command_id="task", spec=spec)
        submit = asyncio.create_task(runtime.submit_task(spec.task_id))
        await executor.started.wait()
        runtime.policy.revoke(
            command_id="revoke", grant_id=spec.grant_id, expected_revision=1
        )
        executor.hold.set()
        with pytest.raises(StoreError, match="GRANT_REVOKED_OR_EXPIRED"):
            await submit
        row = runtime.repository.connection.execute("SELECT * FROM yy_tasks").fetchone()
        assert row["state"] == "uncertain" and row["remote_run_id"]
        executor.events = [executor.event(spec, 1, "succeeded")]
        assert (await runtime.poll_task(spec.task_id))["state"] == "succeeded"
        assert len(executor.submissions) == 1
        await runtime.close()

    asyncio.run(run())


def test_internal_result_keeps_reserved_scope_and_never_becomes_group_input(configured):
    async def run():
        runtime, spec, _ = await prepared(configured)
        from astrbot_plugin_yingying_core.contracts import ScopeKey

        with pytest.raises(ValueError):
            ScopeKey.parse("internal/yingying")
        desire = runtime.mind.propose(
            MindSignal(
                command_id="internal",
                scope="internal/yingying",
                origin="exploratory",
                proposals=(DesireProposal(topic_key="read", text="想阅读"),),
            )
        )[0]
        ready = runtime.mind.transition(
            command_id="internal-ready",
            scope="internal/yingying",
            desire_id=desire["id"],
            expected_revision=1,
            state="ready",
        )
        spec = spec.model_copy(
            update={
                "task_id": str(uuid4()),
                "scope": "internal/yingying",
                "origin_id": desire["id"],
                "origin_revision": ready["revision"],
            }
        )
        executor = Executor()
        runtime.execution.bind(
            capability_id=spec.capability_id, executor_id="fixture", executor=executor
        )
        runtime.tasks.create(command_id="task", spec=spec)
        await runtime.submit_task(spec.task_id)
        executor.events = [executor.event(spec, 1, "succeeded")]
        await runtime.poll_task(spec.task_id)
        row = runtime.repository.connection.execute(
            "SELECT * FROM yy_evidence WHERE source_type='executor'"
        ).fetchone()
        assert row["scope"] == "internal/yingying" and row["visibility"] == "internal"
        assert runtime.evidence.get(row["id"], scope=SCOPE) is None
        while await runtime.run_next():
            pass
        assert not configured.provider.requests and not configured.platform.sent
        await runtime.close()

    asyncio.run(run())


def test_delete_source_atomically_redacts_result_descendants(configured):
    async def run():
        runtime, spec, source = await prepared(configured)
        executor = Executor()
        runtime.execution.bind(
            capability_id=spec.capability_id, executor_id="fixture", executor=executor
        )
        runtime.tasks.create(command_id="task", spec=spec)
        await runtime.submit_task(spec.task_id)
        executor.events = [executor.event(spec, 1, "succeeded")]
        await runtime.poll_task(spec.task_id)
        db = runtime.repository.connection
        result = db.execute("SELECT evidence_id FROM yy_task_candidates").fetchone()[0]
        db.execute(
            "CREATE TEMP TRIGGER fail_derived_delete BEFORE UPDATE ON main.yy_evidence WHEN OLD.source_type='executor' AND NEW.status='deleted' BEGIN SELECT RAISE(ABORT,'fixture derived rollback'); END"
        )
        with pytest.raises(sqlite3.IntegrityError):
            await runtime.evidence.tombstone(
                command_id="delete",
                scope=SCOPE,
                evidence_id=source.id,
                expected_revision=1,
            )
        assert runtime.evidence.get(source.id, scope=SCOPE) is not None
        assert runtime.evidence.get(result, scope=SCOPE) is not None
        db.execute("DROP TRIGGER fail_derived_delete")
        await runtime.evidence.tombstone(
            command_id="delete", scope=SCOPE, evidence_id=source.id, expected_revision=1
        )
        assert runtime.evidence.get(result, scope=SCOPE) is None
        assert (
            db.execute("SELECT state FROM yy_task_candidates").fetchone()[0]
            == "redacted"
        )
        assert (
            db.execute(
                "SELECT text FROM yy_payloads WHERE owner_evidence_id=?", (result,)
            ).fetchone()[0]
            == ""
        )
        await runtime.close()

    asyncio.run(run())


def test_source_deleted_task_still_reconciles_status_without_reintroducing_result(
    configured,
):
    async def run():
        runtime, spec, source = await prepared(configured)
        executor = Executor()
        runtime.execution.bind(
            capability_id=spec.capability_id, executor_id="fixture", executor=executor
        )
        runtime.tasks.create(command_id="task", spec=spec)
        await runtime.submit_task(spec.task_id)
        await runtime.evidence.tombstone(
            command_id="delete", scope=SCOPE, evidence_id=source.id, expected_revision=1
        )
        executor.events = [
            executor.event(
                spec, 1, "succeeded", result={"external_id": "DELETED_PRIVATE_CANARY"}
            )
        ]
        assert (await runtime.poll_task(spec.task_id))["state"] == "failed"
        db = runtime.repository.connection
        assert not db.execute(
            "SELECT 1 FROM yy_payloads WHERE text LIKE '%DELETED_PRIVATE_CANARY%'"
        ).fetchone()
        assert db.execute("SELECT count(*) FROM yy_task_candidates").fetchone()[0] == 0
        assert db.execute("SELECT remote_cursor FROM yy_tasks").fetchone()[0] == 1
        await runtime.close()

    asyncio.run(run())


@pytest.mark.parametrize(
    "status,expected",
    [
        ("requested", "cancelling"),
        ("acknowledged", "cancelled"),
        ("unsupported", "uncertain"),
    ],
)
def test_cancel_request_is_not_cancellation_ack(configured, status, expected):
    async def run():
        runtime, spec, _ = await prepared(configured)
        # Install the explicit offline capability assurance before binding/submission.
        runtime.policy.capabilities[spec.capability_id] = replace(
            runtime.policy.capabilities[spec.capability_id], supports_cancel=True
        )
        executor = Executor()
        executor.cancel_status = status
        runtime.execution.bind(
            capability_id=spec.capability_id, executor_id="fixture", executor=executor
        )
        runtime.tasks.create(command_id="task", spec=spec)
        await runtime.submit_task(spec.task_id)
        assert (await runtime.cancel_task(spec.task_id))["state"] == expected
        db = runtime.repository.connection
        cancel_id = db.execute("SELECT cancel_id FROM yy_task_controls").fetchone()[0]
        assert (
            db.execute("SELECT cancel_status FROM yy_task_controls").fetchone()[0]
            == status
        )
        if status == "requested":
            await runtime.cancel_task(spec.task_id)
            assert (
                db.execute("SELECT cancel_id FROM yy_task_controls").fetchone()[0]
                == cancel_id
            )
        if status == "acknowledged":
            assert (
                db.execute("SELECT state FROM yy_task_steps").fetchone()[0]
                == "cancelled"
            )
        await runtime.close()

    asyncio.run(run())


def test_zero_model_pump_bound_executor_and_absolute_deadline(configured):
    async def run():
        runtime, spec, _ = await prepared(configured)
        runtime.policy.capabilities[spec.capability_id] = replace(
            runtime.policy.capabilities[spec.capability_id], supports_cancel=True
        )
        executor = Executor()
        executor.cancel_status = "requested"
        runtime.execution.bind(
            capability_id=spec.capability_id, executor_id="fixture", executor=executor
        )
        runtime.tasks.create(command_id="task", spec=spec)
        assert await runtime.run_execution_next()
        # Heartbeat/progress activity cannot extend the stored absolute deadline.
        configured.provider.clock[0] += 10001
        assert await runtime.run_execution_next()
        assert (
            runtime.repository.connection.execute(
                "SELECT state FROM yy_tasks"
            ).fetchone()[0]
            == "cancelling"
        )
        assert (
            runtime.repository.connection.execute(
                "SELECT deadline_at FROM yy_tasks"
            ).fetchone()[0]
            == spec.deadline_at
        )
        assert not configured.provider.requests and len(executor.submissions) == 1
        await runtime.close()

    asyncio.run(run())


def test_unmetered_remote_model_executor_is_not_bindable(configured):
    async def run():
        runtime, spec, _ = await prepared(configured)
        executor = Executor()
        executor.uses_model = True
        with pytest.raises(
            StoreError, match="EXECUTOR_PROTOCOL_OR_METERING_UNVERIFIED"
        ):
            runtime.execution.bind(
                capability_id=spec.capability_id,
                executor_id="fixture",
                executor=executor,
            )
        assert not await runtime.run_execution_next()
        await runtime.close()

    asyncio.run(run())


def test_restore_applies_source_and_result_deletions_before_opening_read_gate(
    configured, tmp_path
):
    async def run():
        from astrbot_plugin_yingying_core.runtime import Runtime

        runtime, spec, source = await prepared(configured)
        executor = Executor()
        runtime.execution.bind(
            capability_id=spec.capability_id, executor_id="fixture", executor=executor
        )
        runtime.tasks.create(command_id="task", spec=spec)
        await runtime.submit_task(spec.task_id)
        executor.events = [
            executor.event(
                spec,
                1,
                "succeeded",
                result={"external_id": "PRIVATE_RESTORED_TASK_CANARY"},
            )
        ]
        await runtime.poll_task(spec.task_id)
        db = runtime.repository.connection
        evidence = db.execute("SELECT evidence_id FROM yy_task_candidates").fetchone()[
            0
        ]
        backup = tmp_path / "restored-task.db"
        runtime.repository.backup(backup)
        await runtime.evidence.tombstone(
            command_id="delete", scope=SCOPE, evidence_id=source.id, expected_revision=1
        )
        manifest = tuple(dict(row) for row in db.execute("SELECT * FROM yy_deletions"))
        runner = runtime.runner
        await runtime.close()
        configured.provider.clock[0] += 30001
        restored = Runtime(
            backup,
            lambda: configured.provider.clock[0],
            model_adapter=configured.provider.adapter,
            conversation_runner=runner,
            transport=configured.platform,
            persona_text="trusted fixture",
            provider_id="provider",
            model="deepseek-flash",
            daily_limit=20000,
        )
        try:
            await restored.start(
                deletion_manifest=manifest, legacy_writers_stopped=True
            )
            assert restored.evidence.get(evidence, scope=SCOPE) is None
            assert (
                restored.repository.connection.execute(
                    "SELECT state FROM yy_task_candidates"
                ).fetchone()[0]
                == "redacted"
            )
            assert not restored.repository.connection.execute(
                "SELECT 1 FROM yy_payloads WHERE text LIKE '%PRIVATE_RESTORED_TASK_CANARY%'"
            ).fetchone()
            assert not configured.provider.requests
        finally:
            await restored.close()

    asyncio.run(run())
