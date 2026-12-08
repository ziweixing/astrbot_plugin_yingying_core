"""Verify atomic task intent; no executor or real account is installed."""

import asyncio
import sqlite3
from uuid import uuid4

import pytest
from astrbot_plugin_yingying_core.contracts import EvidenceRef
from astrbot_plugin_yingying_core.mind import DesireProposal, MindSignal
from astrbot_plugin_yingying_core.policy import AccountBinding, ActionBudget, Capability
from astrbot_plugin_yingying_core.store import StoreError
from astrbot_plugin_yingying_core.tasks import TaskSpec
from test_model_invocation import invocation as invocation
from test_policy import Arguments, Result, Target
from test_runtime_integration import ACTOR, SCOPE
from test_runtime_integration import configured as configured


async def prepared(configured):
    """Create a real ready desire and a narrowly granted offline read capability.

    Args:
        configured: Offline runtime fixture.

    Returns:
        Runtime, constrained task specification and pinned original evidence.
    """
    runtime = configured.create()
    await runtime.start(deletion_manifest=(), legacy_writers_stopped=True)
    event = await runtime.accept(
        scope=SCOPE,
        actor=ACTOR,
        external_id="source",
        text="有空看字幕",
        directed=False,
    )
    await runtime.run_next()
    ref = EvidenceRef(id=event["evidence_id"], revision=1)
    desire = runtime.mind.propose(
        MindSignal(
            command_id="desire",
            scope=SCOPE,
            evidence_refs=(ref,),
            proposals=(DesireProposal(topic_key="video", text="想看字幕"),),
        )
    )[0]
    ready = runtime.mind.transition(
        command_id="ready",
        scope=SCOPE,
        desire_id=desire["id"],
        expected_revision=1,
        state="ready",
    )
    policy = runtime.policy
    policy.handler_enabled = lambda *args: True
    policy.account_binding = lambda ref: AccountBinding(
        "account", "yingying", "fixture", "actual-id", 1
    )
    policy.register_capability(
        Capability(
            "fixture.read.v1",
            1,
            "fixture-plugin",
            "read",
            "read",
            ("fixture",),
            ("read",),
            Target,
            Arguments,
            Result,
            "none",
            20000,
        )
    )
    budget = ActionBudget(max_tokens=1000, max_tool_steps=1, max_wall_ms=20000)
    target = {"site": "fixture", "resource_id": "target"}
    grant = policy.issue_grant(
        command_id="grant",
        principal="yingying",
        capability_id="fixture.read.v1",
        account_ref="account",
        targets=[target],
        actions=["read"],
        budget=budget,
    )
    spec = TaskSpec(
        task_id=str(uuid4()),
        origin="desire",
        origin_id=desire["id"],
        origin_revision=ready["revision"],
        scope=SCOPE,
        goal="阅读字幕",
        capability_id="fixture.read.v1",
        account_ref="account",
        target=target,
        arguments={"text": "subtitle"},
        allowed_actions=("read",),
        action="read",
        grant_id=grant["id"],
        grant_version=1,
        budget=budget,
        deadline_at=runtime.clock() + 10000,
        stop_conditions=("login_required", "rate_limited", "target_mismatch"),
    )
    return runtime, spec, ref


def test_task_origin_and_dispatch_are_one_transaction_and_duplicate_safe(configured):
    async def run():
        runtime, spec, _ = await prepared(configured)
        db = runtime.repository.connection
        db.execute(
            "CREATE TEMP TRIGGER reject_dispatch BEFORE INSERT ON main.yy_outbox WHEN NEW.kind='task_dispatch' BEGIN SELECT RAISE(ABORT,'fixture task rollback'); END"
        )
        with pytest.raises(sqlite3.IntegrityError):
            runtime.tasks.create(command_id="create", spec=spec)
        assert db.execute("SELECT count(*) FROM yy_tasks").fetchone()[0] == 0
        assert (
            db.execute("SELECT state,active_task_id FROM yy_desires").fetchone()[0]
            == "ready"
        )
        db.execute("DROP TRIGGER reject_dispatch")
        task = runtime.tasks.create(command_id="create", spec=spec)
        assert task["state"] == "ready"
        duplicate = runtime.tasks.create(command_id="duplicate", spec=spec)
        assert duplicate["duplicate"] and duplicate["id"] == task["id"]
        assert (
            db.execute(
                "SELECT count(*) FROM yy_outbox WHERE kind='task_dispatch'"
            ).fetchone()[0]
            == 1
        )
        assert (
            db.execute("SELECT state,active_task_id FROM yy_desires").fetchone()[
                "active_task_id"
            ]
            == task["id"]
        )
        with pytest.raises(StoreError, match="REVISION_CONFLICT|ORIGIN_NOT_READY"):
            runtime.tasks.create(
                command_id="competing",
                spec=spec.model_copy(update={"task_id": str(uuid4())}),
            )
        assert await runtime.send_next() is None
        assert not configured.platform.sent and not configured.provider.requests
        await runtime.close()

    asyncio.run(run())


def test_blocked_policy_has_no_dispatch_or_active_origin(configured):
    async def run():
        runtime, spec, _ = await prepared(configured)
        runtime.policy.revoke(
            command_id="revoke", grant_id=spec.grant_id, expected_revision=1
        )
        task = runtime.tasks.create(command_id="blocked", spec=spec)
        assert task["state"] == "blocked_policy"
        db = runtime.repository.connection
        assert not db.execute(
            "SELECT 1 FROM yy_outbox WHERE kind='task_dispatch'"
        ).fetchone()
        assert db.execute("SELECT state FROM yy_desires").fetchone()[0] == "ready"
        await runtime.close()

    asyncio.run(run())


def test_revocation_between_pure_authorize_and_commit_blocks_dispatch(configured):
    async def run():
        runtime, spec, _ = await prepared(configured)
        original = runtime.policy.authorize

        def revoked_after_check(request):
            decision = original(request)
            runtime.policy.revoke(
                command_id="raced-revoke", grant_id=spec.grant_id, expected_revision=1
            )
            return decision

        runtime.policy.authorize = revoked_after_check
        result = runtime.tasks.create(command_id="raced-create", spec=spec)
        assert result["state"] == "blocked_policy"
        db = runtime.repository.connection
        assert not db.execute(
            "SELECT 1 FROM yy_outbox WHERE kind='task_dispatch'"
        ).fetchone()
        assert (
            db.execute(
                "SELECT reason_code FROM yy_audit WHERE entity_kind='task'"
            ).fetchone()[0]
            == "GRANT_REVOKED_OR_EXPIRED"
        )
        await runtime.close()

    asyncio.run(run())


@pytest.mark.parametrize("claimed", [False, True])
def test_source_deletion_redacts_task_and_cancels_prepared_dispatch(
    configured, claimed
):
    async def run():
        runtime, spec, ref = await prepared(configured)
        runtime.tasks.create(command_id="create", spec=spec)
        if claimed:
            runtime.repository.connection.execute(
                "UPDATE yy_outbox SET state='claimed' WHERE kind='task_dispatch'"
            )
        await runtime.evidence.tombstone(
            command_id="delete", evidence_id=ref.id, expected_revision=1, scope=SCOPE
        )
        db = runtime.repository.connection
        row = db.execute("SELECT * FROM yy_tasks").fetchone()
        assert (
            row["state"] == ("uncertain" if claimed else "cancelled")
            and row["source_invalidated"]
        )
        assert row["goal"] == row["spec_json"] == ""
        assert db.execute(
            "SELECT state FROM yy_outbox WHERE kind='task_dispatch'"
        ).fetchone()[0] == ("uncertain" if claimed else "dead")
        assert not configured.platform.sent and not configured.provider.requests
        await runtime.close()

    asyncio.run(run())


@pytest.mark.parametrize("claimed", [False, True])
def test_restart_expiry_or_claim_uncertainty_never_resubmits(configured, claimed):
    async def run():
        runtime, spec, _ = await prepared(configured)
        runtime.tasks.create(command_id="create", spec=spec)
        if claimed:
            # Simulate a durable dispatch marker left by a crashed executor.
            runtime.repository.connection.execute(
                "UPDATE yy_outbox SET state='claimed',lease_owner='old',lease_until=? WHERE kind='task_dispatch'",
                (runtime.clock() + 100000,),
            )
        await runtime.close()
        configured.provider.clock[0] += 10001
        restored = configured.create()
        await restored.start(deletion_manifest=(), legacy_writers_stopped=True)
        db = restored.repository.connection
        assert db.execute("SELECT state FROM yy_tasks").fetchone()[0] == (
            "uncertain" if claimed else "expired"
        )
        assert db.execute(
            "SELECT state FROM yy_outbox WHERE kind='task_dispatch'"
        ).fetchone()[0] == ("uncertain" if claimed else "dead")
        assert await restored.send_next() is None
        assert not configured.platform.sent and not configured.provider.requests
        await restored.close()

    asyncio.run(run())
