"""Exercise the release gates using real core services and offline SDK fixtures."""

import asyncio
import hashlib
from unittest.mock import Mock

import pytest
from astrbot_plugin_yingying_core.adapters.event_registry import EventRegistry
from astrbot_plugin_yingying_core.mvp0 import MVP0Profile
from astrbot_plugin_yingying_core.store import StoreError
from test_model_invocation import invocation as invocation
from test_runtime_integration import ACTOR, SCOPE
from test_runtime_integration import configured as configured


def create_mvp(configured, tmp_path, **updates):
    """Construct a release-profile runtime on the fixture database.

    Returns:
        Runtime using only the existing fake SDK and simulated transport.
    """
    profile = MVP0Profile(
        owned_scope=SCOPE,
        database_path=str(tmp_path / "runtime.db"),
        provider_id="provider",
        model="deepseek-flash",
        persona_path=str(tmp_path / "persona.txt"),
        persona_sha256=hashlib.sha256(b"trusted fixture persona").hexdigest(),
        deletion_manifest_path=str(tmp_path / "deletions.json"),
        cutover_manifest_path=str(tmp_path / "cutover.json"),
        framework_manifest_path=str(tmp_path / "framework.json"),
        daily_limit=20000,
        **updates,
    )
    return configured.create(
        release_profile=profile,
        maintenance_limit=0,
        segment_size=4096,
        event_registry=EventRegistry(lambda: configured.provider.clock[0]),
    )


async def accept(runtime, identity, text="question"):
    """Retain a fake native event before admitting a trusted directed input."""
    runtime.event_registry.add(SCOPE, identity, object())
    return await runtime.accept(
        scope=SCOPE, actor=ACTOR, external_id=identity, text=text, directed=True
    )


async def drain(runtime):
    """Drain local ingress and already-recorded receipt jobs without model polling."""
    while await runtime.run_next():
        pass


@pytest.mark.parametrize("outcome", [True, TimeoutError("fixture timeout")])
def test_submitted_unknown_release_slot_without_resending(
    configured, tmp_path, outcome
):
    async def run():
        runtime = create_mvp(configured, tmp_path)
        await runtime.start(deletion_manifest=(), legacy_writers_stopped=True)
        runtime.context.persona.cards = Mock(
            side_effect=AssertionError("Cards must be off")
        )
        configured.platform.outcomes.append(outcome)
        await accept(runtime, "first", "first question")
        await drain(runtime)
        assert not runtime.event_registry.events
        await runtime.send_next()
        assert len(configured.platform.sent) == 1
        assert await runtime.send_next() is None
        state = runtime.repository.connection.execute(
            "SELECT state FROM yy_speeches"
        ).fetchone()[0]
        assert state == ("submitted" if outcome is True else "uncertain")
        await accept(runtime, "second", "second question")
        await drain(runtime)
        request = configured.provider.requests[-1]
        messages = request["messages"]
        if outcome is True:
            assert any("未确认送达" in m.get("content", "") for m in messages)
        else:
            assert not any("first question" == m.get("content") for m in messages)
        await runtime.send_next()
        assert len(configured.platform.sent) == 2
        assert not runtime.active
        assert not runtime.event_registry.events

    asyncio.run(run())


def test_profile_blocks_ambient_scope_and_background_producers(configured, tmp_path):
    async def run():
        runtime = create_mvp(configured, tmp_path)
        await runtime.start(deletion_manifest=(), legacy_writers_stopped=True)
        for scope, directed in [(SCOPE, False), (SCOPE + "different", True)]:
            with pytest.raises(StoreError, match="MVP0_INPUT_DISABLED"):
                await runtime.accept(
                    scope=scope,
                    actor=ACTOR,
                    external_id="blocked",
                    text="ambient",
                    directed=directed,
                )
        with pytest.raises(StoreError, match="MVP0_CAPABILITY_DISABLED"):
            runtime.offer_proactive(
                scope=SCOPE, cause_id="disabled", evidence_id="none"
            )
        with pytest.raises(StoreError, match="MVP0_CAPABILITY_DISABLED"):
            await runtime.submit_task("none")
        assert runtime.schedule_maintenance() is None
        assert not await runtime.run_execution_next()
        assert not configured.provider.requests
        assert not configured.platform.sent

    asyncio.run(run())


def test_restart_cancels_missing_event_but_new_input_works(configured, tmp_path):
    async def run():
        old = create_mvp(configured, tmp_path)
        await old.start(deletion_manifest=(), legacy_writers_stopped=True)
        await accept(old, "pending-old")
        await old.close()
        runtime = create_mvp(configured, tmp_path)
        await runtime.start(deletion_manifest=(), legacy_writers_stopped=True)
        row = runtime.repository.connection.execute(
            "SELECT state,reason_code FROM yy_jobs WHERE kind='ingress'"
        ).fetchone()
        assert tuple(row) == ("cancelled", "MVP0_NATIVE_EVENT_LOST")
        assert not await runtime.run_next()
        await accept(runtime, "new")
        await drain(runtime)
        await runtime.send_next()
        assert len(configured.platform.sent) == 1

    asyncio.run(run())


def test_old_proactive_and_outbox_are_not_dispatched(configured, tmp_path):
    async def run():
        old = configured.create()
        await old.start(deletion_manifest=(), legacy_writers_stopped=True)
        incoming = await old.accept(
            scope=SCOPE,
            actor=ACTOR,
            external_id="old",
            text="old question",
            directed=True,
        )
        await old.run_next()
        old.offer_proactive(
            scope=SCOPE, cause_id="old-proactive", evidence_id=incoming["evidence_id"]
        )
        await old.close()
        runtime = create_mvp(configured, tmp_path)
        await runtime.start(deletion_manifest=(), legacy_writers_stopped=True)
        assert not await runtime.run_next()
        assert await runtime.send_next() is None
        assert not configured.platform.sent
        assert (
            runtime.repository.connection.execute(
                "SELECT count(*) FROM yy_outbox"
            ).fetchone()[0]
            == 1
        )
        await accept(runtime, "new")
        await drain(runtime)
        await runtime.send_next()
        assert len(configured.platform.sent) == 1

    asyncio.run(run())


def test_history_is_bounded_and_excludes_deleted_source(configured, tmp_path):
    async def run():
        runtime = create_mvp(configured, tmp_path, history_rounds=1)
        await runtime.start(deletion_manifest=(), legacy_writers_stopped=True)
        first = await accept(runtime, "first", "older question")
        await drain(runtime)
        await runtime.send_next()
        await accept(runtime, "second", "recent question")
        await drain(runtime)
        await runtime.send_next()
        third = await accept(runtime, "third", "current question")
        await drain(runtime)
        messages = configured.provider.requests[-1]["messages"]
        assert any(m.get("content") == "recent question" for m in messages)
        assert not any(m.get("content") == "older question" for m in messages)
        assert sum(m.get("content") == "current question" for m in messages) == 1
        assert len(messages) == 4
        assert first["evidence_id"] != third["evidence_id"]
        await runtime.evidence.tombstone(
            command_id="delete-first",
            scope=SCOPE,
            evidence_id=first["evidence_id"],
            expected_revision=1,
        )
        await accept(runtime, "fourth", "after deletion")
        await drain(runtime)
        after = configured.provider.requests[-1]["messages"]
        assert [m["role"] for m in after] == ["system", "user"]

    asyncio.run(run())


def test_duplicate_and_budget_denial_do_not_add_http(configured, tmp_path):
    async def run():
        runtime = create_mvp(configured, tmp_path)
        await runtime.start(deletion_manifest=(), legacy_writers_stopped=True)
        await accept(runtime, "same")
        await drain(runtime)
        await runtime.send_next()
        duplicate = await accept(runtime, "same")
        assert duplicate["duplicate"]
        await drain(runtime)
        assert len(configured.provider.requests) == 1
        assert len(configured.platform.sent) == 1
        with runtime.repository.transaction() as conn:
            conn.execute(
                "UPDATE yy_budget_buckets SET limit_value=0 WHERE category='total'"
            )
        await accept(runtime, "denied")
        with pytest.raises(StoreError, match="BUDGET_DENIED"):
            await drain(runtime)
        assert len(configured.provider.requests) == 1
        assert len(configured.platform.sent) == 1
        assert not runtime.active

    asyncio.run(run())


def test_event_registry_capacity_expiry_and_identity():
    clock = [0]
    registry = EventRegistry(lambda: clock[0], capacity=1)
    original = object()
    assert registry.add(SCOPE, "id", original)
    assert not registry.add(SCOPE, "id", object())
    assert registry.events[(SCOPE, "id")][0] is original
    with pytest.raises(StoreError, match="MVP0_EVENT_CAPACITY"):
        registry.add(SCOPE, "other", object())
    clock[0] = 120001
    assert registry.add(SCOPE, "new", object())
    assert len(registry.events) == 1


def test_local_help_and_send_ceiling_use_durable_attempt_ledger(configured, tmp_path):
    async def run():
        runtime = create_mvp(configured, tmp_path, max_send_attempts=1)
        await runtime.start(deletion_manifest=(), legacy_writers_stopped=True)
        configured.platform.outcomes.append(TimeoutError("fixture unknown"))
        await accept(runtime, "help", "/盈盈帮助")
        await drain(runtime)
        await runtime.send_next()
        assert not configured.provider.requests
        assert len(configured.platform.sent) == 1
        assert "暂不支持提醒" in configured.platform.sent[0][1]
        await accept(runtime, "after-cap", "another question")
        await drain(runtime)
        assert await runtime.send_next() is None
        assert not configured.provider.requests
        assert len(configured.platform.sent) == 1
        row = runtime.repository.connection.execute(
            "SELECT reason_code FROM yy_jobs WHERE reason_code='MVP0_PROBE_SEND_LIMIT'"
        ).fetchone()
        assert row is not None
        assert not runtime.event_registry.events

    asyncio.run(run())
