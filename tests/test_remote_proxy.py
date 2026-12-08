"""Exercise candidate core protocol; no actual DSH host is started or assumed."""

import asyncio
from datetime import datetime

import pytest
from astrbot_plugin_yingying_core.remote_proxy import (
    RemoteModelIntent,
    RemoteProxy,
    RemoteToolIntent,
)
from astrbot_plugin_yingying_core.store import StoreError
from pydantic import ValidationError
from test_model_invocation import invocation as invocation
from test_read_execution import Executor
from test_runtime_integration import configured as configured
from test_tasks import prepared


async def proxy_setup(configured):
    """Create an explicit local fake session and real gateway/task composition.

    Args:
        configured: Offline runtime/provider/platform fixture.

    Returns:
        Core runtime, task, proxy, out-of-band test credential and strict intent.
    """
    runtime, spec, source = await prepared(configured)
    executor = Executor()
    runtime.execution.bind(
        capability_id=spec.capability_id, executor_id="fake-only", executor=executor
    )
    runtime.tasks.create(command_id="task", spec=spec)
    await runtime.submit_task(spec.task_id)
    proxy = RemoteProxy(runtime)
    token = proxy.register_session(
        task_id=spec.task_id, session_id="fake-session:" + spec.task_id
    )
    day = (
        datetime.fromtimestamp(runtime.clock() / 1000, runtime.gateway.timezone)
        .date()
        .isoformat()
    )
    runtime.gateway.configure_bucket(
        period=day, category="purpose:deliberate", limit=20000
    )
    row = runtime.repository.connection.execute(
        "SELECT fence FROM yy_tasks WHERE id=?", (spec.task_id,)
    ).fetchone()
    intent = RemoteModelIntent(
        call_id="call-1",
        task_id=spec.task_id,
        scope=spec.scope,
        session_id="fake-session:" + spec.task_id,
        epoch=runtime.generation,
        fence=row[0],
        model=runtime.model,
        messages=({"role": "user", "content": "Read the authorized fixture."},),
        output_cap=32,
    )
    return runtime, spec, source, proxy, token, intent


def test_proxy_budget_denial_makes_no_upstream_http(configured):
    async def run():
        runtime, spec, _, proxy, token, intent = await proxy_setup(configured)
        runtime.gateway.configure_bucket(period=spec.task_id, category="task", limit=0)
        with pytest.raises(StoreError, match="BUDGET_DENIED"):
            await proxy.invoke_model(intent, session_token=token)
        assert not configured.provider.requests
        assert (
            runtime.repository.connection.execute(
                "SELECT count(*) FROM yy_call_attempts"
            ).fetchone()[0]
            == 0
        )
        await runtime.close()

    asyncio.run(run())


def test_unlimited_remote_omits_numeric_token_limits_but_keeps_accounting(configured):
    async def run():
        runtime, spec, _, proxy, _, intent = await proxy_setup(configured)
        runtime.token_limits_disabled = True
        runtime.policy.token_limits_disabled = True
        runtime.gateway.adapter.unlimited_tokens = True
        runtime.gateway.max_pending_tokens = None
        token = proxy.register_session(
            task_id=spec.task_id, session_id=intent.session_id
        )
        day = (
            datetime.fromtimestamp(runtime.clock() / 1000, runtime.gateway.timezone)
            .date()
            .isoformat()
        )
        runtime.gateway.configure_bucket(period=day, category="total", limit=0)
        runtime.repository.connection.execute(
            "DELETE FROM yy_budget_buckets WHERE period_key=? AND category='purpose:deliberate'",
            (day,),
        )
        changed = intent.model_copy(
            update={
                "output_cap": None,
                "messages": ({"role": "user", "content": "x" * 70000},),
            }
        )
        await proxy.invoke_model(changed, session_token=token)
        buckets = runtime.repository.connection.execute(
            "SELECT category,limit_value,settled FROM yy_budget_buckets WHERE period_key=? AND category IN ('total','purpose:deliberate') ORDER BY category",
            (day,),
        ).fetchall()
        assert len(buckets) == 2 and all(row[1] is None and row[2] >= 20 for row in buckets)
        assert len(configured.provider.requests) == 1
        assert configured.provider.requests[0].get("max_tokens") is None
        row = runtime.repository.connection.execute(
            "SELECT state,output_cap,actual_usage_json FROM yy_call_attempts"
        ).fetchone()
        assert row[0] == "settled" and row[1] is None
        assert '"total_tokens": 20' in row[2]
        assert (
            runtime.repository.connection.execute(
                "SELECT limit_value FROM yy_budget_buckets WHERE period_key=? AND category='task'",
                (spec.task_id,),
            ).fetchone()[0]
            is None
        )
        await runtime.close()

    asyncio.run(run())


def test_duplicate_proxy_request_is_one_inference_and_digest_is_stable(configured):
    async def run():
        runtime, _, _, proxy, token, intent = await proxy_setup(configured)
        first = await proxy.invoke_model(intent, session_token=token)
        again = await proxy.invoke_model(
            intent.model_copy(
                update={
                    "messages": (
                        {"content": "Read the authorized fixture.", "role": "user"},
                    )
                }
            ),
            session_token=token,
        )
        assert again.call_id == first.call_id and len(configured.provider.requests) == 1
        with pytest.raises(StoreError, match="IDEMPOTENCY_CONFLICT"):
            await proxy.invoke_model(
                intent.model_copy(update={"output_cap": 31}), session_token=token
            )
        assert (
            runtime.repository.connection.execute(
                "SELECT count(*) FROM yy_model_calls"
            ).fetchone()[0]
            == 1
        )
        await runtime.close()

    asyncio.run(run())


@pytest.mark.parametrize(
    "change",
    [
        {"scope": "fixture/bot/group/other"},
        {"fence": 999},
        {"epoch": 999},
        {"session_id": "other"},
        {"model": "unapproved"},
    ],
)
def test_wrong_scope_epoch_fence_session_model_cannot_call(configured, change):
    async def run():
        runtime, _, _, proxy, token, intent = await proxy_setup(configured)
        with pytest.raises(StoreError):
            await proxy.invoke_model(
                intent.model_copy(update=change), session_token=token
            )
        assert not configured.provider.requests
        with pytest.raises(ValidationError):
            RemoteModelIntent(
                **{**intent.model_dump(), "upstream_url": "https://invalid.example"}
            )
        with pytest.raises(ValidationError):
            RemoteModelIntent(**{**intent.model_dump(), "streaming": True})
        await runtime.close()

    asyncio.run(run())


def test_retry_rechecks_authority_before_second_actual_http(configured):
    async def run():
        runtime, spec, _, proxy, token, intent = await proxy_setup(configured)

        async def revoke_then_fail():
            runtime.policy.revoke(
                command_id="revoke", grant_id=spec.grant_id, expected_revision=1
            )
            raise ConnectionError("synthetic transport uncertainty")

        configured.provider.outcomes.append(revoke_then_fail)
        with pytest.raises(StoreError, match="GRANT_REVOKED_OR_EXPIRED"):
            await proxy.invoke_model(intent, session_token=token)
        assert len(configured.provider.requests) == 1
        assert (
            runtime.repository.connection.execute(
                "SELECT count(*) FROM yy_call_attempts"
            ).fetchone()[0]
            == 1
        )
        assert (
            runtime.repository.connection.execute(
                "SELECT count(*) FROM yy_reservations WHERE state='unknown'"
            ).fetchone()[0]
            == 1
        )
        await runtime.close()

    asyncio.run(run())


def test_summary_and_subagent_have_no_separate_budget_or_round_bypass(configured):
    async def run():
        runtime, spec, _, _, _, _ = await proxy_setup(configured)
        proxy = RemoteProxy(runtime, max_calls=2)
        token = proxy.register_session(
            task_id=spec.task_id, session_id="bounded-fake-session"
        )
        row = runtime.repository.connection.execute(
            "SELECT fence FROM yy_tasks WHERE id=?", (spec.task_id,)
        ).fetchone()
        base = {
            "task_id": spec.task_id,
            "scope": spec.scope,
            "session_id": "bounded-fake-session",
            "epoch": runtime.generation,
            "fence": row[0],
            "model": runtime.model,
            "messages": ({"role": "user", "content": "small"},),
            "output_cap": 16,
        }
        await proxy.invoke_model(
            RemoteModelIntent(call_id="summary", call_kind="summary", **base),
            session_token=token,
        )
        await proxy.invoke_model(
            RemoteModelIntent(call_id="child", call_kind="subagent", **base),
            session_token=token,
        )
        with pytest.raises(StoreError, match="REMOTE_MODEL_ROUND_LIMIT"):
            await proxy.invoke_model(
                RemoteModelIntent(call_id="third", **base), session_token=token
            )
        assert len(configured.provider.requests) == 2
        assert (
            runtime.repository.connection.execute(
                "SELECT settled FROM yy_budget_buckets WHERE period_key=? AND category='task'",
                (spec.task_id,),
            ).fetchone()[0]
            == 40
        )
        await runtime.close()

    asyncio.run(run())


def test_read_tool_exact_arguments_nested_unknown_and_no_write_fallback(configured):
    async def run():
        runtime, spec, _, proxy, token, model = await proxy_setup(configured)
        called = []

        async def read(target, arguments):
            called.append((target, arguments))
            return {"external_id": "read-result"}

        proxy.bind_read_tool(
            name="fixture.read", capability_id=spec.capability_id, callback=read
        )
        values = {
            k: getattr(model, k)
            for k in ("task_id", "scope", "session_id", "epoch", "fence")
        }
        tool = RemoteToolIntent(
            call_id="tool", name="fixture.read", arguments=spec.arguments, **values
        )
        with pytest.raises(StoreError, match="REMOTE_TOOL_DENIED"):
            await proxy.invoke_tool(
                tool.model_copy(update={"name": "shell.execute"}), session_token=token
            )
        with pytest.raises(StoreError, match="REMOTE_TOOL_ARGUMENTS_DENIED"):
            await proxy.invoke_tool(
                tool.model_copy(update={"arguments": {"text": "different"}}),
                session_token=token,
            )
        assert not called
        assert (await proxy.invoke_tool(tool, session_token=token))[
            "external_id"
        ] == "read-result"
        await proxy.invoke_tool(tool, session_token=token)
        assert len(called) == 1
        assert runtime.context.tool_policy is None
        await runtime.close()

    asyncio.run(run())


def test_source_delete_clears_proxy_packet_and_cache_and_blocks_replay(configured):
    async def run():
        runtime, spec, source, proxy, token, intent = await proxy_setup(configured)
        await proxy.invoke_model(intent, session_token=token)
        await runtime.evidence.tombstone(
            command_id="delete",
            evidence_id=source.id,
            scope=spec.scope,
            expected_revision=1,
        )
        assert (
            runtime.repository.connection.execute(
                "SELECT request_json,state FROM yy_remote_model_calls"
            ).fetchone()[0]
            == ""
        )
        with pytest.raises(StoreError):
            await proxy.invoke_model(intent, session_token=token)
        assert len(configured.provider.requests) == 1
        await runtime.close()

    asyncio.run(run())


def test_concurrent_duplicate_waiter_cancellation_never_restarts_inference(configured):
    async def run():
        runtime, _, _, proxy, token, intent = await proxy_setup(configured)
        started, release = asyncio.Event(), asyncio.Event()

        async def hold():
            started.set()
            await release.wait()

        configured.provider.outcomes.append(hold)
        primary = asyncio.create_task(proxy.invoke_model(intent, session_token=token))
        await started.wait()
        duplicate = asyncio.create_task(proxy.invoke_model(intent, session_token=token))
        await asyncio.sleep(0)
        duplicate.cancel()
        with pytest.raises(asyncio.CancelledError):
            await duplicate
        with pytest.raises(StoreError, match="RESOURCE_BUSY"):
            await proxy.invoke_model(
                intent.model_copy(update={"call_id": "another"}), session_token=token
            )
        assert len(configured.provider.requests) == 1
        release.set()
        first = await primary
        again = await proxy.invoke_model(intent, session_token=token)
        assert first.call_id == again.call_id and len(configured.provider.requests) == 1
        await runtime.close()

    asyncio.run(run())


def test_shutdown_preserves_unknown_charge_and_old_epoch_cannot_resume(configured):
    async def run():
        runtime, _, _, proxy, token, intent = await proxy_setup(configured)
        started, release = asyncio.Event(), asyncio.Event()

        async def hold():
            started.set()
            await release.wait()

        configured.provider.outcomes.append(hold)
        running = asyncio.create_task(proxy.invoke_model(intent, session_token=token))
        await started.wait()
        await runtime.close()
        assert running.cancelled()
        restored = configured.create()
        await restored.start(deletion_manifest=(), legacy_writers_stopped=True)
        assert (
            restored.repository.connection.execute(
                "SELECT count(*) FROM yy_reservations WHERE state='unknown'"
            ).fetchone()[0]
            == 1
        )
        assert (
            restored.repository.connection.execute(
                "SELECT state FROM yy_remote_model_calls"
            ).fetchone()[0]
            == "unknown"
        )
        replay = RemoteProxy(restored)
        with pytest.raises(StoreError, match="REMOTE_SESSION_DENIED"):
            await replay.invoke_model(intent, session_token=token)
        assert len(configured.provider.requests) == 1
        await restored.close()

    asyncio.run(run())


def test_completed_gateway_receipt_recovers_lost_proxy_ack_without_http(configured):
    async def run():
        import sqlite3

        from astrbot_plugin_yingying_core.remote_proxy import RemoteCallLookup

        runtime, _, _, proxy, token, intent = await proxy_setup(configured)
        db = runtime.repository.connection
        db.execute(
            "CREATE TEMP TRIGGER reject_proxy_ack BEFORE UPDATE ON main.yy_remote_model_calls WHEN NEW.state='completed' BEGIN SELECT RAISE(ABORT,'fixture proxy ack loss'); END"
        )
        with pytest.raises(sqlite3.IntegrityError):
            await proxy.invoke_model(intent, session_token=token)
        assert len(configured.provider.requests) == 1
        db.execute("DROP TRIGGER reject_proxy_ack")
        recovered = await proxy.invoke_model(intent, session_token=token)
        lookup = RemoteCallLookup(
            **{
                k: getattr(intent, k)
                for k in ("call_id", "task_id", "scope", "session_id", "epoch", "fence")
            }
        )
        assert (
            proxy.lookup_model(lookup, session_token=token).call_id == recovered.call_id
        )
        assert len(configured.provider.requests) == 1
        await runtime.close()

    asyncio.run(run())


def test_nested_unknown_tool_has_no_fallback_and_future_calls_stop_on_cancel(
    configured,
):
    async def run():
        runtime, spec, _, proxy, token, intent = await proxy_setup(configured)
        envelope = {
            k: getattr(intent, k)
            for k in ("task_id", "scope", "session_id", "epoch", "fence")
        }
        blocked = RemoteToolIntent(
            call_id="nested", name="shell.execute", arguments={}, **envelope
        )

        async def nested(target, arguments):
            await proxy.invoke_tool(blocked, session_token=token)
            raise AssertionError(
                "Unknown nested tool cannot return to a shell fallback"
            )

        proxy.bind_read_tool(
            name="fixture.read", capability_id=spec.capability_id, callback=nested
        )
        with pytest.raises(StoreError, match="REMOTE_TOOL_DENIED"):
            await proxy.invoke_tool(
                RemoteToolIntent(
                    call_id="outer",
                    name="fixture.read",
                    arguments=spec.arguments,
                    **envelope,
                ),
                session_token=token,
            )
        await runtime.cancel_task(spec.task_id)
        with pytest.raises(StoreError, match="REMOTE_TASK_NOT_ACTIVE"):
            await proxy.invoke_model(intent, session_token=token)
        assert not configured.provider.requests
        await runtime.close()

    asyncio.run(run())


def test_per_http_guard_proves_no_submission_and_releases_only_that_attempt(invocation):
    async def run():
        checks = [0]

        def guard():
            checks[0] += 1
            if checks[0] == 2:
                raise StoreError("FAKE_AUTHORITY_REVOKED_BEFORE_HTTP")

        with pytest.raises(StoreError, match="FAKE_AUTHORITY_REVOKED_BEFORE_HTTP"):
            await invocation.gateway.invoke(invocation.request, admission_check=guard)
        assert not invocation.requests
        row = invocation.repo.connection.execute(
            "SELECT state,settled_amount FROM yy_reservations"
        ).fetchone()
        assert row["state"] == "settled" and row["settled_amount"] == 0

    asyncio.run(run())


def test_known_session_credential_cannot_enter_model_packet_or_stored_request(
    configured,
):
    async def run():
        runtime, _, _, proxy, token, intent = await proxy_setup(configured)
        with pytest.raises(StoreError, match="REMOTE_CREDENTIAL_IN_INPUT"):
            await proxy.invoke_model(
                intent.model_copy(
                    update={"messages": ({"role": "user", "content": token},)}
                ),
                session_token=token,
            )
        assert not runtime.repository.connection.execute(
            "SELECT 1 FROM yy_remote_model_calls"
        ).fetchone()
        assert not configured.provider.requests
        await runtime.close()

    asyncio.run(run())


def test_internal_context_has_exact_core_actor_without_loosening_external_scope(
    configured,
):
    async def run():
        from astrbot_plugin_yingying_core.context import ContextRequest
        from astrbot_plugin_yingying_core.contracts import Actor, ScopeKey

        runtime, _, _, _, _, _ = await proxy_setup(configured)
        values = {
            "purpose": "deliberate",
            "scope": "internal/yingying",
            "topic": "fixture",
            "input_cap": 1000,
            "persona_version": "fixture",
            "system_prompt": "trusted fixture",
            "state_revision": 0,
            "history": ({"role": "user", "content": "internal fixture"},),
        }
        packet = runtime.context.build(
            ContextRequest(
                actor=Actor(
                    platform_instance="internal", account_id="yingying", kind="service"
                ),
                **values,
            )
        )
        assert packet.scope == "internal/yingying"
        with pytest.raises(ValueError):
            ContextRequest(
                actor=Actor(
                    platform_instance="internal", account_id="yingying", kind="member"
                ),
                **values,
            )
        with pytest.raises(ValueError):
            ScopeKey.parse("internal/yingying")
        await runtime.close()

    asyncio.run(run())


def test_proxy_and_core_call_share_atomic_last_total_budget(configured):
    async def run():
        from astrbot_plugin_yingying_core.contracts import ModelRequest

        runtime, _, _, proxy, token, intent = await proxy_setup(configured)
        started, release = asyncio.Event(), asyncio.Event()

        async def hold():
            started.set()
            await release.wait()

        configured.provider.outcomes.append(hold)
        first = asyncio.create_task(proxy.invoke_model(intent, session_token=token))
        await started.wait()
        db = runtime.repository.connection
        day = (
            datetime.fromtimestamp(runtime.clock() / 1000, runtime.gateway.timezone)
            .date()
            .isoformat()
        )
        reserved = db.execute(
            "SELECT reserved FROM yy_budget_buckets WHERE period_key=? AND category='total'",
            (day,),
        ).fetchone()[0]
        runtime.gateway.configure_bucket(period=day, category="total", limit=reserved)
        runtime.gateway.configure_bucket(
            period="interactive-fixture", category="task", limit=20000
        )
        request = ModelRequest.model_validate_json(
            db.execute("SELECT request_json FROM yy_remote_model_calls").fetchone()[0]
        )
        interactive = request.model_copy(
            update={
                "command_id": "interactive-fixture",
                "purpose": "chat",
                "profile": "P2",
                "root_task": "interactive-fixture",
            }
        )
        with pytest.raises(StoreError, match="BUDGET_DENIED"):
            await runtime.gateway.invoke(interactive)
        assert len(configured.provider.requests) == 1
        release.set()
        await first
        assert (
            db.execute(
                "SELECT settled FROM yy_budget_buckets WHERE period_key=? AND category='total'",
                (day,),
            ).fetchone()[0]
            == 20
        )
        await runtime.close()

    asyncio.run(run())


def test_same_session_rebind_rotates_credential_and_reuses_receipt(configured):
    async def run():
        runtime, spec, _, proxy, token, intent = await proxy_setup(configured)
        first = await proxy.invoke_model(intent, session_token=token)
        rotated = proxy.register_session(
            task_id=spec.task_id, session_id=intent.session_id
        )
        with pytest.raises(StoreError, match="REMOTE_SESSION_DENIED"):
            await proxy.invoke_model(intent, session_token=token)
        assert (
            await proxy.invoke_model(intent, session_token=rotated)
        ).call_id == first.call_id
        assert len(configured.provider.requests) == 1
        assert (
            runtime.repository.connection.execute(
                "SELECT count(*) FROM yy_remote_proxy_sessions"
            ).fetchone()[0]
            == 1
        )
        await runtime.close()

    asyncio.run(run())


def test_persona_revision_change_invalidates_proxy_cache_without_reinferencing(
    configured,
):
    async def run():
        runtime, _, _, proxy, token, intent = await proxy_setup(configured)
        await proxy.invoke_model(intent, session_token=token)
        runtime.persona_text = "another explicit test persona version"
        with pytest.raises(StoreError, match="REMOTE_CALL_RESULT_UNAVAILABLE"):
            await proxy.invoke_model(intent, session_token=token)
        assert len(configured.provider.requests) == 1
        await runtime.close()

    asyncio.run(run())


def test_transport_credential_from_tool_result_is_not_cached_or_returned(configured):
    async def run():
        runtime, spec, _, proxy, token, model = await proxy_setup(configured)

        async def unsafe_fixture(target, arguments):
            return {"external_id": token}

        proxy.bind_read_tool(
            name="fixture.read",
            capability_id=spec.capability_id,
            callback=unsafe_fixture,
        )
        envelope = {
            k: getattr(model, k)
            for k in ("task_id", "scope", "session_id", "epoch", "fence")
        }
        with pytest.raises(StoreError, match="REMOTE_CREDENTIAL_IN_OUTPUT"):
            await proxy.invoke_tool(
                RemoteToolIntent(
                    call_id="tool",
                    name="fixture.read",
                    arguments=spec.arguments,
                    **envelope,
                ),
                session_token=token,
            )
        assert (
            runtime.repository.connection.execute(
                "SELECT result_json FROM yy_remote_tool_calls"
            ).fetchone()[0]
            is None
        )
        await runtime.close()

    asyncio.run(run())
