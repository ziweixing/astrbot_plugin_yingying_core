"""Observe native intermediate rounds and isolate concurrent task scopes."""

import asyncio

import pytest
from astrbot_plugin_yingying_core.adapters.native_scope import NativeModelScope
from astrbot_plugin_yingying_core.store import StoreError
from test_model_invocation import invocation as invocation


def controller(state, scope, run):
    return NativeModelScope(
        state.gateway,
        scope=scope,
        root_task="task",
        run_id=run,
        provider_id="provider",
        model="deepseek-flash",
        input_est=400,
        output_cap=40,
        deadline=state.clock[0] + 60000,
        binder=state.adapter.bind_session,
    )


async def call(state, history=None):
    return await state.provider.text_chat(
        prompt=None,
        contexts=history or [{"role": "user", "content": "question"}],
        model="deepseek-flash",
        max_tokens=40,
        request_max_retries=5,
    )


def test_mvp_final_payload_gate_and_durable_probe_ceiling(invocation):
    state = invocation

    async def run():
        owner = controller(state, "fixture/bot/group/A", "mvp-first")
        owner.expected_messages = ({"role": "user", "content": "question"},)
        owner.attempt_limit = 1
        with owner.bind():
            with pytest.raises(StoreError, match="MVP0_REQUEST_MUTATED"):
                await owner.request(
                    "provider",
                    lambda: None,
                    {
                        "messages": list(owner.expected_messages),
                        "extra_body": {"tools": [{"type": "function"}]},
                    },
                )
            assert not state.requests
            await call(state)
        successor = controller(state, "fixture/bot/group/A", "mvp-after-restart")
        successor.expected_messages = owner.expected_messages
        successor.attempt_limit = 1
        with successor.bind():
            with pytest.raises(StoreError, match="MVP0_PROBE_ATTEMPT_LIMIT"):
                await call(state)
        assert len(state.requests) == 1
        assert state.boundary.attempt_observer.get() is None

    asyncio.run(run())


def test_native_tool_intermediate_rounds_have_distinct_accounted_attempts(invocation):
    state = invocation

    async def run():
        owner = controller(state, "fixture/bot/group/A", "native-A")
        with owner.bind():
            first = await call(state)
            assert first.tools_call_name == ["fixture.read"]
            history = [
                {
                    "role": "assistant",
                    "content": None,
                    "reasoning_content": "protocol",
                    "tool_calls": [
                        {
                            "id": "tool-1",
                            "type": "function",
                            "function": {"name": "fixture.read", "arguments": "{}"},
                        }
                    ],
                },
                {
                    "role": "tool",
                    "tool_call_id": "tool-1",
                    "content": "simulated read result",
                },
            ]
            await call(state, history)
            with pytest.raises(StoreError, match="SCOPE_DENIED"):
                await asyncio.create_task(call(state))
        assert state.boundary.attempt_observer.get() is None
        assert owner.rounds == 2

    asyncio.run(run())
    assert len(state.requests) == 2
    rows = list(
        state.repo.connection.execute("SELECT state,usage_json FROM yy_model_calls")
    )
    assert len(rows) == 2 and all(row["state"] == "completed" for row in rows)
    assert (
        state.repo.connection.execute(
            "SELECT settled FROM yy_budget_buckets WHERE category='total'"
        ).fetchone()[0]
        == 40
    )


def test_concurrent_scopes_and_cancellation_reset_without_cross_session_leak(
    invocation,
):
    state = invocation

    async def run():
        entered, release = asyncio.Event(), asyncio.Event()
        waiting = [0]

        async def wait():
            waiting[0] += 1
            if waiting[0] == 2:
                entered.set()
            await release.wait()

        state.outcomes.extend([wait, wait])

        async def task(scope):
            owner = controller(state, scope, scope)
            try:
                with owner.bind():
                    assert state.boundary.attempt_observer.get() is owner
                    await call(state)
            finally:
                assert state.boundary.attempt_observer.get() is None

        first = asyncio.create_task(task("fixture/bot/group/A"))
        second = asyncio.create_task(task("fixture/bot/group/B"))
        await entered.wait()
        assert state.boundary.attempt_observer.get() is None
        first.cancel()
        with pytest.raises(asyncio.CancelledError):
            await first
        release.set()
        await second

    asyncio.run(run())
    rows = {
        row["scope"]: row["state"]
        for row in state.repo.connection.execute(
            "SELECT scope,state FROM yy_model_calls"
        )
    }
    assert rows == {
        "fixture/bot/group/A": "unknown",
        "fixture/bot/group/B": "completed",
    }
    assert len(state.requests) == 2
