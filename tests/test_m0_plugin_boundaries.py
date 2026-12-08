"""Offline M0 evidence through the plugin ingress and real gateway."""

import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest
from astrbot_plugin_yingying_core.adapters.ingress import AstrBotIngressBinding
from astrbot_plugin_yingying_core.adapters.plugin_http import (
    HTTPBinding,
    PluginHTTPAdapter,
)
from astrbot_plugin_yingying_core.store import StoreError
from test_lifecycle import plugin_class
from test_model_invocation import invocation as invocation
from test_plugin_mvp0 import configured as configured, fake_http, plugin_runtime
from test_runtime_integration import ACTOR, SCOPE


def adapter():
    return PluginHTTPAdapter(
        HTTPBinding(
            "provider",
            "deepseek-flash",
            "https://fixture.example/v1/chat/completions",
            "fixture-key",
            10,
        )
    )


def event(case):
    e = Mock()
    e.get_platform_id.return_value = "fixture"
    e.get_self_id.return_value = "bot"
    e.get_sender_id.return_value = "bot" if case == "bot" else "member"
    e.get_group_id.return_value = "B" if case == "outside" else "A"
    e.get_message_type.return_value = SimpleNamespace(name="GROUP_MESSAGE")
    e.message_obj.message_id = "event-1"
    e.get_message_str.return_value = "question" if case != "empty" else "   "
    plain = type("Plain", (), {"text": "question" if case != "empty" else "   "})()
    mention = type("At", (), {"qq": "other" if case == "other" else "bot"})()
    if case == "ordinary" or case == "outside":
        parts = [plain]
    elif case == "all":
        parts = [type("AtAll", (), {})(), plain]
    else:
        parts = [mention, plain]
    e.get_messages.return_value = parts
    return e


@pytest.mark.parametrize(
    "case", ["ordinary", "outside", "other", "all", "bot", "empty", "valid"]
)
def test_public_ingress_filters_and_valid_control(
    configured, tmp_path, monkeypatch, case
):
    async def run():
        calls = fake_http(monkeypatch)
        runtime = plugin_runtime(configured, tmp_path, adapter())
        await runtime.start(deletion_manifest=(), legacy_writers_stopped=True)
        plugin = plugin_class()(None, {"enabled": True})
        plugin.bind_runtime(
            runtime,
            AstrBotIngressBinding(frozenset({SCOPE})),
            deletion_manifest=(),
            legacy_writer_probe=AsyncMock(return_value=True),
        )
        e = event(case)
        await plugin.ingress_event(e)
        if case == "valid":
            await plugin.ingress_event(e)
            assert await runtime.run_next()
            assert len(calls) == 1
            assert await runtime.send_next()
            assert len(configured.platform.sent) == 1
            while await runtime.run_next():
                pass
            assert len(calls) == 1
        else:
            assert not await runtime.run_next()
            assert await runtime.send_next() is None
            assert not calls and not configured.platform.sent
            assert (
                runtime.repository.connection.execute(
                    "SELECT count(*) FROM yy_outbox"
                ).fetchone()[0]
                == 0
            )
        if case == "outside":
            e.stop_event.assert_not_called()
        await runtime.close()

    asyncio.run(run())


def test_plugin_token_budget_denial_has_no_http_or_reservation(
    configured, tmp_path, monkeypatch
):
    async def run():
        calls = fake_http(monkeypatch)
        runtime = plugin_runtime(configured, tmp_path, adapter())
        await runtime.start(deletion_manifest=(), legacy_writers_stopped=True)
        db = runtime.repository.connection
        with runtime.repository.transaction() as conn:
            conn.execute(
                "UPDATE yy_budget_buckets SET limit_value=0 WHERE category='total'"
            )
        await runtime.accept(
            scope=SCOPE,
            actor=ACTOR,
            external_id="budget",
            text="question",
            directed=True,
        )
        with pytest.raises(StoreError, match="BUDGET_DENIED"):
            await runtime.run_next()
        assert not calls and not configured.platform.sent
        assert db.execute(
            "SELECT limit_value, settled, reserved FROM yy_budget_buckets WHERE category='total'"
        ).fetchone()[:] == (0, 0, 0)
        assert db.execute("SELECT count(*) FROM yy_call_attempts").fetchone()[0] == 0
        assert db.execute("SELECT count(*) FROM yy_reservations").fetchone()[0] == 0
        assert await runtime.send_next() is None
        await runtime.close()

    asyncio.run(run())


@pytest.mark.parametrize("field", ["tool_calls", "function_call"])
def test_plugin_rejects_model_tool_proposals_and_settles(
    configured, tmp_path, monkeypatch, field
):
    async def run():
        calls = fake_http(
            monkeypatch,
            extra_message={
                field: [{"id": "fixture"}]
                if field == "tool_calls"
                else {"name": "fixture"}
            },
        )
        runtime = plugin_runtime(configured, tmp_path, adapter())
        await runtime.start(deletion_manifest=(), legacy_writers_stopped=True)
        await runtime.accept(
            scope=SCOPE, actor=ACTOR, external_id="tool", text="question", directed=True
        )
        with pytest.raises(StoreError, match="MVP0_TOOL_PROPOSAL_DENIED"):
            await runtime.run_next()
        db = runtime.repository.connection
        assert len(calls) == 1 and not configured.platform.sent
        assert (
            db.execute("SELECT state FROM yy_call_attempts").fetchone()[0] == "settled"
        )
        assert db.execute(
            "SELECT settled, reserved FROM yy_budget_buckets WHERE category='total'"
        ).fetchone()[:] == (25, 0)
        assert db.execute("SELECT count(*) FROM yy_outbox").fetchone()[0] == 0
        assert (
            db.execute(
                "SELECT count(*) FROM yy_evidence WHERE kind='tool_result'"
            ).fetchone()[0]
            == 0
        )
        assert not await runtime.run_next()
        assert await runtime.send_next() is None
        assert len(calls) == 1 and not configured.platform.sent
        await runtime.close()

    asyncio.run(run())
