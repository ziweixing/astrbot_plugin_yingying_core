"""Exercise lifecycle and identity bindings without importing an online AstrBot app."""

import ast
import asyncio
import time
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest
from astrbot_plugin_yingying_core.adapters.ingress import AstrBotIngressBinding
from astrbot_plugin_yingying_core.contracts import ScopeKey
from astrbot_plugin_yingying_core.store import StoreError
from test_model_invocation import invocation as invocation
from test_runtime_integration import configured as configured


def plugin_class():
    source = Path(__file__).parents[1] / "main.py"
    tree = ast.parse(source.read_text(encoding="utf-8"))
    definition = next(node for node in tree.body if isinstance(node, ast.ClassDef))
    definition.decorator_list = []
    for method in definition.body:
        if isinstance(method, (ast.FunctionDef, ast.AsyncFunctionDef)):
            method.decorator_list = []

    class Star:
        def __init__(self, context):
            self.context = context

    namespace = {
        "Star": Star,
        "Context": object,
        "AstrMessageEvent": object,
        "StoreError": StoreError,
        "logger": Mock(),
        "asyncio": asyncio,
        "time": time,
        "Path": Path,
        "__package__": "astrbot_plugin_yingying_core",
    }
    exec(
        compile(ast.Module(body=[definition], type_ignores=[]), str(source), "exec"),
        namespace,
    )
    return namespace["YingyingCore"]


def test_mvp_owns_only_target_and_blocks_non_at_and_unsupported(configured, tmp_path):
    from test_mvp0 import create_mvp

    async def run():
        runtime = create_mvp(configured, tmp_path)
        await runtime.start(deletion_manifest=(), legacy_writers_stopped=True)
        cls = plugin_class()
        plugin = cls(None, {"enabled": True})
        plugin.bind_runtime(
            runtime,
            AstrBotIngressBinding(
                frozenset({str(ScopeKey("fixture", "bot", "group", "A"))})
            ),
            deletion_manifest=(),
            legacy_writer_probe=AsyncMock(return_value=True),
        )
        event = Mock()
        event.get_platform_id.return_value = "fixture"
        event.get_self_id.return_value = "bot"
        event.get_sender_id.return_value = "member"
        event.get_group_id.return_value = "B"
        event.get_message_type.return_value = SimpleNamespace(name="GROUP_MESSAGE")
        event.message_obj.message_id = "message"
        event.get_message_str.return_value = "question"
        event.get_messages.return_value = [type("Plain", (), {"text": "question"})()]
        await plugin.ingress_event(event)
        event.stop_event.assert_not_called()
        event.get_group_id.return_value = "A"
        await plugin.ingress_event(event)
        assert (
            runtime.repository.connection.execute(
                "SELECT count(*) FROM yy_jobs"
            ).fetchone()[0]
            == 0
        )
        event.get_messages.return_value = [type("Image", (), {})()]
        await plugin.ingress_event(event)
        assert not configured.provider.requests
        event.get_messages.return_value = [
            type("At", (), {"qq": "bot"})(),
            type("Plain", (), {"text": "question"})(),
        ]
        await plugin.ingress_event(event)
        await plugin.ingress_event(event)
        await runtime.run_next()
        await runtime.send_next()
        assert len(configured.provider.requests) == len(configured.platform.sent) == 1
        assert not runtime.event_registry.events
        await plugin.terminate()

    asyncio.run(run())


def test_profile_automatically_assembles_after_registry_readiness(
    configured, tmp_path, monkeypatch
):
    from astrbot_plugin_yingying_core import assembly
    from test_mvp0 import create_mvp

    async def run():
        candidate = create_mvp(configured, tmp_path)
        profile_path = tmp_path / "profile.json"
        profile_path.write_text(
            candidate.release_profile.model_dump_json(), encoding="utf-8"
        )
        runtime = SimpleNamespace(start=AsyncMock(), close=AsyncMock(), state="created")
        factory = Mock(return_value=(runtime, Mock(), (), AsyncMock(return_value=True)))
        monkeypatch.setattr(assembly, "assemble_mvp0", factory)
        monkeypatch.setattr(assembly, "account_reader", lambda _: "bot")
        context = SimpleNamespace(
            provider_manager=SimpleNamespace(inst_map={"provider": object()}),
            platform_manager=SimpleNamespace(
                platform_insts=[
                    SimpleNamespace(meta=lambda: SimpleNamespace(id="fixture"))
                ]
            ),
        )
        plugin = plugin_class()(
            context, {"enabled": True, "mvp0_profile_path": str(profile_path)}
        )
        await plugin.initialize()
        assert plugin.runtime is None
        await plugin.startup
        factory.assert_called_once_with(context, profile_path)
        runtime.start.assert_awaited_once()
        assert plugin.lifecycle_error is None
        await plugin.terminate()
        runtime.close.assert_awaited_once()
        factory.reset_mock()
        context.platform_manager.platform_insts = []
        waiting = plugin_class()(
            context, {"enabled": True, "mvp0_profile_path": str(profile_path)}
        )
        await waiting.initialize()
        await asyncio.sleep(0)
        factory.assert_not_called()
        await waiting.terminate()
        assert waiting.startup.cancelled()

    asyncio.run(run())


def test_default_disabled_and_explicit_lifecycle_cleanup():
    async def run():
        cls = plugin_class()
        disabled = cls(None, {"enabled": False})
        await disabled.initialize()
        with pytest.raises(StoreError, match="CORE_DISABLED"):
            disabled.bind_runtime(
                Mock(), Mock(), deletion_manifest=(), legacy_writer_probe=AsyncMock()
            )
        active = cls(None, {"enabled": True})
        runtime = SimpleNamespace(
            start=AsyncMock(),
            close=AsyncMock(),
            accept=AsyncMock(),
            state="ready",
            release_profile=None,
        )
        binding = SimpleNamespace(
            resolve=Mock(return_value={"text": "trusted"}), owns=Mock(return_value=True)
        )
        active.bind_runtime(
            runtime,
            binding,
            deletion_manifest=(),
            legacy_writer_probe=AsyncMock(return_value=True),
        )
        await active.initialize()
        runtime.start.assert_awaited_once_with(
            deletion_manifest=(), legacy_writers_stopped=True, background=True
        )
        event = Mock()
        await active.ingress_event(event)
        runtime.accept.assert_awaited_once_with(text="trusted")
        event.stop_event.assert_called_once()
        await active.terminate()
        runtime.close.assert_awaited_once()
        failure = cls(None, {"enabled": True})
        bad = SimpleNamespace(
            start=AsyncMock(side_effect=StoreError("STARTUP_PRECONDITION_FAILED")),
            close=AsyncMock(),
        )
        failure.bind_runtime(
            bad,
            binding,
            deletion_manifest=(),
            legacy_writer_probe=AsyncMock(return_value=False),
        )
        with pytest.raises(StoreError):
            await failure.initialize()
        bad.close.assert_awaited_once()

    asyncio.run(run())


def test_ingress_uses_adapter_identity_and_rejects_unverified_payloads():
    scope = str(ScopeKey("fixture", "bot", "group", "A"))
    binding = AstrBotIngressBinding(frozenset({scope}))
    event = Mock()
    event.get_platform_id.return_value = "fixture"
    event.get_self_id.return_value = "bot"
    event.get_sender_id.return_value = "member"
    event.get_group_id.return_value = "A"
    event.get_message_type.return_value = SimpleNamespace(name="GROUP_MESSAGE")
    event.message_obj.message_id = "native-id"
    event.get_messages.return_value = [type("Plain", (), {})()]
    event.get_message_str.return_value = "nickname is irrelevant"
    result = binding.resolve(event)
    assert result["actor"].account_id == "member" and result["scope"] == scope
    event.get_group_id.return_value = "B"
    assert binding.resolve(event) is None
    event.get_group_id.return_value = "A"
    event.message_obj.message_id = None
    with pytest.raises(StoreError, match="STABLE_EVENT_ID_REQUIRED"):
        binding.resolve(event)
    event.message_obj.message_id = "other"
    event.get_messages.return_value = [type("Image", (), {})()]
    with pytest.raises(StoreError, match="STRUCTURED_MESSAGE_REQUIRES_ADAPTER"):
        binding.resolve(event)


def test_native_binding_distinguishes_self_mention_atall_and_private_input():
    group = str(ScopeKey("fixture", "bot", "group", "A"))
    private = str(ScopeKey("fixture", "bot", "private", "member"))
    binding = AstrBotIngressBinding(frozenset({group, private}))
    event = Mock()
    event.get_platform_id.return_value = "fixture"
    event.get_self_id.return_value = "bot"
    event.get_sender_id.return_value = "member"
    event.get_group_id.return_value = "A"
    event.get_message_type.return_value = SimpleNamespace(name="GROUP_MESSAGE")
    event.message_obj.message_id = "native-route"
    event.get_message_str.return_value = "@bot is merely text"
    event.get_messages.return_value = [type("Plain", (), {})()]
    assert binding.resolve(event)["directed"] is False
    for name, target, expected in [
        ("At", "other", False),
        ("AtAll", "all", False),
        ("At", "bot", True),
    ]:
        event.get_messages.return_value = [type(name, (), {"qq": target})()]
        assert binding.resolve(event)["directed"] is expected
    event.get_message_type.return_value = SimpleNamespace(name="FRIEND_MESSAGE")
    event.get_messages.return_value = [type("Plain", (), {})()]
    assert binding.resolve(event)["directed"] is True
