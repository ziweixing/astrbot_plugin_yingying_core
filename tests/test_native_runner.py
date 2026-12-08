"""Compose native helper/request methods with runtime; SDK and loop control are fixtures."""

import ast
import asyncio
import sys
import typing
from pathlib import Path
from types import MethodType, ModuleType, SimpleNamespace
from unittest.mock import Mock

import pytest
from astrbot_plugin_yingying_core.adapters.native_runner import (
    AstrBotConversationRunner,
)
from astrbot_plugin_yingying_core.contracts import ModelRequest
from astrbot_plugin_yingying_core.store import StoreError
from test_model_invocation import invocation as invocation
from test_runtime_integration import ACTOR, SCOPE
from test_runtime_integration import configured as configured

ROOT = Path(__file__).resolve().parents[4]


@pytest.fixture(params=[False, True])
def assembled(configured, monkeypatch, request):
    state = configured.provider
    state.completion_class.role = "assistant"
    monkeypatch.setitem(
        sys.modules, "astrbot.core.provider.sources.attempt_context", state.boundary
    )

    class NativeObject:
        def __init__(self, **kwargs):
            self.__dict__.update(kwargs)

    class Request(NativeObject):
        model = None
        session_id = ""
        conversation = None

    class Hooks:
        @classmethod
        def __class_getitem__(cls, item):
            return cls

    def stub(name, **values):
        module = ModuleType(name)
        module.__dict__.update(values)
        monkeypatch.setitem(sys.modules, name, module)

    stub(
        "astrbot.core.astr_agent_context",
        AgentContextWrapper=NativeObject,
        AstrAgentContext=NativeObject,
    )
    stub("astrbot.core.astr_agent_tool_exec", FunctionToolExecutor=Mock())
    stub(
        "astrbot.core.tools.computer_tools.util",
        LOCAL_NETWORK_POLICY_NOTICE="fixture",
        get_local_permission_policy=Mock(),
        is_local_runtime=lambda _: False,
    )
    source_root = ROOT / (
        "盈盈资料库/06_脚本工具/yingying_implementation/framework_patches/staged"
        if request.param
        else "AstrBot/AstrBot"
    )
    tree = ast.parse(
        (
            source_root / "astrbot/core/agent/runners/tool_loop_agent_runner.py"
        ).read_text(encoding="utf-8")
    )
    cls = next(
        node
        for node in tree.body
        if isinstance(node, ast.ClassDef) and node.name == "ToolLoopAgentRunner"
    )
    methods = [
        node
        for node in cls.body
        if isinstance(node, ast.AsyncFunctionDef)
        and node.name in {"_await_or_stop", "_iter_llm_responses"}
    ]
    env = {
        "asyncio": asyncio,
        "T": typing,
        "LLMResponse": object,
        "AwaitableResultT": typing.TypeVar("R"),
    }
    exec(
        compile(
            ast.Module(body=methods, type_ignores=[]), "native_request_methods", "exec"
        ),
        env,
    )

    class LoopFixture:
        yingying_native_scope_protocol_version = 1
        _await_or_stop = env["_await_or_stop"]
        _iter_llm_responses = env["_iter_llm_responses"]
        _sanitize_contexts_for_provider = staticmethod(lambda messages: messages)

        def _func_tool_for_provider(self):
            return None

        async def reset(self, *, provider, request, run_context, streaming, **kwargs):
            assert (
                kwargs["request_max_retries"] == 1
                and kwargs["fallback_providers"] == []
            )
            assert self.EMPTY_OUTPUT_RETRY_ATTEMPTS == 1
            assert request.func_tool is None
            self.provider, self.req, self.run_context, self.streaming = (
                provider,
                request,
                run_context,
                streaming,
            )
            self.run_context.messages = request.contexts
            self._abort_signal = asyncio.Event()
            self.request_max_retries = kwargs["request_max_retries"]

        async def step_until_done(self, max_steps):
            assert max_steps == 4
            async for response in self._iter_llm_responses():
                self.final = response
                yield None

        def get_final_llm_resp(self):
            return self.final

    tree = ast.parse(
        (source_root / "astrbot/core/star/context.py").read_text(encoding="utf-8")
    )
    cls = next(
        node
        for node in tree.body
        if isinstance(node, ast.ClassDef) and node.name == "Context"
    )
    method = next(
        node
        for node in cls.body
        if isinstance(node, ast.AsyncFunctionDef) and node.name == "tool_loop_agent"
    )
    env = {
        "Any": typing.Any,
        "AstrMessageEvent": object,
        "ToolSet": object,
        "Message": type("Message", (), {}),
        "ContentPart": object,
        "LLMResponse": object,
        "Provider": type(state.provider),
        "ProviderNotFoundError": LookupError,
        "BaseAgentRunHooks": Hooks,
        "ProviderRequest": Request,
        "ToolLoopAgentRunner": LoopFixture,
        "get_astrbot_system_tmp_path": Mock(),
    }
    exec(
        compile(
            ast.Module(body=[method], type_ignores=[]),
            "native_tool_loop_helper",
            "exec",
        ),
        env,
    )

    async def resolve(identity):
        assert identity == "provider"
        return state.provider

    context = SimpleNamespace(
        provider_manager=SimpleNamespace(get_provider_by_id=resolve),
        yingying_native_context_protocol_version=1,
    )
    context.tool_loop_agent = MethodType(env["tool_loop_agent"], context)
    event = Mock()
    event.get_platform_id.return_value = "fixture"
    event.get_self_id.return_value = "bot"
    event.get_sender_id.return_value = "member"
    event.get_group_id.return_value = "A"
    event.get_message_type.return_value = SimpleNamespace(name="GROUP_MESSAGE")
    event.message_obj.message_id = "native-input"
    event.get_message_str.return_value = "hello"
    event.get_messages.return_value = [type("Plain", (), {})()]
    adapter = AstrBotConversationRunner(
        context,
        resolve_event=lambda _: event,
        binder=state.adapter.bind_session,
        protocol_probe=lambda: LoopFixture.yingying_native_scope_protocol_version,
    )
    return SimpleNamespace(adapter=adapter, event=event, context=context, state=state)


def test_native_helper_child_scope_caps_and_durable_final_cache(configured, assembled):
    async def run():
        runtime = configured.create(conversation_runner=assembled.adapter)
        await runtime.start(deletion_manifest=(), legacy_writers_stopped=True)
        await runtime.accept(
            scope=SCOPE,
            actor=ACTOR,
            external_id="native-input",
            text="hello",
            directed=True,
        )
        await runtime.run_next()
        db = runtime.repository.connection
        request = ModelRequest.model_validate_json(
            db.execute("SELECT request_json FROM yy_run_requests").fetchone()[0]
        )
        prior = await assembled.adapter(request, runtime.gateway)
        assert prior.content == "fixture reply" and len(assembled.state.requests) == 1
        assert assembled.state.requests[0]["max_tokens"] == 256
        assert assembled.state.requests[0]["model"] == "deepseek-flash"
        assert (
            db.execute("SELECT model_returned FROM yy_model_calls").fetchone()[0]
            == "mock-revision"
        )
        assert (await runtime.send_next())["state"] == "confirmed"
        assert assembled.state.boundary.attempt_observer.get() is None
        await runtime.close()
        assembled.adapter.resolve_event = lambda _: None
        resumed = configured.create(conversation_runner=assembled.adapter)
        await resumed.start(deletion_manifest=(), legacy_writers_stopped=True)
        cached = await assembled.adapter(request, resumed.gateway)
        assert cached == prior and len(assembled.state.requests) == 1
        await resumed.close()

    asyncio.run(run())


def test_mvp_two_turns_use_native_helper_and_attempt_scope(
    configured, assembled, tmp_path
):
    from test_mvp0 import accept, create_mvp, drain

    async def run():
        runtime = create_mvp(configured, tmp_path)
        assembled.adapter.attempt_limit = 5
        runtime.runner = assembled.adapter
        await runtime.start(deletion_manifest=(), legacy_writers_stopped=True)
        configured.platform.outcomes.append(True)
        await accept(runtime, "native-input", "hello")
        await drain(runtime)
        await runtime.send_next()
        assembled.event.message_obj.message_id = "native-second"
        assembled.event.get_message_str.return_value = "follow-up"
        await accept(runtime, "native-second", "follow-up")
        await drain(runtime)
        await runtime.send_next()
        assert len(assembled.state.requests) == 2
        messages = assembled.state.requests[-1]["messages"]
        assert len(messages) == 4
        assert messages[1] == {"role": "user", "content": "hello"}
        assert messages[2]["role"] == "assistant"
        assert messages[2]["content"] == "fixture reply"
        assert "未确认送达的发言" in messages[0]["content"]
        assert messages[-1] == {"role": "user", "content": "follow-up"}
        assert assembled.state.boundary.attempt_observer.get() is None
        assert not runtime.event_registry.events

    asyncio.run(run())


def test_unpatched_provider_and_tools_fail_before_sdk(configured, assembled):
    async def run():
        runtime = configured.create(conversation_runner=assembled.adapter)
        await runtime.start(deletion_manifest=(), legacy_writers_stopped=True)
        await runtime.accept(
            scope=SCOPE,
            actor=ACTOR,
            external_id="native-input",
            text="hello",
            directed=True,
        )
        assembled.state.provider.yingying_attempt_protocol_version = 0
        with pytest.raises(StoreError, match="CAPABILITY_UNAVAILABLE"):
            await runtime.run_next()
        assert not assembled.state.requests
        request = ModelRequest.model_validate_json(
            runtime.repository.connection.execute(
                "SELECT request_json FROM yy_run_requests"
            ).fetchone()[0]
        )
        request = request.model_copy(
            update={
                "packet": request.packet.model_copy(
                    update={
                        "tools": (
                            {
                                "type": "function",
                                "function": {"name": "not-authorized"},
                            },
                        )
                    }
                )
            }
        )
        with pytest.raises(StoreError, match="CAPABILITY_UNAVAILABLE"):
            await assembled.adapter(request, runtime.gateway)
        assert not assembled.state.requests
        await runtime.close()

    asyncio.run(run())


def test_native_cancellation_releases_registered_child_and_keeps_unknown(
    configured, assembled
):
    async def run():
        runtime = configured.create(conversation_runner=assembled.adapter)
        await runtime.start(deletion_manifest=(), legacy_writers_stopped=True)
        await runtime.accept(
            scope=SCOPE,
            actor=ACTOR,
            external_id="native-input",
            text="hello",
            directed=True,
        )
        entered = asyncio.Event()

        async def wait():
            entered.set()
            await asyncio.Event().wait()

        assembled.state.outcomes.append(wait)
        task = asyncio.create_task(runtime.run_next())
        await asyncio.wait_for(entered.wait(), timeout=3)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert assembled.state.boundary.attempt_observer.get() is None
        assert (
            runtime.repository.connection.execute(
                "SELECT state FROM yy_model_calls"
            ).fetchone()[0]
            == "unknown"
        )
        assert not configured.platform.sent
        await runtime.close()

    asyncio.run(run())


def test_copied_context_cannot_start_another_native_loop(assembled):
    from astrbot_plugin_yingying_core.adapters.native_scope import NativeModelScope

    async def run():
        gateway = assembled.state.gateway
        scope = NativeModelScope(
            gateway,
            scope=SCOPE,
            root_task="task",
            run_id="unowned-child",
            provider_id="provider",
            model="deepseek-flash",
            input_est=200,
            output_cap=40,
            deadline=assembled.state.clock[0] + 60000,
            binder=assembled.state.adapter.bind_session,
        )
        with scope.bind():
            with pytest.raises(StoreError, match="CAPABILITY_UNAVAILABLE"):
                await asyncio.create_task(
                    assembled.context.tool_loop_agent(
                        event=assembled.event,
                        chat_provider_id="provider",
                        contexts=[{"role": "user", "content": "hello"}],
                    )
                )
        assert not scope.delegates and not assembled.state.requests
        assert assembled.state.boundary.attempt_observer.get() is None

    asyncio.run(run())
