"""Run the native request guard independently of swallowed plugin exceptions."""

import ast
import asyncio
import inspect
import logging
from pathlib import Path
from types import SimpleNamespace

import pytest
from astrbot_plugin_yingying_core.adapters.context_bridge import NativeContextBridge
from astrbot_plugin_yingying_core.context import Context, ContextRequest
from astrbot_plugin_yingying_core.contracts import Actor, ScopeKey
from astrbot_plugin_yingying_core.store import Repository, StoreError
from test_legacy_isolation import GROUP, MEMORY, methods

ROOT = Path(__file__).resolve().parents[4]
SCOPE = str(ScopeKey("fixture", "bot", "group", "A"))
ACTOR = Actor(platform_instance="fixture", account_id="member", kind="member")


class Event:
    def __init__(self):
        self.extra = {}
        self.stopped = False
        self.plugins_name = None
        self.trace = SimpleNamespace(record=lambda *args, **kwargs: None)

    def get_extra(self, key):
        return self.extra.get(key)

    def set_extra(self, key, value):
        self.extra[key] = value

    def is_stopped(self):
        return self.stopped

    def stop_event(self):
        self.stopped = True


@pytest.fixture
def bridge(tmp_path):
    repo = Repository(tmp_path / "memory.db")
    repo.migrate(now_ms=1)
    calls = []

    async def factory(event, native):
        calls.append(1)
        return ContextRequest(
            purpose="chat",
            scope=SCOPE,
            actor=ACTOR,
            topic="",
            input_cap=4000,
            persona_version="v1",
            system_prompt=native.system_prompt,
            state_revision=0,
            history=tuple(native.contexts),
            current_message=await native.assemble_context(),
        )

    owner = NativeContextBridge(Context(repo, lambda: 1), factory)

    class Native:
        def __init__(self):
            self.system_prompt = "native persona"
            self.contexts = [{"role": "user", "content": "prior history"}]
            self.prompt = "current question"
            self.extra_user_content_parts = []
            self.image_urls, self.audio_urls = [], []
            self.func_tool, self.tool_calls_result = None, None

        async def assemble_context(self):
            return {"role": "user", "content": self.prompt}

    yield owner, Native(), Event(), calls
    repo.close()


def test_both_legacy_injectors_delegate_and_apply_once(bridge):
    owner, native, event, calls = bridge
    owner.mark(event, scope=SCOPE, actor_id=ACTOR.key)
    memory = methods(MEMORY / "main.py", {"inject"}, {})()
    group = methods(GROUP / "main.py", {"shape_context"}, {})()

    async def run():
        await memory.inject(event, native)
        await group.shape_context(event, native)
        first = await owner.apply(event, native)
        assert await owner.apply(event, native) is first
        assert await owner.validate_native(event, native)
        native.contexts[0]["content"] = "late in-place modification"
        assert not await owner.validate_native(event, native)

    asyncio.run(run())
    assert calls == [1]


@pytest.mark.parametrize("variant", ["development", "deployment_candidate"])
@pytest.mark.parametrize(
    "mode", ["missing", "swallowed_failure", "valid", "late_mutation", "unmanaged"]
)
def test_request_guard_fails_closed_after_all_handlers(bridge, variant, mode):
    owner, native, event, _ = bridge
    if mode != "unmanaged":
        owner.mark(event, scope=SCOPE, actor_id=ACTOR.key)
    if variant == "development":
        file = ROOT / "AstrBot/AstrBot/astrbot/core/pipeline/context_utils.py"
    else:
        file = (
            ROOT
            / "盈盈资料库/06_脚本工具/yingying_implementation/framework_patches/staged/astrbot/core/pipeline/context_utils.py"
        )
    tree = ast.parse(file.read_text(encoding="utf-8"))
    hook = next(
        node
        for node in tree.body
        if isinstance(node, ast.AsyncFunctionDef) and node.name == "call_event_hook"
    )

    class Kind:
        OnLLMRequestEvent = SimpleNamespace(name="request")
        OnCallingFuncToolEvent = SimpleNamespace(name="tool")

    async def handler(event, *args):
        if mode == "swallowed_failure":
            raise RuntimeError("fixture hook failure")
        if mode in {"valid", "late_mutation"}:
            await owner.apply(event, native)
        if mode == "late_mutation":
            native.contexts[0]["content"] = "foreign content after core"

    registered = SimpleNamespace(
        handler=handler,
        handler_module_path="fixture",
        handler_name="handler",
        handler_full_name="fixture.handler",
        event_type=Kind.OnLLMRequestEvent,
    )
    env = {
        "inspect": inspect,
        "logger": logging.getLogger("test"),
        "traceback": __import__("traceback"),
        "EventType": Kind,
        "star_handlers_registry": SimpleNamespace(
            get_handlers_by_event_type=lambda *args, **kwargs: [registered]
        ),
        "star_map": {
            "fixture": SimpleNamespace(name="fixture", display_name="fixture")
        },
    }
    exec(
        compile(
            ast.fix_missing_locations(ast.Module(body=[hook], type_ignores=[])),
            str(file),
            "exec",
            flags=__import__("__future__").annotations.compiler_flag,
        ),
        env,
    )
    stopped = asyncio.run(env["call_event_hook"](event, Kind.OnLLMRequestEvent, native))
    assert stopped is (mode not in {"valid", "unmanaged"})
    if stopped:
        assert (
            event.get_extra("yingying_core.failure_reason")
            == "CONTEXT_ADMISSION_FAILED"
        )


def test_owner_identity_cannot_be_changed_or_double_registered(bridge):
    owner, native, event, _ = bridge
    owner.mark(event, scope=SCOPE, actor_id=ACTOR.key)
    with pytest.raises(StoreError, match="SCOPE_DENIED"):
        owner.mark(event, scope=SCOPE, actor_id="fixture/imposter")
    with pytest.raises(StoreError, match="REVISION_CONFLICT"):
        NativeContextBridge(owner.context, owner.request_factory).mark(
            event, scope=SCOPE, actor_id=ACTOR.key
        )


def test_native_tools_are_filtered_without_mutating_registry_and_schema_tamper_is_rejected(
    bridge,
):
    import copy

    owner, native, event, _ = bridge

    class ToolSet:
        def __init__(self):
            self.tools = [
                SimpleNamespace(
                    name="fixture.read", active=True, description="original schema"
                ),
                SimpleNamespace(
                    name="ungranted.write", active=True, description="write"
                ),
            ]

        def openai_schema(self):
            return [
                {
                    "type": "function",
                    "function": {"name": tool.name, "description": tool.description},
                }
                for tool in self.tools
            ]

    original = ToolSet()
    native.func_tool = original
    previous = owner.request_factory

    async def factory(event, native):
        req = await previous(event, native)
        return req.model_copy(update={"tools": tuple(native.func_tool.openai_schema())})

    owner.request_factory = factory
    owner.context.tool_policy = lambda request: {"fixture.read"}
    owner.mark(event, scope=SCOPE, actor_id=ACTOR.key)

    async def run():
        await owner.apply(event, native)
        assert await owner.validate_native(event, native)
        assert [tool.name for tool in original.tools] == [
            "fixture.read",
            "ungranted.write",
        ]
        assert [tool.name for tool in native.func_tool.tools] == ["fixture.read"]
        native.func_tool.tools[0] = copy.copy(native.func_tool.tools[0])
        native.func_tool.tools[0].description = "changed after core"
        assert not await owner.validate_native(event, native)

    asyncio.run(run())
