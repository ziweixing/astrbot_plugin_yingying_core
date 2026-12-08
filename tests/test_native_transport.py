"""Exercise the actual native send method against an offline final-boundary gate."""

import ast
import asyncio
import importlib.util
from contextlib import contextmanager
from contextvars import ContextVar
from pathlib import Path
from types import MethodType, SimpleNamespace

import pytest
from astrbot_plugin_yingying_core.adapters.transport import (
    AstrBotTextTransport,
    SubmissionGuard,
)
from astrbot_plugin_yingying_core.contracts import Actor
from astrbot_plugin_yingying_core.store import StoreError
from test_model_invocation import invocation as invocation
from test_runtime_integration import configured as configured

ROOT = Path(__file__).resolve().parents[4]
SCOPE = "fixture/bot/group/A"


class Session:
    platform_name = "fixture"
    platform_id = "fixture"
    message_type = SimpleNamespace(name="GROUP_MESSAGE", value="group")
    session_id = "A"

    def __str__(self):
        return f"{self.platform_name}:group:{self.session_id}"


class Plain:
    def __init__(self, text):
        self.text = text


def chain(text):
    return SimpleNamespace(chain=[Plain(text)], use_t2i_=False, use_markdown_=False)


@pytest.fixture
def native(monkeypatch):
    name = "astrbot.core.platform.submission_context"
    spec = importlib.util.spec_from_file_location(
        name, ROOT / "AstrBot/AstrBot/astrbot/core/platform/submission_context.py"
    )
    boundary = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(boundary)
    monkeypatch.setitem(__import__("sys").modules, name, boundary)
    reset = []

    @contextmanager
    def bind(guard):
        if boundary.submission_observer.get() is not None:
            raise StoreError("NESTED_SUBMISSION")
        token = boundary.submission_observer.set(guard)
        try:
            yield
        finally:
            boundary.submission_observer.reset(token)
            reset.append(boundary.submission_observer.get())

    calls = []

    async def send(session, body):
        calls.append((str(session), body.chain[0].text))

    platform = SimpleNamespace(
        meta=lambda: SimpleNamespace(id="fixture", name="fixture"),
        account="bot",
        send_by_session=send,
    )

    def context(source):
        tree = ast.parse(source.read_text(encoding="utf-8"))
        cls = next(
            node
            for node in tree.body
            if isinstance(node, ast.ClassDef) and node.name == "Context"
        )
        method = next(
            node
            for node in cls.body
            if isinstance(node, ast.AsyncFunctionDef) and node.name == "send_message"
        )
        env = {
            "MessageSesion": Session,
            "MessageChain": object,
            "MessageType": SimpleNamespace(GROUP_MESSAGE=Session.message_type),
            "current_message_event": ContextVar("event", default=None),
            "streaming_response_event": ContextVar("stream", default=None),
        }
        exec(
            compile(ast.Module(body=[method], type_ignores=[]), str(source), "exec"),
            env,
        )
        result = SimpleNamespace(
            yingying_send_protocol_version=1,
            platform_manager=SimpleNamespace(platform_insts=[platform]),
            get_config=lambda **kwargs: {},
        )
        result.send_message = MethodType(env["send_message"], result)
        return result

    dev = ROOT / "AstrBot/AstrBot/astrbot/core/star/context.py"
    yield SimpleNamespace(
        boundary=boundary,
        bind=bind,
        calls=calls,
        platform=platform,
        context=context,
        dev=dev,
        reset=reset,
    )


def transport(native, context=None, **updates):
    config = {
        "routes": {SCOPE: Session()},
        "account_reader": lambda p: p.account,
        "chain_factory": chain,
        "binder": native.bind,
    }
    config.update(updates)
    return AstrBotTextTransport(context or native.context(native.dev), **config)


@pytest.mark.parametrize("staged", [False, True])
def test_native_context_checks_actual_boundary_and_bool_is_submission(
    native, configured, staged
):
    async def run():
        path = (
            ROOT
            / "盈盈资料库/06_脚本工具/yingying_implementation/framework_patches/staged/astrbot/core/star/context.py"
            if staged
            else native.dev
        )
        sender = transport(native, context=native.context(path))
        runtime = configured.create(transport=sender)
        await runtime.start(deletion_manifest=(), legacy_writers_stopped=True)
        await runtime.accept(
            scope=SCOPE,
            actor=Actor(
                platform_instance="fixture", account_id="member", kind="member"
            ),
            external_id="native-send",
            text="hello",
            directed=True,
        )
        await runtime.run_next()
        result = await runtime.send_next()
        assert result["state"] == "submitted" and native.calls == [
            ("fixture:group:A", "fixture reply")
        ]
        assert native.boundary.submission_observer.get() is None and native.reset == [
            None
        ]
        assert (
            runtime.repository.connection.execute(
                "SELECT state FROM yy_speeches"
            ).fetchone()[0]
            == "submitted"
        )
        await runtime.close()

    asyncio.run(run())


def test_identity_body_and_fence_fail_before_adapter_calls(native):
    async def run():
        sender = transport(native)
        claim = {"scope": SCOPE, "text": "registered"}
        native.platform.account = "other"
        with pytest.raises(StoreError, match="ACCOUNT_CHANGED"):
            await sender.send(claim, lambda: None)
        native.platform.account = "bot"
        bad = transport(native, chain_factory=lambda text: chain(text + " altered"))
        with pytest.raises(StoreError, match="INVALID_SEND_BODY"):
            await bad.send(claim, lambda: None)

        def stale():
            raise StoreError("STALE_EXECUTOR")

        with pytest.raises(StoreError, match="STALE_EXECUTOR"):
            await sender.send(claim, stale)
        assert not native.calls and native.boundary.submission_observer.get() is None
        target = Session()
        target.session_id = "B"
        with pytest.raises(StoreError, match="SCOPE_DENIED"):
            transport(native, routes={SCOPE: target})

    asyncio.run(run())


def test_copied_task_and_repeated_submission_cannot_borrow_guard(native):
    async def run():
        ctx = native.context(native.dev)
        target = Session()
        body = chain("registered")
        guard = SubmissionGuard(
            {"scope": SCOPE, "text": "registered"},
            target,
            lambda p: p.account,
            lambda: None,
        )
        with native.bind(guard):
            with pytest.raises(StoreError, match="STALE_EXECUTOR"):
                await asyncio.create_task(ctx.send_message(target, body))
            assert not native.calls
            assert await ctx.send_message(target, body) is True
            with pytest.raises(StoreError, match="STALE_EXECUTOR"):
                await ctx.send_message(target, body)
        assert len(native.calls) == 1 and native.reset == [None]

    asyncio.run(run())


def test_cancel_and_post_submit_failure_release_boundary_scope(native):
    async def run():
        sender = transport(native)
        entered = asyncio.Event()

        async def waiting(session, body):
            entered.set()
            await asyncio.Event().wait()

        native.platform.send_by_session = waiting
        pending = asyncio.create_task(
            sender.send({"scope": SCOPE, "text": "registered"}, lambda: None)
        )
        await entered.wait()
        pending.cancel()
        with pytest.raises(asyncio.CancelledError):
            await pending
        assert native.reset == [None]

        async def failed(session, body):
            native.calls.append((str(session), "possibly submitted"))
            raise ConnectionError("fixture lost response")

        native.platform.send_by_session = failed
        with pytest.raises(ConnectionError):
            await sender.send({"scope": SCOPE, "text": "registered"}, lambda: None)
        assert native.boundary.submission_observer.get() is None and native.reset == [
            None,
            None,
        ]

    asyncio.run(run())
