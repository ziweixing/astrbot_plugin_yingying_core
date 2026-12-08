"""Run installed OneBot method bodies offline; SDK connection remains simulated."""

import ast
import asyncio
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from astrbot_plugin_yingying_core.assembly import account_reader

ROOT = Path(__file__).resolve().parents[4]
DEPLOYED = (
    ROOT / ".astrbot_launcher/instances/909510f0-c51d-433a-8615-8d127ba02133/core"
)


def test_installed_plain_group_send_target_and_failure_semantics():
    """Compose the actual adapter conversion/dispatch bodies with a fake bot API."""
    directory = DEPLOYED / "astrbot/core/platform/sources/aiocqhttp"

    class Plain:
        text = "fixture only"

        def toDict(self):
            return {"type": "text", "data": {"text": self.text}}

    class Platform:
        async def send_by_session(self, session, chain):
            pass

    class MessageType:
        GROUP_MESSAGE = object()

    env = {
        "Plain": Plain,
        "Platform": Platform,
        "MessageType": MessageType,
        "CQHttp": object,
        "MessageSesion": object,
        "MessageChain": object,
        "BaseMessageComponent": object,
        "Event": dict,
    }
    for name in ("At", "File", "Image", "Record", "Video", "Node", "Nodes"):
        env[name] = type(name, (), {})
    tree = ast.parse(
        (directory / "aiocqhttp_message_event.py").read_text(encoding="utf-8")
    )
    cls = next(n for n in tree.body if isinstance(n, ast.ClassDef))
    methods = [
        n
        for n in cls.body
        if isinstance(n, ast.AsyncFunctionDef)
        and n.name
        in {
            "_from_segment_to_dict",
            "_parse_onebot_json",
            "_dispatch_send",
            "send_message",
        }
    ]
    definition = ast.ClassDef(
        name="AiocqhttpMessageEvent",
        bases=[],
        keywords=[],
        body=methods,
        decorator_list=[],
    )
    exec(
        compile(
            ast.fix_missing_locations(ast.Module(body=[definition], type_ignores=[])),
            "installed_event_methods",
            "exec",
        ),
        env,
    )
    tree = ast.parse(
        (directory / "aiocqhttp_platform_adapter.py").read_text(encoding="utf-8")
    )
    cls = next(n for n in tree.body if isinstance(n, ast.ClassDef))
    method = next(
        n
        for n in cls.body
        if isinstance(n, ast.AsyncFunctionDef) and n.name == "send_by_session"
    )
    definition = ast.ClassDef(
        name="AiocqhttpAdapter",
        bases=[ast.Name(id="Platform", ctx=ast.Load())],
        keywords=[],
        body=[method],
        decorator_list=[],
    )
    exec(
        compile(
            ast.fix_missing_locations(ast.Module(body=[definition], type_ignores=[])),
            "installed_adapter_method",
            "exec",
        ),
        env,
    )

    async def run():
        adapter = env["AiocqhttpAdapter"]()
        adapter.bot = SimpleNamespace(
            send_group_msg=AsyncMock(return_value={"message_id": 1})
        )
        session = SimpleNamespace(
            message_type=MessageType.GROUP_MESSAGE, session_id="10001"
        )
        chain = SimpleNamespace(chain=[Plain()])
        assert await adapter.send_by_session(session, chain) is None
        adapter.bot.send_group_msg.assert_awaited_once_with(
            group_id=10001, message=[{"type": "text", "data": {"text": "fixture only"}}]
        )
        adapter.bot.send_group_msg.side_effect = TimeoutError("fixture timeout")
        with pytest.raises(TimeoutError):
            await adapter.send_by_session(session, chain)

    asyncio.run(run())


def test_account_binding_requires_single_reverse_client_and_no_http_fallback():
    adapter_type = type(
        "AiocqhttpAdapter",
        (),
        {
            "__module__": "astrbot.core.platform.sources.aiocqhttp.aiocqhttp_platform_adapter"
        },
    )
    adapter = adapter_type()
    client = SimpleNamespace(
        _wsr_api_clients={"10001": object()},
        _api=SimpleNamespace(_http_api=SimpleNamespace(_api_root=None)),
    )
    adapter.get_client = lambda: client
    assert account_reader(adapter) == "10001"
    client._wsr_api_clients["10002"] = object()
    with pytest.raises(RuntimeError, match="MVP0_ACCOUNT_UNAVAILABLE"):
        account_reader(adapter)
    client._wsr_api_clients = {"*": object()}
    with pytest.raises(RuntimeError, match="MVP0_ACCOUNT_UNAVAILABLE"):
        account_reader(adapter)
    client._wsr_api_clients = {"10001": object()}
    client._api._http_api._api_root = "https://fixture.invalid"
    with pytest.raises(RuntimeError, match="MVP0_HTTP_FALLBACK_UNVERIFIED"):
        account_reader(adapter)
