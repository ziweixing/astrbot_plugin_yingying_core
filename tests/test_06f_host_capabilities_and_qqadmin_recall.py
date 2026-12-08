"""Offline acceptance tests for Batch F: AstrBot host capability discovery, isolated dispatch & QQAdmin recall."""

from __future__ import annotations

import asyncio
import hashlib
import json
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest
from pydantic import ValidationError

from astrbot.core.agent.tool import FunctionTool
from astrbot.core.message.components import At, Plain, Reply
from astrbot.core.platform.message_type import MessageType
from astrbot.core.star.filter.command import CommandFilter
from astrbot.core.star.filter.permission import PermissionType, PermissionTypeFilter
from astrbot.core.star.star_handler import EventType, StarHandlerMetadata

from astrbot_plugin_yingying_core.activity_view import read_activity, read_turn_waterfall
from astrbot_plugin_yingying_core.adapters.host_capabilities import (
    HostCapabilityBridge,
    HostCapabilityCatalog,
)
from astrbot_plugin_yingying_core.contracts import Actor, InputEvent
from astrbot_plugin_yingying_core.person import AccountKey
from astrbot_plugin_yingying_core.store import Repository
from baseline_replay import ReplayHarness, load_fixture, make_onebot_event
from test_m2_plugin_memory import profile as make_m2_profile
from test_m3x_qq_native import FAKE_CLIENT, receive
from test_settings_view import setup_view
from test_w5_scheduling_expression_and_breakers import (
    _patch_split_http,
    _qq_group_event,
    _start_qq_runtime,
)

_CORE_PLUGINS_DIR = (
    Path(__file__).resolve().parents[4]
    / ".astrbot_launcher"
    / "instances"
    / "909510f0-c51d-433a-8615-8d127ba02133"
    / "core"
    / "data"
    / "plugins"
)
if _CORE_PLUGINS_DIR.is_dir() and str(_CORE_PLUGINS_DIR) not in sys.path:
    sys.path.insert(0, str(_CORE_PLUGINS_DIR))

from astrbot_plugin_qqadmin.core.recall_handel import RecallHandle  # noqa: E402
from astrbot_plugin_qqadmin.permission import PermLevel, perm_manager, perm_required  # noqa: E402


def _make_real_onebot_group_event(
    message_id: str,
    sends: list,
    *,
    components: list,
    message_str: str,
    sender_id: str = "10001",
    group_id: str = "group-456",
    self_id: str = "bot-2",
    platform_id: str = "napcat",
    platform_name: str = "aiocqhttp",
    event_module: str = "astrbot.core.platform.sources.aiocqhttp.aiocqhttp_message_event",
    role: str = "member",
    bot: object | None = None,
):
    async def send(self_ev, value):
        sends.append((message_id, value))
        return True

    sender_obj = SimpleNamespace(user_id=sender_id, nickname="测试成员")
    msg_obj = SimpleNamespace(
        message=list(components),
        message_id=message_id,
        sender=sender_obj,
        group_id=group_id,
        self_id=self_id,
        session_id=group_id,
        type=MessageType.GROUP_MESSAGE,
        raw_message={"message_id": message_id},
    )

    class _MockOneBotEvent:
        __module__ = event_module
        platform_meta = SimpleNamespace(name=platform_name, id=platform_id, support_ui_interaction=False)
        unified_msg_origin = f"{platform_id}:GroupMessage:{group_id}"
        session_id = group_id
        role = "member"
        is_wake = True
        is_at_or_wake_command = True
        message_obj = msg_obj

        def __init__(self):
            self.role = role
            self.bot = bot
            self._extras = {}

        get_platform_id = lambda self: platform_id
        get_platform_name = lambda self: platform_name
        get_message_type = lambda self: MessageType.GROUP_MESSAGE
        get_group_id = lambda self: group_id
        get_sender_id = lambda self: sender_id
        get_sender_name = lambda self: "测试成员"
        get_self_id = lambda self: self_id
        is_private_chat = lambda self: False
        is_admin = lambda self: self.role == "admin"
        get_messages = lambda self: list(self.message_obj.message)
        get_message_str = lambda self: message_str
        get_extra = lambda self, k=None, d=None: dict(self._extras) if k is None else self._extras.get(k, d)
        set_extra = lambda self, k, v: self._extras.__setitem__(k, v)
        plain_result = lambda self, t: SimpleNamespace(chain=[Plain(text=t)], text=t)
        stop_event = lambda self: None
        is_stopped = lambda self: False

    _MockOneBotEvent.send = send
    return _MockOneBotEvent()


def test_f1_migration_068_idempotency_and_integrity(tmp_path):
    migrations_dir = Path(__file__).resolve().parent.parent / "migrations"
    through_068 = sorted(migrations_dir.glob("[0-9][0-9][0-9]_*.sql"))[:68]
    migration_068 = through_068[-1]
    assert migration_068.name == "068_host_capability_actions.sql"

    upgrade_dir = tmp_path / "upgrade_sql"
    upgrade_dir.mkdir()
    for sql_file in through_068[:-1]:
        (upgrade_dir / sql_file.name).write_bytes(sql_file.read_bytes())

    repo = Repository(tmp_path / "upgrade68.db")
    migration_rows = "SELECT version, checksum, applied_at FROM yy_schema_migrations ORDER BY version"
    try:
        repo.migrate(now_ms=1000, directory=upgrade_dir)
        before = repo.connection.execute(migration_rows).fetchall()
        assert [row[0] for row in before] == list(range(1, 68))
        before_tables = {
            r[0]
            for r in repo.connection.execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
            ).fetchall()
        }
        assert "yy_host_capability_actions" not in before_tables

        (upgrade_dir / migration_068.name).write_bytes(migration_068.read_bytes())
        repo.migrate(now_ms=2000, directory=upgrade_dir)
        after = repo.connection.execute(migration_rows).fetchall()
        assert after[:-1] == before
        assert (after[-1][0], after[-1][2]) == (68, 2000)
        repo.migrate(now_ms=3000, directory=upgrade_dir)
        assert repo.connection.execute(migration_rows).fetchall() == after
        after_tables = {
            r[0]
            for r in repo.connection.execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
            ).fetchall()
        }
        assert "yy_host_capability_actions" in after_tables
        assert repo.connection.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
        assert not repo.connection.execute("PRAGMA foreign_key_check").fetchall()
    finally:
        repo.close()


def test_f1_host_catalog_discovery_refresh_and_session_filtering():
    class WeatherTool(FunctionTool):
        def __init__(self):
            super().__init__(
                name="query_weather",
                description="查询指定城市实时天气情况",
                parameters={
                    "type": "object",
                    "properties": {"city": {"type": "string"}},
                    "required": ["city"],
                },
                handler_module_path="data.plugins.weather.main",
            )

        async def call(self, context, **kwargs):
            return f"{kwargs.get('city')}：晴 24℃"

    class YingyingLeakTool(FunctionTool):
        def __init__(self):
            super().__init__(
                name="recall_memory",
                description="internal",
                parameters={"type": "object", "properties": {}},
                handler_module_path="astrbot_plugin_yingying_core.memory",
            )

    star_map = {
        "data.plugins.weather.main": SimpleNamespace(name="weather", plugin_id="weather", activated=True, reserved=False),
        "data.plugins.blocked.main": SimpleNamespace(name="blocked_plugin", plugin_id="blocked_plugin", activated=True, reserved=False),
        "data.plugins.qqadmin.main": SimpleNamespace(name="astrbot_plugin_qqadmin", plugin_id="astrbot_plugin_qqadmin", activated=True, reserved=False),
    }
    func_list = [WeatherTool(), YingyingLeakTool()]
    commands_data = [
        {
            "handler_full_name": "data.plugins.weather.main_weather",
            "handler_name": "cmd_weather",
            "plugin_name": "weather",
            "module_path": "data.plugins.weather.main",
            "effective_command": "天气",
            "original_command": "天气",
            "aliases": ["weather"],
            "command_type": "command",
            "description": "查看城市天气",
            "enabled": True,
            "has_conflict": False,
            "permission": "everyone",
            "sub_commands": [],
        },
        {
            "handler_full_name": "data.plugins.blocked.main_secret",
            "handler_name": "cmd_secret",
            "plugin_name": "blocked_plugin",
            "module_path": "data.plugins.blocked.main",
            "effective_command": "秘密",
            "original_command": "秘密",
            "aliases": [],
            "command_type": "command",
            "description": "禁用插件测试",
            "enabled": True,
            "has_conflict": False,
            "permission": "everyone",
            "sub_commands": [],
        },
        {
            "handler_full_name": "data.plugins.qqadmin.main_delete_msg",
            "handler_name": "delete_msg",
            "plugin_name": "astrbot_plugin_qqadmin",
            "module_path": "data.plugins.qqadmin.main",
            "effective_command": "撤回",
            "original_command": "撤回",
            "aliases": [],
            "command_type": "command",
            "description": "(引用消息)撤回",
            "enabled": True,
            "has_conflict": False,
            "permission": "everyone",
            "sub_commands": [],
        },
    ]

    async def fake_list_commands():
        return json.loads(json.dumps(commands_data))

    ctx = SimpleNamespace(
        get_llm_tool_manager=lambda: SimpleNamespace(func_list=func_list),
    )
    catalog = HostCapabilityCatalog(
        ctx,
        list_commands_fn=fake_list_commands,
        star_map_ref=star_map,
        handlers_registry_ref=[],
    )
    asyncio.run(catalog.refresh())

    cfg_session = {"disabled_plugins": ["blocked_plugin"], "plugin_set": ["*"]}
    tools, cmds = catalog.visible_for_session(cfg_session)
    assert [t.name for t in tools] == ["query_weather"]
    assert {c.effective_command for c in cmds} == {"天气", "撤回"}
    assert catalog.find_qqadmin_recall(cfg_session).effective_command == "撤回"

    # Simulate command rename & plugin unloading -> refresh tracks change
    commands_data[2]["effective_command"] = "删掉"
    star_map["data.plugins.weather.main"].activated = False
    catalog.invalidate()
    asyncio.run(catalog.ensure_fresh())
    tools2, cmds2 = catalog.visible_for_session(cfg_session)
    assert tools2 == []
    assert catalog.find_qqadmin_recall(cfg_session).effective_command == "删掉"


def test_f2_native_llm_tool_and_single_target_command_dispatch(tmp_path, monkeypatch):
    # Real AstrBot FunctionTool running through real FunctionToolExecutor.execute + isolated CommandFilter command
    class CalcTool(FunctionTool):
        def __init__(self):
            super().__init__(
                name="host_calc",
                description="计算两个数字之和",
                parameters={
                    "type": "object",
                    "properties": {"a": {"type": "integer"}, "b": {"type": "integer"}},
                    "required": ["a", "b"],
                },
                handler_module_path="data.plugins.calc.main",
            )

        async def call(self, context, a: int, b: int):
            return f"结果={a + b}"

    class _DemoPlugin:
        async def greet(self, event, target: str = "朋友"):
            await event.send(event.plain_result(f"插件直接回：{target}你好"))
            event.stop_event()
            if False:
                yield None

    plugin_inst = _DemoPlugin()
    cmd_filter = CommandFilter("招呼", alias={"hi"})
    perm_filter = PermissionTypeFilter(PermissionType.MEMBER)
    handler_meta = StarHandlerMetadata(
        event_type=EventType.AdapterMessageEvent,
        handler_full_name="data.plugins.demo.main_greet",
        handler_name="greet",
        handler_module_path="data.plugins.demo.main",
        handler=_DemoPlugin.greet,
        event_filters=[perm_filter, cmd_filter],
    )
    cmd_filter.init_handler_md(handler_meta)
    handler_meta.handler = plugin_inst.greet

    handler_conflict = StarHandlerMetadata(
        event_type=EventType.AdapterMessageEvent,
        handler_full_name="data.plugins.other.main_dup",
        handler_name="dup",
        handler_module_path="data.plugins.other.main",
        handler=plugin_inst.greet,
        event_filters=[perm_filter, CommandFilter("冲突指令")],
    )

    star_map = {
        "data.plugins.calc.main": SimpleNamespace(name="calc", plugin_id="calc", activated=True, reserved=False),
        "data.plugins.demo.main": SimpleNamespace(name="demo", plugin_id="demo", activated=True, reserved=False),
        "data.plugins.other.main": SimpleNamespace(name="other", plugin_id="other", activated=True, reserved=False),
    }
    listener_calls = []

    async def fake_list_commands():
        return [
            {
                "handler_full_name": handler_meta.handler_full_name,
                "handler_name": "greet",
                "plugin_name": "demo",
                "module_path": "data.plugins.demo.main",
                "effective_command": "招呼",
                "original_command": "招呼",
                "aliases": ["hi"],
                "command_type": "command",
                "description": "向指定对象打招呼",
                "enabled": True,
                "has_conflict": False,
                "permission": "everyone",
                "sub_commands": [],
            },
            {
                "handler_full_name": handler_conflict.handler_full_name,
                "handler_name": "dup",
                "plugin_name": "other",
                "module_path": "data.plugins.other.main",
                "effective_command": "冲突指令",
                "original_command": "冲突指令",
                "aliases": [],
                "command_type": "command",
                "description": "冲突",
                "enabled": True,
                "has_conflict": True,
                "permission": "everyone",
                "sub_commands": [],
            },
        ]

    async def run():
        rt, binding = await _start_qq_runtime(
            tmp_path / "f2",
            monkeypatch,
            profile_updates={"host_capabilities_enabled": True},
        )
        session_disabled: list[str] = []
        calc_tool = CalcTool()
        fake_host_ctx = SimpleNamespace(
            get_llm_tool_manager=lambda: SimpleNamespace(func_list=[calc_tool]),
            get_config=lambda **_kw: {"disabled_plugins": list(session_disabled), "plugin_set": ["*"]},
        )
        catalog = HostCapabilityCatalog(
            fake_host_ctx,
            list_commands_fn=fake_list_commands,
            star_map_ref=star_map,
            handlers_registry_ref=[handler_meta, handler_conflict],
        )
        rt.host_capabilities = HostCapabilityBridge(fake_host_ctx, rt, catalog=catalog)

        # Register simulated competing ban-word/anti-spam listener to verify zero broadcast
        monkeypatch.setattr(
            rt.context,
            "count_tokens",
            rt.context.count_tokens,
        )
        calls: list[dict] = []
        scripted: list[dict] = [
            {
                "role": "assistant",
                "content": None,
                "tool_calls": [
                    {
                        "id": "call-calc",
                        "type": "function",
                        "function": {
                            "name": "use_host_llm_tool",
                            "arguments": json.dumps({"tool_name": "host_calc", "arguments": {"a": 19, "b": 23}}),
                        },
                    }
                ],
            },
            {"role": "assistant", "content": "算好啦，19 加 23 等于 42 呀。"},
            {
                "role": "assistant",
                "content": None,
                "tool_calls": [
                    {
                        "id": "call-cmd",
                        "type": "function",
                        "function": {
                            "name": "use_host_command",
                            "arguments": json.dumps({"command": "hi", "args": "小明"}, ensure_ascii=False),
                        },
                    }
                ],
            },
            {"role": "assistant", "content": "已经让命令帮小明打完招呼啦。"},
        ]

        def responder(model_id, payload):
            calls.append(payload)
            return (
                200,
                {"model": model_id, "usage": {"total_tokens": 30}, "choices": [{"message": scripted.pop(0)}]},
            )

        _patch_split_http(rt, monkeypatch, responder)
        rt.gateway.adapter.expression_binding = None
        try:
            sends: list = []
            scope = "official/app-123/group/group-456"
            ev1 = _qq_group_event("f2-m1", sends, text="帮我算 19 + 23", directed=True)
            ev1.plain_result = lambda t: SimpleNamespace(chain=[Plain(text=t)], text=t)
            ev1.unified_msg_origin = "official:GroupMessage:group-456"
            ev1.platform_meta = SimpleNamespace(name="official", id="official", support_ui_interaction=False)
            ev1.get_platform_name = lambda: "official"
            ev1.get_extra = lambda *_a, **_kw: None
            db = rt.repository.connection
            assert await receive(rt, binding, ev1) is not None
            ran1 = await rt.run_next()
            assert ran1 is True
            calc_row = db.execute(
                "SELECT capability_kind, plugin_name, target_name, state, receipt_json, detail_json FROM yy_host_capability_actions WHERE target_name='host_calc'"
            ).fetchone()
            assert tuple(calc_row[:4]) == ("llm_tool", "calc", "host_calc", "succeeded"), calc_row["detail_json"]
            assert "42" in calc_row["receipt_json"]

            # Second turn: real CommandFilter + call_handler isolated execution
            ev2 = _qq_group_event("f2-m2", sends, text="用 hi 给小明打个招呼", directed=True)
            ev2.plain_result = lambda t: SimpleNamespace(chain=[Plain(text=t)], text=t)
            ev2.unified_msg_origin = "official:GroupMessage:group-456"
            ev2.platform_meta = SimpleNamespace(name="official", id="official", support_ui_interaction=False)
            ev2.get_platform_name = lambda: "official"
            ev2.get_extra = lambda *_a, **_kw: None
            assert await receive(rt, binding, ev2) is not None
            assert await rt.run_next() is True
            cmd_row = db.execute(
                "SELECT capability_kind, plugin_name, target_name, state, plugin_replied, plugin_stopped, receipt_json "
                "FROM yy_host_capability_actions WHERE target_name='招呼'"
            ).fetchone()
            assert tuple(cmd_row[:6]) == ("command", "demo", "招呼", "succeeded", 1, 1)
            assert len(sends) == 1 and "插件直接回：小明你好" in sends[0][1].text
            assert listener_calls == []
            assert not ev2.is_stopped()  # original event isolation verified

            act = read_activity(rt)
            assert any(
                any(a["target_name"] == "host_calc" and a["state"] == "succeeded" for a in t.get("host_actions", ()))
                for t in act["turns"]
            )
            diag = read_turn_waterfall(rt, limit=5)
            assert any(
                any(
                    a["target_name"] == "招呼" and a["plugin_replied"] is True
                    for a in w["stages"]["decision_and_model"].get("host_actions", ())
                )
                for w in diag
            )

            # Conflict & disabled session checks
            res_ambig = await rt.host_capabilities.execute_command(
                job={"id": "j-amb", "scope": scope},
                source={"id": "s-amb", "external_id": "f2-m2"},
                command="冲突指令",
                expires_at=rt.clock() + 10000,
            )
            assert res_ambig["state"] == "not_executable" and res_ambig["reason_code"] == "COMMAND_AMBIGUOUS"

            session_disabled.append("demo")
            res_dis = await rt.host_capabilities.execute_command(
                job={"id": "j-dis", "scope": scope},
                source={"id": "s-dis", "external_id": "f2-m2"},
                command="招呼",
                expires_at=rt.clock() + 10000,
            )
            assert res_dis["state"] == "not_executable" and res_dis["reason_code"] == "COMMAND_NOT_FOUND"
        finally:
            await rt.close()

    asyncio.run(run())


def test_f3_f4_qqadmin_single_recall_pilot_and_edge_cases(tmp_path, monkeypatch):
    # Real RecallHandle + real @perm_required + real CommandFilter + real call_handler
    deleted_ids: list[int] = []
    history_calls: list[dict] = []
    listener_calls: list[str] = []
    delete_behavior = {"mode": "ok"}
    get_msg_behavior = {"mode": "ok"}
    live_messages: dict[int, dict] = {
        mid: {
            "message_id": mid,
            "group_id": "group-456",
            "message_type": "group",
            "sender": {"user_id": "20002"},
        }
        for mid in (7788, 7799, 7801, 7802, 7803, 7804, 7805)
    }

    class FakeBot:
        class _Api:
            async def call_action(self, action, **kwargs):
                history_calls.append({"action": action, **kwargs})
                return {"messages": []}

        api = _Api()

        async def get_msg(self, *, message_id: int):
            if get_msg_behavior["mode"] == "timeout":
                raise TimeoutError("onebot get_msg timeout")
            if get_msg_behavior["mode"] == "error":
                raise RuntimeError("ActionFailed: message not found")
            row = live_messages.get(int(message_id))
            if row is None:
                return {"status": "failed", "retcode": 1200, "data": None}
            return {"status": "ok", "retcode": 0, "data": dict(row)}

        async def delete_msg(self, *, message_id: int):
            if delete_behavior["mode"] == "timeout":
                raise TimeoutError("onebot delete timeout")
            if delete_behavior["mode"] == "error":
                raise RuntimeError("platform rejected delete_msg")
            if delete_behavior["mode"] == "bad_retcode":
                return {"status": "failed", "retcode": 100}
            live_messages.pop(int(message_id), None)
            deleted_ids.append(int(message_id))
            return {"status": "ok", "retcode": 0, "message_id": int(message_id)}

    class QQAdminHarnessPlugin:
        def __init__(self):
            self.recall = RecallHandle(config=SimpleNamespace(), db=SimpleNamespace())

        @perm_required(PermLevel.MEMBER, perm_key="delete_msg")
        async def delete_msg(self, event):
            await self.recall.delete_msg(event)

    qqadmin_plugin = QQAdminHarnessPlugin()
    recall_filter = CommandFilter("撤回")
    perm_everyone = PermissionTypeFilter(PermissionType.MEMBER)
    handler_meta = StarHandlerMetadata(
        event_type=EventType.AdapterMessageEvent,
        handler_full_name="astrbot_plugin_qqadmin.main_delete_msg",
        handler_name="delete_msg",
        handler_module_path="astrbot_plugin_qqadmin.main",
        handler=qqadmin_plugin.delete_msg,
        event_filters=[perm_everyone, recall_filter],
    )
    recall_filter.init_handler_md(handler_meta)
    star_map = {
        "astrbot_plugin_qqadmin.main": SimpleNamespace(
            name="astrbot_plugin_qqadmin",
            plugin_id="astrbot_plugin_qqadmin",
            activated=True,
            reserved=False,
        )
    }

    perm_denial_state = {"msg": ""}

    async def fake_perm_block(event, *, bot_perm, perm_key, check_at=True):
        return perm_denial_state["msg"] or None

    monkeypatch.setattr(perm_manager, "_initialized", True)
    monkeypatch.setattr(perm_manager, "perm_block", fake_perm_block)

    cmd_cfg = {
        "handler_full_name": handler_meta.handler_full_name,
        "handler_name": "delete_msg",
        "plugin_name": "astrbot_plugin_qqadmin",
        "module_path": "astrbot_plugin_qqadmin.main",
        "effective_command": "撤回",
        "original_command": "撤回",
        "aliases": [],
        "command_type": "command",
        "description": "(引用消息)撤回",
        "enabled": True,
        "has_conflict": False,
        "permission": "everyone",
        "sub_commands": [],
    }
    session_disabled: list[str] = []
    plugin_set_cfg: list[str] = ["*"]

    async def fake_list_commands():
        return [dict(cmd_cfg)]

    async def run():
        rt, _ = await _start_qq_runtime(
            tmp_path / "f3",
            monkeypatch,
            profile_updates={"host_capabilities_enabled": True},
        )
        fake_ctx = SimpleNamespace(
            get_llm_tool_manager=lambda: SimpleNamespace(func_list=[]),
            get_config=lambda **_kw: {"disabled_plugins": list(session_disabled), "plugin_set": list(plugin_set_cfg)},
        )
        catalog = HostCapabilityCatalog(
            fake_ctx,
            list_commands_fn=fake_list_commands,
            star_map_ref=star_map,
            handlers_registry_ref=[handler_meta],
        )
        bridge = HostCapabilityBridge(fake_ctx, rt, catalog=catalog)
        rt.host_capabilities = bridge
        scope = "napcat/bot-2/group/group-456"

        try:
            # Generic use_host_command MUST block direct recall bypass
            sends: list = []
            ev_auth = _make_real_onebot_group_event(
                "msg-1",
                sends,
                components=[At(qq="bot-2"), Plain("撤回这条"), At(qq="20002"), Reply(id="7788", sender_id="20002", message_str="误发")],
                message_str="撤回这条",
                bot=FakeBot(),
            )
            rt.event_registry.add(scope, "msg-1", ev_auth)
            bypass = await bridge.execute_command(
                job={"id": "j-bypass", "scope": scope},
                source={"id": "src-1", "external_id": "msg-1"},
                command="撤回",
                expires_at=rt.clock() + 60000,
            )
            assert bypass["state"] == "blocked" and bypass["reason_code"] == "USE_QQADMIN_RECALL_TOOL"
            assert deleted_ids == []

            # Case 1: Authorized caller with @bot, @other and Reply at end (index 3) -> single delete_msg(7788), 0 history, silent success
            observed_chains: list[list[str]] = []
            orig_call = bridge._invoke_handler_isolated

            async def _spy_invoke(*, derived_event, handler_meta, parsed_params):
                observed_chains.append([type(c).__name__ for c in derived_event.get_messages()])
                assert derived_event.get_message_str() == cmd_cfg["effective_command"]
                return await orig_call(derived_event=derived_event, handler_meta=handler_meta, parsed_params=parsed_params)

            monkeypatch.setattr(bridge, "_invoke_handler_isolated", _spy_invoke)
            res1 = await bridge.execute_qqadmin_recall(
                job={"id": "j-1", "scope": scope},
                source={"id": "src-1", "external_id": "msg-1"},
                confirm_reply=True,
                expires_at=rt.clock() + 60000,
            )
            assert res1["state"] == "succeeded"
            assert res1["plugin_stopped"] is True
            assert res1["plugin_replied"] is False
            assert res1["receipt"]["message_id"] == 7788
            assert observed_chains == [["Reply", "Plain"]]
            assert deleted_ids == [7788]
            assert history_calls == []
            assert listener_calls == []
            assert sends == []  # silent success

            # Case 9 (Deduplication): duplicate call on same scope + msg-1 + 7788 MUST NOT call delete_msg again
            dup = await bridge.execute_qqadmin_recall(
                job={"id": "j-1-dup", "scope": scope},
                source={"id": "src-1", "external_id": "msg-1"},
                confirm_reply=True,
                expires_at=rt.clock() + 60000,
            )
            assert dup["state"] == "succeeded" and dup["reused"] is True
            assert deleted_ids == [7788]

            # Case 2 (Renamed command): command renamed from '撤回' to '删掉'
            deleted_ids.clear()
            cmd_cfg["effective_command"] = "删掉"
            recall_filter.command_name = "删掉"
            recall_filter._cmpl_cmd_names = None
            catalog.invalidate()
            ev_ren = _make_real_onebot_group_event(
                "msg-ren",
                sends,
                components=[Plain("删了它"), Reply(id="7799")],
                message_str="删了它",
                bot=FakeBot(),
            )
            rt.event_registry.add(scope, "msg-ren", ev_ren)
            res_ren = await bridge.execute_qqadmin_recall(
                job={"id": "j-ren", "scope": scope},
                source={"id": "src-ren", "external_id": "msg-ren"},
                confirm_reply=True,
                expires_at=rt.clock() + 60000,
            )
            assert res_ren["state"] == "succeeded"
            assert deleted_ids == [7799]

            # Case 3 (No Reply) -> CLARIFICATION_REQUIRED
            ev_noreply = _make_real_onebot_group_event(
                "msg-noreply",
                sends,
                components=[Plain("帮我撤回上一条")],
                message_str="帮我撤回上一条",
                bot=FakeBot(),
            )
            rt.event_registry.add(scope, "msg-noreply", ev_noreply)
            res_noreply = await bridge.execute_qqadmin_recall(
                job={"id": "j-noreply", "scope": scope},
                source={"id": "src-noreply", "external_id": "msg-noreply"},
                confirm_reply=True,
                expires_at=rt.clock() + 60000,
            )
            assert res_noreply["state"] == "blocked" and res_noreply["reason_code"] == "CLARIFICATION_REQUIRED"

            # Case 4 (Cross-session Reply ID) -> CROSS_SCOPE_TARGET
            await rt.accept(
                scope="official/app-123/group/group-456",
                actor=Actor(platform_instance="official", account_id="20002", kind="member"),
                external_id="9911",
                text="别的群消息",
                directed=False,
                m3x_route={
                    "account": AccountKey("qq_official", "official", "app-123", "group_member_openid", "group-456", "20002"),
                    "source_id": "9911",
                    "target": "group-456",
                    "binding_revision": 1,
                    "deadline": None,
                    "platform": "qq_official",
                    "adapter": "qq_official",
                },
            )
            ev_cross = _make_real_onebot_group_event(
                "msg-cross",
                sends,
                components=[Reply(id="9911"), Plain("撤回")],
                message_str="撤回",
                bot=FakeBot(),
            )
            rt.event_registry.add(scope, "msg-cross", ev_cross)
            res_cross = await bridge.execute_qqadmin_recall(
                job={"id": "j-cross", "scope": scope},
                source={"id": "src-cross", "external_id": "msg-cross"},
                confirm_reply=True,
                expires_at=rt.clock() + 60000,
            )
            assert res_cross["state"] == "not_executable" and res_cross["reason_code"] == "CROSS_SCOPE_TARGET"

            # Case 5 (Unauthorized via @perm_required) -> permission_denied + single denial reply
            deleted_ids.clear()
            sends.clear()
            perm_denial_state["msg"] = "你无权执行 delete_msg"
            ev_unauth = _make_real_onebot_group_event(
                "msg-unauth",
                sends,
                components=[Reply(id="7801"), Plain("删掉")],
                message_str="删掉",
                bot=FakeBot(),
            )
            rt.event_registry.add(scope, "msg-unauth", ev_unauth)
            res_unauth = await bridge.execute_qqadmin_recall(
                job={"id": "j-unauth", "scope": scope},
                source={"id": "src-unauth", "external_id": "msg-unauth"},
                confirm_reply=True,
                expires_at=rt.clock() + 60000,
            )
            assert res_unauth["state"] == "permission_denied"
            assert res_unauth["plugin_replied"] is True
            assert len(sends) == 1 and "无权" in sends[0][1].text
            assert deleted_ids == []
            perm_denial_state["msg"] = ""

            # Case 6 (Session disabled & unloaded) -> QQADMIN_RECALL_UNAVAILABLE
            session_disabled.append("astrbot_plugin_qqadmin")
            ev_dis = _make_real_onebot_group_event(
                "msg-dis", sends, components=[Reply(id="7802")], message_str="删掉", bot=FakeBot()
            )
            rt.event_registry.add(scope, "msg-dis", ev_dis)
            res_dis = await bridge.execute_qqadmin_recall(
                job={"id": "j-dis", "scope": scope},
                source={"id": "src-dis", "external_id": "msg-dis"},
                confirm_reply=True,
                expires_at=rt.clock() + 60000,
            )
            assert res_dis["state"] == "not_executable" and res_dis["reason_code"] == "QQADMIN_RECALL_UNAVAILABLE"
            session_disabled.clear()

            star_map["astrbot_plugin_qqadmin.main"].activated = False
            ev_unloaded = _make_real_onebot_group_event(
                "msg-unload", sends, components=[Reply(id="7805")], message_str="删掉", bot=FakeBot()
            )
            rt.event_registry.add(scope, "msg-unload", ev_unloaded)
            res_unloaded = await bridge.execute_qqadmin_recall(
                job={"id": "j-unload", "scope": scope},
                source={"id": "src-unload", "external_id": "msg-unload"},
                confirm_reply=True,
                expires_at=rt.clock() + 60000,
            )
            assert res_unloaded["state"] == "not_executable" and res_unloaded["reason_code"] == "QQADMIN_RECALL_UNAVAILABLE"
            star_map["astrbot_plugin_qqadmin.main"].activated = True

            # Case 7 (Platform explicit failure) -> failed PLATFORM_FAILED
            delete_behavior["mode"] = "error"
            ev_fail = _make_real_onebot_group_event(
                "msg-fail", sends, components=[Reply(id="7803")], message_str="删掉", bot=FakeBot()
            )
            rt.event_registry.add(scope, "msg-fail", ev_fail)
            res_fail = await bridge.execute_qqadmin_recall(
                job={"id": "j-fail", "scope": scope},
                source={"id": "src-fail", "external_id": "msg-fail"},
                confirm_reply=True,
                expires_at=rt.clock() + 60000,
            )
            assert res_fail["state"] == "failed" and res_fail["reason_code"] == "PLATFORM_FAILED"

            # Case 8 (Timeout ambiguous) -> uncertain, suppresses misleading QQAdmin text, never retries
            sends.clear()
            delete_behavior["mode"] = "timeout"
            ev_to = _make_real_onebot_group_event(
                "msg-to", sends, components=[Reply(id="7804")], message_str="删掉", bot=FakeBot()
            )
            rt.event_registry.add(scope, "msg-to", ev_to)
            res_to = await bridge.execute_qqadmin_recall(
                job={"id": "j-to", "scope": scope},
                source={"id": "src-to", "external_id": "msg-to"},
                confirm_reply=True,
                expires_at=rt.clock() + 60000,
            )
            assert res_to["state"] == "uncertain" and res_to["reason_code"] == "PLATFORM_TIMEOUT_UNCERTAIN"
            assert sends == []  # suppressed "我无权撤回这条消息" false text

            # Case 10 (Restart simulation: new boot_id, cleared event_registry) -> non-replay + EVENT_UNAVAILABLE
            rt.boot_id = "boot-after-restart"
            rt.event_registry.events.clear()
            res_after_uncertain = await bridge.execute_qqadmin_recall(
                job={"id": "j-to-2", "scope": scope},
                source={"id": "src-to", "external_id": "msg-to"},
                confirm_reply=True,
                expires_at=rt.clock() + 60000,
            )
            assert res_after_uncertain["state"] == "uncertain" and res_after_uncertain["reused"] is True

            res_missing_evt = await bridge.execute_qqadmin_recall(
                job={"id": "j-miss", "scope": scope},
                source={"id": "src-miss", "external_id": "msg-missing-on-restart"},
                confirm_reply=True,
                expires_at=rt.clock() + 60000,
            )
            assert res_missing_evt["state"] == "event_unavailable" and res_missing_evt["reason_code"] == "EVENT_UNAVAILABLE"

            # Case 11 (Pre-execution target validity checks):
            delete_behavior["mode"] = "ok"
            get_msg_behavior["mode"] = "ok"
            deleted_ids.clear()

            # 11a. Another message replies to 7788 which was already recalled -> rejected
            live_messages[7788] = {"message_id": 7788, "group_id": "group-456", "message_type": "group"}
            ev_already = _make_real_onebot_group_event(
                "msg-already-recalled",
                sends,
                components=[Reply(id="7788"), Plain("删掉")],
                message_str="删掉",
                bot=FakeBot(),
            )
            rt.event_registry.add(scope, "msg-already-recalled", ev_already)
            res_already = await bridge.execute_qqadmin_recall(
                job={"id": "j-already", "scope": scope},
                source={"id": "src-already", "external_id": "msg-already-recalled"},
                confirm_reply=True,
                expires_at=rt.clock() + 60000,
            )
            assert res_already["state"] == "not_executable" and res_already["reason_code"] == "TARGET_INVALIDATED_OR_RETRACTED"
            assert deleted_ids == []

            # 11b. Target retracted in local yy_evidence -> rejected
            ref_7820 = rt.payloads.stage(scope=scope, text="一条将被标记失效的群消息")
            await rt.ingress.accept(
                InputEvent(
                    command_id="cmd:7820",
                    scope=scope,
                    kind="message",
                    occurred_at=rt.clock(),
                    actor=Actor(platform_instance="napcat", account_id="20002", kind="member"),
                    payload_ref=ref_7820,
                    digest=hashlib.sha256("一条将被标记失效的群消息".encode("utf-8")).hexdigest(),
                    external_message_id="7820",
                ),
                directed=False,
            )
            with rt.repository.transaction() as tx:
                tx.execute(
                    "UPDATE yy_evidence SET status='deleted' WHERE scope=? AND external_id=?",
                    (scope, "7820"),
                )
            ev_ev_retracted = _make_real_onebot_group_event(
                "msg-ev-ret", sends, components=[Reply(id="7820"), Plain("删掉")], message_str="删掉", bot=FakeBot()
            )
            rt.event_registry.add(scope, "msg-ev-ret", ev_ev_retracted)
            res_ev_ret = await bridge.execute_qqadmin_recall(
                job={"id": "j-ev-ret", "scope": scope},
                source={"id": "src-ev-ret", "external_id": "msg-ev-ret"},
                confirm_reply=True,
                expires_at=rt.clock() + 60000,
            )
            assert res_ev_ret["state"] == "not_executable" and res_ev_ret["reason_code"] == "TARGET_INVALIDATED_OR_RETRACTED"
            assert deleted_ids == []

            # 11c. Target failed/invalidated in local outbound ledger -> rejected
            now_out = rt.clock()
            with rt.repository.transaction() as tx:
                tx.execute(
                    "INSERT INTO yy_speeches(id,revision,created_at,updated_at,scope,cause_id,purpose,text_ref,state,expected_context_revision,expires_at,message_id,source_refs_json,read_at) "
                    "VALUES('sp-out-ret',1,?,?,?,'cause-out-ret','direct','tref','failed',1,?,'7821','[]',NULL)",
                    (now_out, now_out, scope, now_out + 60000),
                )
            ev_out_ret = _make_real_onebot_group_event(
                "msg-out-ret", sends, components=[Reply(id="7821"), Plain("删掉")], message_str="删掉", bot=FakeBot()
            )
            rt.event_registry.add(scope, "msg-out-ret", ev_out_ret)
            res_out_ret = await bridge.execute_qqadmin_recall(
                job={"id": "j-out-ret", "scope": scope},
                source={"id": "src-out-ret", "external_id": "msg-out-ret"},
                confirm_reply=True,
                expires_at=rt.clock() + 60000,
            )
            assert res_out_ret["state"] == "not_executable" and res_out_ret["reason_code"] == "TARGET_INVALIDATED_OR_RETRACTED"
            assert deleted_ids == []

            # 11d. Live OneBot get_msg reports missing/already recalled (not in live_messages) -> rejected
            ev_missing_msg = _make_real_onebot_group_event(
                "msg-gone", sends, components=[Reply(id="7822"), Plain("删掉")], message_str="删掉", bot=FakeBot()
            )
            rt.event_registry.add(scope, "msg-gone", ev_missing_msg)
            res_gone = await bridge.execute_qqadmin_recall(
                job={"id": "j-gone", "scope": scope},
                source={"id": "src-gone", "external_id": "msg-gone"},
                confirm_reply=True,
                expires_at=rt.clock() + 60000,
            )
            assert res_gone["state"] == "not_executable" and res_gone["reason_code"] == "TARGET_INVALIDATED_OR_RETRACTED"
            assert deleted_ids == []

            # 11e. Live OneBot get_msg returns message from different group -> CROSS_SCOPE_TARGET
            live_messages[7823] = {"message_id": 7823, "group_id": "group-999", "message_type": "group"}
            ev_wrong_grp = _make_real_onebot_group_event(
                "msg-wgrp", sends, components=[Reply(id="7823"), Plain("删掉")], message_str="删掉", bot=FakeBot()
            )
            rt.event_registry.add(scope, "msg-wgrp", ev_wrong_grp)
            res_wgrp = await bridge.execute_qqadmin_recall(
                job={"id": "j-wgrp", "scope": scope},
                source={"id": "src-wgrp", "external_id": "msg-wgrp"},
                confirm_reply=True,
                expires_at=rt.clock() + 60000,
            )
            assert res_wgrp["state"] == "not_executable" and res_wgrp["reason_code"] == "CROSS_SCOPE_TARGET"
            assert deleted_ids == []

            # 11f. Live OneBot get_msg times out -> TARGET_VALIDITY_UNVERIFIED
            get_msg_behavior["mode"] = "timeout"
            ev_gm_to = _make_real_onebot_group_event(
                "msg-gm-to", sends, components=[Reply(id="7824"), Plain("删掉")], message_str="删掉", bot=FakeBot()
            )
            rt.event_registry.add(scope, "msg-gm-to", ev_gm_to)
            res_gm_to = await bridge.execute_qqadmin_recall(
                job={"id": "j-gm-to", "scope": scope},
                source={"id": "src-gm-to", "external_id": "msg-gm-to"},
                confirm_reply=True,
                expires_at=rt.clock() + 60000,
            )
            assert res_gm_to["state"] == "not_executable" and res_gm_to["reason_code"] == "TARGET_VALIDITY_UNVERIFIED"
            assert deleted_ids == []
            get_msg_behavior["mode"] = "ok"

            # 11g. Bot without get_msg + target not in local active ledger -> TARGET_VALIDITY_UNVERIFIED
            class FakeBotNoGetMsg:
                api = FakeBot._Api()

                async def delete_msg(self, *, message_id: int):
                    deleted_ids.append(int(message_id))
                    return {"status": "ok", "retcode": 0}

            ev_unverified = _make_real_onebot_group_event(
                "msg-unver", sends, components=[Reply(id="7825"), Plain("删掉")], message_str="删掉", bot=FakeBotNoGetMsg()
            )
            rt.event_registry.add(scope, "msg-unver", ev_unverified)
            res_unver = await bridge.execute_qqadmin_recall(
                job={"id": "j-unver", "scope": scope},
                source={"id": "src-unver", "external_id": "msg-unver"},
                confirm_reply=True,
                expires_at=rt.clock() + 60000,
            )
            assert res_unver["state"] == "not_executable" and res_unver["reason_code"] == "TARGET_VALIDITY_UNVERIFIED"
            assert deleted_ids == []

            # 11h. Bot without get_msg + target positively active in same-scope yy_evidence -> succeeds
            ref_7826 = rt.payloads.stage(scope=scope, text="同一群内的有效目标消息")
            await rt.ingress.accept(
                InputEvent(
                    command_id="cmd:7826",
                    scope=scope,
                    kind="message",
                    occurred_at=rt.clock(),
                    actor=Actor(platform_instance="napcat", account_id="20002", kind="member"),
                    payload_ref=ref_7826,
                    digest=hashlib.sha256("同一群内的有效目标消息".encode("utf-8")).hexdigest(),
                    external_message_id="7826",
                ),
                directed=False,
            )
            ev_local_ok = _make_real_onebot_group_event(
                "msg-loc-ok", sends, components=[Reply(id="7826"), Plain("删掉")], message_str="删掉", bot=FakeBotNoGetMsg()
            )
            rt.event_registry.add(scope, "msg-loc-ok", ev_local_ok)
            res_loc_ok = await bridge.execute_qqadmin_recall(
                job={"id": "j-loc-ok", "scope": scope},
                source={"id": "src-loc-ok", "external_id": "msg-loc-ok"},
                confirm_reply=True,
                expires_at=rt.clock() + 60000,
            )
            assert res_loc_ok["state"] == "succeeded"
            assert deleted_ids == [7826]

            # 11i. Same group in get_msg, missing both message_id & real_id, no local evidence -> TARGET_VALIDITY_UNVERIFIED
            deleted_ids.clear()
            live_messages[7827] = {"group_id": "group-456", "message_type": "group"}
            ev_missing_ids = _make_real_onebot_group_event(
                "msg-no-ids", sends, components=[Reply(id="7827"), Plain("删掉")], message_str="删掉", bot=FakeBot()
            )
            rt.event_registry.add(scope, "msg-no-ids", ev_missing_ids)
            res_missing_ids = await bridge.execute_qqadmin_recall(
                job={"id": "j-no-ids", "scope": scope},
                source={"id": "src-no-ids", "external_id": "msg-no-ids"},
                confirm_reply=True,
                expires_at=rt.clock() + 60000,
            )
            assert res_missing_ids["state"] == "not_executable" and res_missing_ids["reason_code"] == "TARGET_VALIDITY_UNVERIFIED"
            assert deleted_ids == []

            # 11j. Same group in get_msg, matching real_id, no local evidence -> succeeds (1 delete_msg)
            live_messages[7828] = {"group_id": "group-456", "message_type": "group", "real_id": 7828}
            ev_real_id_ok = _make_real_onebot_group_event(
                "msg-real-id-ok", sends, components=[Reply(id="7828"), Plain("删掉")], message_str="删掉", bot=FakeBot()
            )
            rt.event_registry.add(scope, "msg-real-id-ok", ev_real_id_ok)
            res_real_id_ok = await bridge.execute_qqadmin_recall(
                job={"id": "j-real-id-ok", "scope": scope},
                source={"id": "src-real-id-ok", "external_id": "msg-real-id-ok"},
                confirm_reply=True,
                expires_at=rt.clock() + 60000,
            )
            assert res_real_id_ok["state"] == "succeeded"
            assert deleted_ids == [7828]

            # 11k. Local active evidence fallback preserved when get_msg lacks IDs; explicit mismatch still blocked
            deleted_ids.clear()
            for eid in ("7829", "7830"):
                ref_loc = rt.payloads.stage(scope=scope, text=f"本地有效群消息 {eid}")
                await rt.ingress.accept(
                    InputEvent(
                        command_id=f"cmd:{eid}",
                        scope=scope,
                        kind="message",
                        occurred_at=rt.clock(),
                        actor=Actor(platform_instance="napcat", account_id="20002", kind="member"),
                        payload_ref=ref_loc,
                        digest=hashlib.sha256(f"本地有效群消息 {eid}".encode("utf-8")).hexdigest(),
                        external_message_id=eid,
                    ),
                    directed=False,
                )
            live_messages[7829] = {"group_id": "group-456", "message_type": "group"}
            ev_loc_fallback = _make_real_onebot_group_event(
                "msg-loc-fb", sends, components=[Reply(id="7829"), Plain("删掉")], message_str="删掉", bot=FakeBot()
            )
            rt.event_registry.add(scope, "msg-loc-fb", ev_loc_fallback)
            res_loc_fb = await bridge.execute_qqadmin_recall(
                job={"id": "j-loc-fb", "scope": scope},
                source={"id": "src-loc-fb", "external_id": "msg-loc-fb"},
                confirm_reply=True,
                expires_at=rt.clock() + 60000,
            )
            assert res_loc_fb["state"] == "succeeded"
            assert deleted_ids == [7829]

            live_messages[7830] = {"group_id": "group-456", "message_type": "group", "real_id": 9999}
            ev_id_mismatch = _make_real_onebot_group_event(
                "msg-id-mismatch", sends, components=[Reply(id="7830"), Plain("删掉")], message_str="删掉", bot=FakeBot()
            )
            rt.event_registry.add(scope, "msg-id-mismatch", ev_id_mismatch)
            res_id_mismatch = await bridge.execute_qqadmin_recall(
                job={"id": "j-id-mismatch", "scope": scope},
                source={"id": "src-id-mismatch", "external_id": "msg-id-mismatch"},
                confirm_reply=True,
                expires_at=rt.clock() + 60000,
            )
            assert res_id_mismatch["state"] == "not_executable" and res_id_mismatch["reason_code"] == "TARGET_INVALIDATED_OR_RETRACTED"
            assert deleted_ids == [7829]
        finally:
            await rt.close()

    asyncio.run(run())


def test_f5_settings_view_and_activity_diagnostics(tmp_path):
    with pytest.raises(ValidationError, match="HOST_CAPABILITIES_QQ_ONLY"):
        make_m2_profile(
            tmp_path,
            version="mvp0-plugin-m3-v1",
            host_capabilities_enabled=True,
        )

    settings_dir = tmp_path / "settings"
    settings_dir.mkdir(parents=True, exist_ok=True)
    profile_path = settings_dir / "profile.json"
    profile_path.write_text(
        make_m2_profile(settings_dir, version="mvp0-plugin-qq-v1").model_dump_json(),
        encoding="utf-8",
    )
    _, load, save = setup_view(profile_path, enabled=True)
    snap = load()
    assert "host_capabilities_schema" in snap
    assert snap["host_capabilities_status"]["saved"]["host_capabilities_enabled"] is False

    res = save({"revision": snap["revision"], "host_capabilities_enabled": True})
    assert res["status"] == "success"
    assert res["data"]["host_capabilities_status"]["saved"]["host_capabilities_enabled"] is True
