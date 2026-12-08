"""AstrBot v4.30.0 host plugin capability discovery and isolated single-target dispatch."""

from __future__ import annotations

import asyncio
import copy
import inspect
import json
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from types import SimpleNamespace
from typing import Any
from uuid import NAMESPACE_URL, uuid4, uuid5

from ..contracts import ScopeKey
from ..store import StoreError

try:
    from astrbot.core.platform.astr_message_event import AstrMessageEvent as _AstrMessageEventBase
except Exception:  # pragma: no cover - fallback outside AstrBot runtime
    _AstrMessageEventBase = object


YINGYING_PACKAGE_MARKER = "astrbot_plugin_yingying_core"
YINGYING_BUILTIN_TOOL_NAMES = frozenset(
    {
        "recall_memory",
        "search_knowledge",
        "observe_bilibili",
        "send_work_full_text",
        "search_chat_images",
        "inspect_image",
        "inspect_media",
        "manage_media_review",
        "web_search",
        "web_open",
        "use_host_llm_tool",
        "use_host_command",
        "qqadmin_recall_message",
    }
)
HOST_CAPABILITY_TOOL_NAMES = frozenset(
    {"use_host_llm_tool", "use_host_command", "qqadmin_recall_message"}
)

USE_HOST_LLM_TOOL = {
    "type": "function",
    "function": {
        "name": "use_host_llm_tool",
        "description": "借用宿主其它已启用插件提供的 llm_tool。只传目录中列出的工具名与合法参数，按当前会话实时核实权限与启停。",
        "parameters": {
            "type": "object",
            "properties": {
                "tool_name": {"type": "string", "description": "目标 llm_tool 名称"},
                "arguments": {"type": "object", "description": "传给该工具的参数对象"},
            },
            "required": ["tool_name", "arguments"],
            "additionalProperties": False,
        },
    },
}

USE_HOST_COMMAND_TOOL = {
    "type": "function",
    "function": {
        "name": "use_host_command",
        "description": "在当前会话真实事件上安全触发唯一目标普通插件命令（不广播全管道，不复述插件自行发送的结果）。",
        "parameters": {
            "type": "object",
            "properties": {
                "command": {"type": "string", "description": "命令名或有效别名（不带前缀 /）"},
                "args": {"type": "string", "description": "可选命令参数文本"},
            },
            "required": ["command"],
            "additionalProperties": False,
        },
    },
}

QQADMIN_RECALL_TOOL = {
    "type": "function",
    "function": {
        "name": "qqadmin_recall_message",
        "description": "使用 QQAdmin 插件撤回当前群消息中真实引用的那 1 条消息（必须已有同会话有效 Reply，禁止用于批量撤回）。",
        "parameters": {
            "type": "object",
            "properties": {
                "confirm_reply": {
                    "type": "boolean",
                    "description": "确认为撤回当前群聊真实引用的单条消息时传 true",
                }
            },
            "required": ["confirm_reply"],
            "additionalProperties": False,
        },
    },
}

_RECALL_KEYWORDS = ("撤回", "删掉", "删除", "recall", "delete")


def host_capabilities_metadata() -> dict[str, dict[str, Any]]:
    """Export visual-config metadata for Batch F host plugin capability borrowing."""
    return {
        "host_capabilities_enabled": {
            "key": "host_capabilities_enabled",
            "label": "借用宿主已安装插件能力",
            "description": (
                "按当前会话启停、权限与唯一目标过滤复用 AstrBot 其余插件的 llm_tool 与普通命令，"
                "并以隔离派生事件试点 QQAdmin 真实引用单条撤回；默认关闭。"
            ),
            "type": "boolean",
            "default": False,
            "scope": "mvp0-plugin-qq-v1（调用前按真实会话核实）",
            "effective_timing": "保存后重载盈盈插件生效",
            "rollback": "关闭后不再向模型暴露宿主能力；已执行的写操作按稳定键保持结果不重放",
        }
    }


def _default_star_map() -> dict[str, Any]:
    try:
        from astrbot.core.star.star import star_map

        return star_map
    except Exception:
        return {}


def _default_handlers_registry():
    try:
        from astrbot.core.star.star_handler import star_handlers_registry

        return star_handlers_registry
    except Exception:
        return ()


async def _default_list_commands() -> list[dict[str, Any]]:
    from astrbot.core.star.command_management import list_commands

    return await list_commands()


def _default_plugin_scope(plugin_id: str | None):
    if not plugin_id:
        from contextlib import nullcontext

        return nullcontext()
    try:
        from astrbot.core.utils.plugin_scope import plugin_scope

        return plugin_scope(plugin_id)
    except Exception:
        from contextlib import nullcontext

        return nullcontext()


def _is_permission_filter(filter_obj: Any) -> bool:
    try:
        from astrbot.core.star.filter.permission import PermissionTypeFilter

        if isinstance(filter_obj, PermissionTypeFilter):
            return True
    except Exception:
        pass
    return type(filter_obj).__name__ == "PermissionTypeFilter"


def _is_command_group_filter(filter_obj: Any) -> bool:
    try:
        from astrbot.core.star.filter.command_group import CommandGroupFilter

        if isinstance(filter_obj, CommandGroupFilter):
            return True
    except Exception:
        pass
    return type(filter_obj).__name__ == "CommandGroupFilter"


def _is_reply_component(comp: Any) -> bool:
    return type(comp).__name__ == "Reply"


def _is_at_component(comp: Any) -> bool:
    return type(comp).__name__ in {"At", "AtAll"}


def _make_plain_component(text: str) -> Any:
    try:
        from astrbot.core.message.components import Plain

        return Plain(text=text)
    except Exception:
        return SimpleNamespace(type="Plain", text=text)


def _normalize_reply_component(reply_comp: Any) -> Any:
    try:
        from astrbot.core.message.components import Reply

        if isinstance(reply_comp, Reply):
            return reply_comp
        return Reply(
            id=str(getattr(reply_comp, "id", "") or ""),
            sender_id=str(getattr(reply_comp, "sender_id", "") or ""),
            message_str=str(getattr(reply_comp, "message_str", "") or ""),
        )
    except Exception:
        return reply_comp


def _make_plain_result(text: str, *, live_event: Any = None) -> Any:
    if live_event is not None and callable(getattr(live_event, "plain_result", None)):
        return live_event.plain_result(text)
    try:
        from astrbot.core.message.message_event_result import MessageEventResult

        return MessageEventResult().message(text)
    except Exception:
        return SimpleNamespace(chain=[_make_plain_component(text)])


def _session_allowed_plugins(
    effective_config: dict[str, Any] | None,
    star_map_ref: dict[str, Any],
) -> tuple[set[str], set[str], list[str] | None]:
    cfg = effective_config or {}
    disabled = {str(x) for x in (cfg.get("disabled_plugins") or ()) if str(x)}
    plugin_set_raw = cfg.get("plugin_set")
    plugin_set = (
        {str(x) for x in plugin_set_raw if str(x)}
        if isinstance(plugin_set_raw, (list, tuple, set)) and plugin_set_raw
        else {"*"}
    )
    if disabled:
        enabled_names = [
            meta.name
            for meta in star_map_ref.values()
            if getattr(meta, "name", None)
            and (
                getattr(meta, "reserved", False)
                or (
                    meta.name not in disabled
                    and ("*" in plugin_set or meta.name in plugin_set)
                )
            )
        ]
        plugins_name = enabled_names
    elif plugin_set == {"*"}:
        plugins_name = None
    else:
        plugins_name = sorted(plugin_set)
    return disabled, plugin_set, plugins_name


def _plugin_active_for_session(
    plugin_name: str,
    *,
    reserved: bool,
    activated: bool,
    disabled_plugins: set[str],
    plugin_set: set[str],
) -> bool:
    if not activated:
        return False
    if reserved:
        return True
    if plugin_name and plugin_name in disabled_plugins:
        return False
    if "*" not in plugin_set and plugin_name not in plugin_set:
        return False
    return True


def _serialize_send_payload(payload: Any) -> str:
    if payload is None:
        return ""
    if isinstance(payload, str):
        return payload.strip()
    chain = getattr(payload, "chain", None)
    if isinstance(chain, (list, tuple)):
        parts = []
        for item in chain:
            txt = getattr(item, "text", None)
            if isinstance(txt, str) and txt:
                parts.append(txt)
            else:
                parts.append(type(item).__name__)
        return "".join(parts).strip()
    txt = getattr(payload, "text", None)
    if isinstance(txt, str):
        return txt.strip()
    return str(payload).strip()


@dataclass(frozen=True, slots=True)
class HostToolEntry:
    name: str
    description: str
    parameters: dict[str, Any]
    plugin_name: str
    module_path: str
    reserved: bool = False
    activated: bool = True


@dataclass(frozen=True, slots=True)
class HostCommandEntry:
    handler_full_name: str
    handler_name: str
    plugin_name: str
    module_path: str
    effective_command: str
    original_command: str
    aliases: tuple[str, ...]
    command_type: str
    description: str
    enabled: bool
    has_conflict: bool
    permission: str
    reserved: bool = False
    is_qqadmin_recall: bool = False


class HostCapabilityCatalog:
    """Discover AstrBot llm_tool and command descriptors and keep them fresh."""

    def __init__(
        self,
        context: Any,
        *,
        list_commands_fn: Callable[[], Any] | None = None,
        star_map_ref: dict[str, Any] | None = None,
        handlers_registry_ref: Any | None = None,
    ):
        self.context = context
        self._list_commands_fn = list_commands_fn or _default_list_commands
        self._star_map_ref = star_map_ref
        self._handlers_registry_ref = handlers_registry_ref
        self._llm_tools: tuple[HostToolEntry, ...] = ()
        self._commands: tuple[HostCommandEntry, ...] = ()
        self._fingerprint: tuple[Any, ...] | None = None
        self._dirty = True
        self._last_error: str = ""

    def _star_map(self) -> dict[str, Any]:
        return self._star_map_ref if self._star_map_ref is not None else _default_star_map()

    def _handlers_registry(self) -> Any:
        return (
            self._handlers_registry_ref
            if self._handlers_registry_ref is not None
            else _default_handlers_registry()
        )

    def invalidate(self) -> None:
        self._dirty = True

    def _current_fingerprint(self) -> tuple[Any, ...]:
        smap = self._star_map()
        stars_sig = tuple(
            sorted(
                (str(k), bool(getattr(v, "activated", True)), str(getattr(v, "name", "")))
                for k, v in smap.items()
            )
        )
        mgr = (
            self.context.get_llm_tool_manager()
            if callable(getattr(self.context, "get_llm_tool_manager", None))
            else None
        )
        func_list = getattr(mgr, "func_list", ()) or ()
        tools_sig = tuple(
            (str(getattr(t, "name", "")), bool(getattr(t, "active", True)))
            for t in func_list
        )
        reg = self._handlers_registry()
        handlers_sig = tuple(
            sorted(
                (
                    str(getattr(h, "handler_full_name", "")),
                    bool(getattr(h, "enabled", True)),
                    tuple(
                        str(getattr(f, "command_name", getattr(f, "group_name", "")))
                        for f in (getattr(h, "event_filters", ()) or ())
                    ),
                )
                for h in (reg or ())
            )
        )
        return (stars_sig, tools_sig, handlers_sig)

    async def ensure_fresh(self, *, force: bool = False) -> None:
        fp = self._current_fingerprint()
        if force or self._dirty or self._fingerprint != fp:
            await self.refresh()

    async def refresh(self) -> None:
        smap = self._star_map()
        tool_entries: list[HostToolEntry] = []
        mgr = (
            self.context.get_llm_tool_manager()
            if callable(getattr(self.context, "get_llm_tool_manager", None))
            else None
        )
        for tool in getattr(mgr, "func_list", ()) or ():
            name = str(getattr(tool, "name", "") or "")
            if not name or not getattr(tool, "active", True):
                continue
            mod_path = str(getattr(tool, "handler_module_path", "") or "")
            if YINGYING_PACKAGE_MARKER in mod_path or name in YINGYING_BUILTIN_TOOL_NAMES:
                continue
            plugin_meta = smap.get(mod_path)
            if plugin_meta is not None and not getattr(plugin_meta, "activated", True):
                continue
            plugin_name = (
                str(getattr(plugin_meta, "name", "") or "")
                if plugin_meta is not None
                else str(getattr(tool, "plugin_name", "") or mod_path)
            )
            params = getattr(tool, "parameters", None)
            if not isinstance(params, dict):
                params = {"type": "object", "properties": {}}
            tool_entries.append(
                HostToolEntry(
                    name=name,
                    description=str(getattr(tool, "description", "") or name),
                    parameters=params,
                    plugin_name=plugin_name,
                    module_path=mod_path,
                    reserved=bool(getattr(plugin_meta, "reserved", False)),
                    activated=bool(getattr(plugin_meta, "activated", True)) if plugin_meta else True,
                )
            )

        raw_commands: list[dict[str, Any]] = []
        try:
            loaded = await self._list_commands_fn()
            if isinstance(loaded, list):
                raw_commands = loaded
            self._last_error = ""
        except Exception as error:
            self._last_error = type(error).__name__
            raw_commands = []

        flattened: list[HostCommandEntry] = []

        def _append_desc(item: dict[str, Any]) -> None:
            cmd_type = str(item.get("command_type") or "command")
            for sub in item.get("sub_commands") or ():
                if isinstance(sub, dict):
                    _append_desc(sub)
            if cmd_type == "group":
                return
            mod_path = str(item.get("module_path") or "")
            plugin_name = str(item.get("plugin_name") or "")
            if YINGYING_PACKAGE_MARKER in mod_path or plugin_name == "yingying_core":
                return
            eff = str(item.get("effective_command") or "").strip()
            if not eff:
                return
            orig = str(item.get("original_command") or eff).strip()
            h_name = str(item.get("handler_name") or "")
            is_qqadmin = (
                plugin_name == "astrbot_plugin_qqadmin"
                or "astrbot_plugin_qqadmin" in mod_path
            )
            is_recall = is_qqadmin and (h_name == "delete_msg" or orig == "撤回")
            flattened.append(
                HostCommandEntry(
                    handler_full_name=str(item.get("handler_full_name") or ""),
                    handler_name=h_name,
                    plugin_name=plugin_name,
                    module_path=mod_path,
                    effective_command=eff,
                    original_command=orig,
                    aliases=tuple(str(a).strip() for a in (item.get("aliases") or ()) if str(a).strip()),
                    command_type=cmd_type,
                    description=str(item.get("description") or "").strip(),
                    enabled=bool(item.get("enabled", True)),
                    has_conflict=bool(item.get("has_conflict", False)),
                    permission=str(item.get("permission") or "member"),
                    reserved=bool(item.get("reserved", False)),
                    is_qqadmin_recall=is_recall,
                )
            )

        for entry in raw_commands:
            if isinstance(entry, dict):
                _append_desc(entry)

        self._llm_tools = tuple(tool_entries)
        self._commands = tuple(flattened)
        self._fingerprint = self._current_fingerprint()
        self._dirty = False

    def visible_for_session(
        self, effective_config: dict[str, Any] | None
    ) -> tuple[list[HostToolEntry], list[HostCommandEntry]]:
        smap = self._star_map()
        disabled, plugin_set, _ = _session_allowed_plugins(effective_config, smap)
        tools: list[HostToolEntry] = []
        for t in self._llm_tools:
            plugin_meta = smap.get(t.module_path)
            activated = bool(getattr(plugin_meta, "activated", t.activated)) if plugin_meta else t.activated
            if _plugin_active_for_session(
                t.plugin_name,
                reserved=t.reserved,
                activated=activated,
                disabled_plugins=disabled,
                plugin_set=plugin_set,
            ):
                tools.append(t)

        cmds: list[HostCommandEntry] = []
        for c in self._commands:
            if not c.enabled:
                continue
            plugin_meta = smap.get(c.module_path)
            activated = bool(getattr(plugin_meta, "activated", True)) if plugin_meta else True
            if _plugin_active_for_session(
                c.plugin_name,
                reserved=c.reserved,
                activated=activated,
                disabled_plugins=disabled,
                plugin_set=plugin_set,
            ):
                cmds.append(c)
        return tools, cmds

    def find_qqadmin_recall(
        self, effective_config: dict[str, Any] | None
    ) -> HostCommandEntry | None:
        _, cmds = self.visible_for_session(effective_config)
        matches = [c for c in cmds if c.is_qqadmin_recall and not c.has_conflict]
        if len(matches) == 1:
            return matches[0]
        return None


class DerivedCommandEvent(_AstrMessageEventBase):
    """Isolated derived event preserving real actor/account/session without mutating live_event."""

    def __init__(
        self,
        live_event: Any,
        *,
        derived_chain: list[Any],
        message_str: str,
        plugins_name: list[str] | None = None,
        bot_override: Any = None,
    ):
        self._live_event = live_event
        self.message_str = message_str
        self.is_wake = True
        self.is_at_or_wake_command = True
        self.call_llm = False
        self.plugins_name = plugins_name
        self._extras: dict[str, Any] = {}
        self._result: Any = None
        self._force_stopped = False
        self._has_send_oper = False
        self.captured_sends: list[Any] = []
        self.trace = SimpleNamespace(record=lambda *_a, **_kw: None)

        live_meta = getattr(live_event, "platform_meta", None)
        if live_meta is not None:
            self.platform_meta = live_meta
        else:
            p_name = live_event.get_platform_name() if callable(getattr(live_event, "get_platform_name", None)) else "aiocqhttp"
            p_id = live_event.get_platform_id() if callable(getattr(live_event, "get_platform_id", None)) else p_name
            self.platform_meta = SimpleNamespace(
                name=p_name,
                id=p_id,
                support_ui_interaction=False,
            )

        sess_id = getattr(live_event, "session_id", None) or (
            live_event.get_group_id() if callable(getattr(live_event, "get_group_id", None)) else live_event.get_sender_id()
        )
        umo_val = getattr(live_event, "unified_msg_origin", "")
        live_session = getattr(live_event, "session", None)
        if live_session is not None:
            self.session = copy.copy(live_session)
        else:
            try:
                from astrbot.core.platform.message_session import MessageSession
                from astrbot.core.platform.message_type import MessageType

                if isinstance(umo_val, str) and umo_val.count(":") >= 2:
                    self.session = MessageSession.from_str(umo_val)
                else:
                    mtype = live_event.get_message_type() if callable(getattr(live_event, "get_message_type", None)) else MessageType.GROUP_MESSAGE
                    self.session = MessageSession(
                        platform_name=str(getattr(self.platform_meta, "id", "aiocqhttp")),
                        message_type=mtype,
                        session_id=str(sess_id),
                    )
            except Exception:
                self.session = SimpleNamespace(session_id=str(sess_id), unified_msg_origin=str(umo_val))
        if sess_id and getattr(self.session, "session_id", None) != sess_id:
            self.session.session_id = str(sess_id)
        self.role = getattr(live_event, "role", "member")
        self.bot = bot_override if bot_override is not None else getattr(live_event, "bot", None)

        src_obj = getattr(live_event, "message_obj", None)
        if src_obj is not None:
            try:
                msg_copy = copy.copy(src_obj)
                msg_copy.message = list(derived_chain)
                msg_copy.message_str = message_str
                self.message_obj = msg_copy
            except Exception:
                self.message_obj = SimpleNamespace(
                    message=list(derived_chain),
                    message_id=getattr(src_obj, "message_id", ""),
                    sender=getattr(src_obj, "sender", None),
                    group_id=getattr(src_obj, "group_id", ""),
                    self_id=getattr(src_obj, "self_id", ""),
                    session_id=self.session_id,
                    type=getattr(src_obj, "type", None),
                    raw_message=getattr(src_obj, "raw_message", None),
                )
        else:
            self.message_obj = SimpleNamespace(
                message=list(derived_chain),
                message_id="",
                sender=None,
                group_id="",
                self_id="",
                session_id=self.session_id,
                type=None,
                raw_message=None,
            )
        self._chain = list(derived_chain)

    def get_messages(self) -> list[Any]:
        return list(self._chain)

    def get_message_str(self) -> str:
        return self.message_str

    def get_message_outline(self) -> str:
        return self.message_str

    def get_extra(self, key: str | None = None, default: Any = None) -> Any:
        if key is None:
            return dict(self._extras)
        return self._extras.get(key, default)

    def set_extra(self, key: str, value: Any) -> None:
        self._extras[key] = value

    def set_result(self, result: Any) -> None:
        self._result = result

    def get_result(self) -> Any:
        return self._result

    def clear_result(self) -> None:
        self._result = None

    def stop_event(self) -> None:
        self._force_stopped = True
        if self._result is not None and callable(getattr(self._result, "stop_event", None)):
            self._result.stop_event()

    def is_stopped(self) -> bool:
        return self._force_stopped

    def continue_event(self) -> None:
        self._force_stopped = False

    def is_admin(self) -> bool:
        fn = getattr(self._live_event, "is_admin", None)
        return bool(fn()) if callable(fn) else self.role == "admin"

    def is_private_chat(self) -> bool:
        fn = getattr(self._live_event, "is_private_chat", None)
        if callable(fn):
            return bool(fn())
        mtype = self.get_message_type()
        return getattr(mtype, "name", "") == "FRIEND_MESSAGE"

    def get_sender_id(self) -> str:
        return str(self._live_event.get_sender_id())

    def get_sender_name(self) -> str:
        fn = getattr(self._live_event, "get_sender_name", None)
        return str(fn()) if callable(fn) else ""

    def get_self_id(self) -> str:
        return str(self._live_event.get_self_id())

    def get_group_id(self) -> str:
        fn = getattr(self._live_event, "get_group_id", None)
        return str(fn()) if callable(fn) else ""

    def get_platform_id(self) -> str:
        fn = getattr(self._live_event, "get_platform_id", None)
        return str(fn()) if callable(fn) else str(getattr(self.platform_meta, "id", ""))

    def get_platform_name(self) -> str:
        fn = getattr(self._live_event, "get_platform_name", None)
        return str(fn()) if callable(fn) else str(getattr(self.platform_meta, "name", ""))

    def get_message_type(self) -> Any:
        return self._live_event.get_message_type()

    def get_ui_interaction(self) -> Any:
        fn = getattr(self._live_event, "get_ui_interaction", None)
        return fn() if callable(fn) else None

    def is_button_interaction(self) -> bool:
        fn = getattr(self._live_event, "is_button_interaction", None)
        return bool(fn()) if callable(fn) else False

    def plain_result(self, text: str) -> Any:
        return _make_plain_result(text, live_event=self._live_event)

    def make_result(self) -> Any:
        fn = getattr(self._live_event, "make_result", None)
        return fn() if callable(fn) else _make_plain_result("")

    def chain_result(self, chain: list[Any]) -> Any:
        fn = getattr(self._live_event, "chain_result", None)
        if callable(fn):
            return fn(chain)
        return SimpleNamespace(chain=list(chain))

    def cleanup_temporary_local_files(self) -> None:
        return None

    async def send(self, message: Any) -> None:
        self._has_send_oper = True
        self.captured_sends.append(message)


class _SingleDeleteApiProxy:
    def __init__(self, inner_api: Any):
        self._inner_api = inner_api

    async def call_action(self, action: str, **kwargs):
        if action in {"get_group_msg_history", "delete_msg"}:
            raise StoreError("BATCH_RECALL_FORBIDDEN")
        if self._inner_api is not None and callable(getattr(self._inner_api, "call_action", None)):
            return await self._inner_api.call_action(action, **kwargs)
        raise StoreError("UNSUPPORTED_BOT_ACTION")


class _SingleDeleteBotProxy:
    """Enforce single-target delete_msg(expected_msg_id) and capture platform receipt/outcome."""

    def __init__(self, raw_bot: Any, expected_msg_id: str):
        self._raw_bot = raw_bot
        self.expected_msg_id = str(expected_msg_id)
        self.called_count = 0
        self.called_ids: list[str] = []
        self.outcome = "not_called"
        self.receipt: Any = None
        self.error_detail = ""
        self.api = _SingleDeleteApiProxy(getattr(raw_bot, "api", None))

    async def delete_msg(self, *, message_id: int | str):
        self.called_count += 1
        target_str = str(message_id)
        self.called_ids.append(target_str)
        if self.called_count > 1 or target_str != self.expected_msg_id:
            self.outcome = "failed"
            self.error_detail = "RECALL_TARGET_VIOLATION"
            raise StoreError("RECALL_TARGET_VIOLATION")
        if self._raw_bot is None or not callable(getattr(self._raw_bot, "delete_msg", None)):
            self.outcome = "failed"
            self.error_detail = "BOT_DELETE_UNAVAILABLE"
            raise StoreError("BOT_DELETE_UNAVAILABLE")
        try:
            resp = await self._raw_bot.delete_msg(message_id=int(self.expected_msg_id))
            if isinstance(resp, dict):
                status = str(resp.get("status") or "").lower()
                retcode = resp.get("retcode")
                if status == "failed" or (retcode is not None and int(retcode) != 0):
                    self.outcome = "failed"
                    self.error_detail = f"RETCODE_{retcode}"
                    raise StoreError("PLATFORM_DELETE_FAILED")
            self.outcome = "succeeded"
            self.receipt = resp if resp is not None else {"ok": True, "message_id": self.expected_msg_id}
            return resp
        except StoreError:
            raise
        except (asyncio.TimeoutError, TimeoutError) as error:
            self.outcome = "uncertain"
            self.error_detail = type(error).__name__
            raise
        except Exception as error:
            msg = str(error).lower()
            if "timeout" in msg or "timed out" in msg:
                self.outcome = "uncertain"
            else:
                self.outcome = "failed"
            self.error_detail = f"{type(error).__name__}: {error}"[:180]
            raise

    def __getattr__(self, name: str):
        if self._raw_bot is not None:
            return getattr(self._raw_bot, name)
        raise AttributeError(name)


def _umo_for_event(scope: str, live_event: Any) -> str | None:
    umo = getattr(live_event, "unified_msg_origin", None)
    if isinstance(umo, str) and umo:
        return umo
    try:
        parsed = ScopeKey.parse(scope)
        kind = "GroupMessage" if parsed.conversation_type == "group" else "FriendMessage"
        return f"{parsed.platform_instance}:{kind}:{parsed.conversation_id}"
    except Exception:
        return None


class HostCapabilityBridge:
    """Coordinate discovery, session re-verification, isolated execution, and ledger persistence."""

    def __init__(
        self,
        context: Any,
        runtime: Any,
        *,
        catalog: HostCapabilityCatalog | None = None,
        call_handler_fn: Callable[..., Any] | None = None,
        tool_executor_fn: Callable[..., Any] | None = None,
        plugin_scope_fn: Callable[[str | None], Any] | None = None,
    ):
        self.context = context
        self.runtime = runtime
        self.catalog = catalog or HostCapabilityCatalog(context)
        self._call_handler_fn = call_handler_fn
        self._tool_executor_fn = tool_executor_fn
        self._plugin_scope_fn = plugin_scope_fn or _default_plugin_scope

    def _effective_config(self, scope: str, live_event: Any) -> dict[str, Any]:
        get_cfg = getattr(self.context, "get_config", None)
        if not callable(get_cfg):
            return {}
        umo = _umo_for_event(scope, live_event) if (live_event is not None or scope) else None
        try:
            sig = inspect.signature(get_cfg)
            if "umo" in sig.parameters or any(
                p.kind == inspect.Parameter.VAR_KEYWORD for p in sig.parameters.values()
            ):
                return get_cfg(umo=umo) or {}
            return get_cfg() or {}
        except Exception:
            return {}

    def prepare_turn(
        self,
        *,
        scope: str,
        user_text: str,
        live_event: Any = None,
    ) -> tuple[str, tuple[dict[str, Any], ...]]:
        """Build relevant prompt summary + bridge tool definitions for the current turn."""
        cfg = self._effective_config(scope, live_event)
        visible_tools, visible_cmds = self.catalog.visible_for_session(cfg)
        recall_cmd = self.catalog.find_qqadmin_recall(cfg)
        is_onebot_group = (
            live_event is not None
            and (
                (callable(getattr(live_event, "get_platform_name", None)) and live_event.get_platform_name() == "aiocqhttp")
                or getattr(getattr(live_event, "platform_meta", None), "name", "") == "aiocqhttp"
            )
            and ScopeKey.parse(scope).conversation_type == "group"
        )
        has_reply = bool(
            live_event is not None
            and any(_is_reply_component(c) for c in (live_event.get_messages() or ()))
        )

        # Rank relevant capabilities for concise context injection
        norm_text = (user_text or "").lower()
        scored_tools = []
        for t in visible_tools:
            score = sum(
                1
                for tok in (t.name.lower(), *t.description.lower().split())
                if len(tok) >= 2 and tok in norm_text
            )
            scored_tools.append((score, t))
        scored_tools.sort(key=lambda item: (-item[0], item[1].name))
        selected_tools = [t for _, t in scored_tools[:8]]

        regular_cmds = [c for c in visible_cmds if not c.is_qqadmin_recall and not c.has_conflict]
        scored_cmds = []
        for c in regular_cmds:
            score = sum(
                1
                for tok in (c.effective_command.lower(), *c.aliases, *c.description.lower().split())
                if len(tok) >= 2 and tok.lower() in norm_text
            )
            scored_cmds.append((score, c))
        scored_cmds.sort(key=lambda item: (-item[0], item[1].effective_command))
        selected_cmds = [c for _, c in scored_cmds[:8]]

        lines = []
        mounted_tools: list[dict[str, Any]] = []
        if selected_tools:
            mounted_tools.append(USE_HOST_LLM_TOOL)
            lines.append("可用宿主工具：")
            for t in selected_tools:
                lines.append(f"- {t.name}（插件：{t.plugin_name or '宿主'}）：{t.description[:96]}")
        if selected_cmds:
            mounted_tools.append(USE_HOST_COMMAND_TOOL)
            lines.append("可用宿主命令：")
            for c in selected_cmds:
                alias_note = f"（别名：{','.join(c.aliases)}）" if c.aliases else ""
                lines.append(
                    f"- {c.effective_command}{alias_note}（插件：{c.plugin_name}）：{c.description[:80]}"
                )
        if recall_cmd is not None and is_onebot_group:
            mounted_tools.append(QQADMIN_RECALL_TOOL)
            if has_reply or any(kw in norm_text for kw in _RECALL_KEYWORDS):
                lines.append(
                    f"- 群单条撤回（QQAdmin/{recall_cmd.effective_command}）：仅可撤回当前消息真实引用的那 1 条消息；无引用时须先向对方确认。"
                )

        if not lines:
            return "", ()
        summary = (
            "\n\n[可借用的宿主插件能力]\n"
            + "\n".join(lines)
            + "\n若插件命令已自行发出回复，不要重复复述相同内容；调用前系统会按当前会话复核。"
        )
        return summary, tuple(mounted_tools)

    def status_snapshot(self) -> dict[str, Any]:
        cfg = self._effective_config("", None)
        tools, cmds = self.catalog.visible_for_session(cfg)
        recall = self.catalog.find_qqadmin_recall(cfg)
        return {
            "llm_tool_count": len(tools),
            "command_count": len(cmds),
            "qqadmin_recall_available": recall is not None,
            "qqadmin_recall_command": recall.effective_command if recall else None,
            "catalog_error": self.catalog._last_error or None,
        }

    def _lookup_action(self, stable_key: str):
        return self.runtime.repository.connection.execute(
            "SELECT * FROM yy_host_capability_actions WHERE stable_key=?",
            (stable_key,),
        ).fetchone()

    def _save_action(
        self,
        *,
        stable_key: str,
        job_id: str,
        scope: str,
        source_evidence_id: str,
        source_external_id: str,
        capability_kind: str,
        plugin_name: str,
        target_name: str,
        handler_full_name: str,
        is_write_op: bool,
        state: str,
        reason_code: str,
        plugin_replied: bool,
        plugin_stopped: bool,
        receipt: Any,
        duration_ms: int,
        detail: dict[str, Any],
        expires_at: int,
    ) -> dict[str, Any]:
        now = self.runtime.clock()
        receipt_json = json.dumps(receipt, ensure_ascii=False) if receipt is not None else None
        detail_json = json.dumps(detail, ensure_ascii=False)
        existing = self._lookup_action(stable_key)
        with self.runtime.repository.transaction() as conn:
            if existing is None:
                action_id = str(uuid5(NAMESPACE_URL, "host-cap:" + stable_key))
                conn.execute(
                    "INSERT INTO yy_host_capability_actions VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                    (
                        action_id,
                        stable_key,
                        job_id,
                        scope,
                        source_evidence_id,
                        source_external_id,
                        capability_kind,
                        plugin_name,
                        target_name,
                        handler_full_name,
                        1 if is_write_op else 0,
                        self.runtime.boot_id,
                        state,
                        reason_code,
                        1 if plugin_replied else 0,
                        1 if plugin_stopped else 0,
                        receipt_json,
                        max(0, int(duration_ms)),
                        detail_json,
                        now,
                        now,
                        expires_at,
                    ),
                )
            else:
                conn.execute(
                    "UPDATE yy_host_capability_actions "
                    "SET state=?,reason_code=?,plugin_replied=?,plugin_stopped=?,receipt_json=?,duration_ms=?,detail_json=?,updated_at=?,runtime_boot_id=? "
                    "WHERE stable_key=?",
                    (
                        state,
                        reason_code,
                        1 if plugin_replied else 0,
                        1 if plugin_stopped else 0,
                        receipt_json,
                        max(0, int(duration_ms)),
                        detail_json,
                        now,
                        self.runtime.boot_id,
                        stable_key,
                    ),
                )
        return {
            "stable_key": stable_key,
            "capability_kind": capability_kind,
            "plugin_name": plugin_name,
            "target_name": target_name,
            "state": state,
            "reason_code": reason_code,
            "plugin_replied": plugin_replied,
            "plugin_stopped": plugin_stopped,
            "receipt": receipt,
            "duration_ms": duration_ms,
            **detail,
        }

    def _check_existing_action(self, stable_key: str, *, is_write_op: bool) -> dict[str, Any] | None:
        row = self._lookup_action(stable_key)
        if row is None:
            return None
        state = row["state"]
        if state in ("succeeded", "uncertain", "permission_denied", "event_unavailable", "failed", "blocked", "not_executable"):
            return {
                "stable_key": stable_key,
                "capability_kind": row["capability_kind"],
                "plugin_name": row["plugin_name"],
                "target_name": row["target_name"],
                "state": state,
                "reason_code": row["reason_code"] or "DEDUPLICATED_EXISTING_ACTION",
                "plugin_replied": bool(row["plugin_replied"]),
                "plugin_stopped": bool(row["plugin_stopped"]),
                "receipt": json.loads(row["receipt_json"]) if row["receipt_json"] else None,
                "reused": True,
                "do_not_repeat": bool(row["plugin_replied"]),
            }
        # In-flight row from an earlier boot cannot safely replay for write ops
        if is_write_op and row["runtime_boot_id"] != self.runtime.boot_id:
            converged = "uncertain" if state == "running" else "event_unavailable"
            reason = "RESTART_INFLIGHT_UNCERTAIN" if state == "running" else "EVENT_UNAVAILABLE"
            with self.runtime.repository.transaction() as conn:
                conn.execute(
                    "UPDATE yy_host_capability_actions SET state=?,reason_code=?,updated_at=? WHERE stable_key=?",
                    (converged, reason, self.runtime.clock(), stable_key),
                )
            return {
                "stable_key": stable_key,
                "capability_kind": row["capability_kind"],
                "plugin_name": row["plugin_name"],
                "target_name": row["target_name"],
                "state": converged,
                "reason_code": reason,
                "plugin_replied": bool(row["plugin_replied"]),
                "plugin_stopped": bool(row["plugin_stopped"]),
                "receipt": None,
                "reused": True,
            }
        return None

    async def _invoke_handler_isolated(
        self,
        *,
        derived_event: DerivedCommandEvent,
        handler_meta: Any,
        parsed_params: dict[str, Any],
    ) -> tuple[bool, bool, list[str], str]:
        plugin_id = None
        plugin_meta = self.catalog._star_map().get(handler_meta.handler_module_path)
        if plugin_meta is not None:
            plugin_id = getattr(plugin_meta, "plugin_id", None)
        call_fn = self._call_handler_fn
        if call_fn is None:
            from astrbot.core.pipeline.context_utils import call_handler

            call_fn = call_handler

        yielded_texts: list[str] = []
        error_text = ""
        wrapper = call_fn(derived_event, handler_meta.handler, **parsed_params)
        from contextlib import aclosing

        async with aclosing(wrapper):
            while True:
                try:
                    with self._plugin_scope_fn(plugin_id):
                        ret = await anext(wrapper)
                except StopAsyncIteration:
                    break
                except Exception as exc:
                    error_text = f"{type(exc).__name__}: {exc}"
                    break
                if ret is not None:
                    txt = _serialize_send_payload(ret)
                    if txt:
                        yielded_texts.append(txt)
                res = derived_event.get_result()
                if res is not None:
                    txt = _serialize_send_payload(res)
                    if txt and txt not in yielded_texts:
                        yielded_texts.append(txt)
                    derived_event.clear_result()

        sent_payloads = list(derived_event.captured_sends)
        for txt in yielded_texts:
            if not any(_serialize_send_payload(p) == txt for p in sent_payloads):
                sent_payloads.append(_make_plain_result(txt, live_event=derived_event._live_event))
        return (
            bool(sent_payloads),
            bool(derived_event.is_stopped()),
            [_serialize_send_payload(p) for p in sent_payloads if _serialize_send_payload(p)],
            error_text,
        ), sent_payloads

    async def execute_llm_tool(
        self,
        *,
        job: dict[str, Any],
        source: dict[str, Any],
        tool_name: str,
        arguments: dict[str, Any],
        expires_at: int,
    ) -> dict[str, Any]:
        started = self.runtime.clock()
        t_mono = time.monotonic()
        await self.catalog.ensure_fresh()
        stable_key = f"llm_tool:{job['id']}:{tool_name}:{uuid4().hex[:8]}"
        live_event = (
            self.runtime.event_registry.get(job["scope"], source["external_id"])
            if self.runtime.event_registry is not None
            else None
        )
        if live_event is None:
            return self._save_action(
                stable_key=stable_key,
                job_id=job["id"],
                scope=job["scope"],
                source_evidence_id=source["id"],
                source_external_id=source["external_id"],
                capability_kind="llm_tool",
                plugin_name="",
                target_name=tool_name,
                handler_full_name="",
                is_write_op=False,
                state="event_unavailable",
                reason_code="EVENT_UNAVAILABLE",
                plugin_replied=False,
                plugin_stopped=False,
                receipt=None,
                duration_ms=0,
                detail={},
                expires_at=expires_at,
            )

        cfg = self._effective_config(job["scope"], live_event)
        visible_tools, _ = self.catalog.visible_for_session(cfg)
        entry = next((t for t in visible_tools if t.name == tool_name), None)
        mgr = (
            self.context.get_llm_tool_manager()
            if callable(getattr(self.context, "get_llm_tool_manager", None))
            else None
        )
        live_tool = next(
            (t for t in (getattr(mgr, "func_list", ()) or ()) if getattr(t, "name", "") == tool_name and getattr(t, "active", True)),
            None,
        )
        if entry is None or live_tool is None:
            return self._save_action(
                stable_key=stable_key,
                job_id=job["id"],
                scope=job["scope"],
                source_evidence_id=source["id"],
                source_external_id=source["external_id"],
                capability_kind="llm_tool",
                plugin_name=entry.plugin_name if entry else "",
                target_name=tool_name,
                handler_full_name="",
                is_write_op=False,
                state="not_executable",
                reason_code="HOST_TOOL_UNAVAILABLE",
                plugin_replied=False,
                plugin_stopped=False,
                receipt=None,
                duration_ms=0,
                detail={},
                expires_at=expires_at,
            )

        _, _, plugins_name = _session_allowed_plugins(cfg, self.catalog._star_map())
        derived_event = DerivedCommandEvent(
            live_event,
            derived_chain=live_event.get_messages() if callable(getattr(live_event, "get_messages", None)) else [],
            message_str=live_event.get_message_str() if callable(getattr(live_event, "get_message_str", None)) else "",
            plugins_name=plugins_name,
        )
        try:
            if self._tool_executor_fn is not None:
                exec_res = await self._tool_executor_fn(
                    live_tool,
                    self.context,
                    derived_event,
                    **(arguments if isinstance(arguments, dict) else {}),
                )
            else:
                from contextlib import aclosing
                from astrbot.core.agent.run_context import ContextWrapper
                from astrbot.core.astr_agent_runtime.context import AstrAgentContext
                from astrbot.core.astr_agent_runtime.tool_executor import FunctionToolExecutor

                try:
                    agent_ctx = AstrAgentContext(context=self.context, event=derived_event)
                    run_ctx = ContextWrapper(context=agent_ctx)
                except Exception:
                    agent_ctx = SimpleNamespace(
                        context=self.context,
                        event=derived_event,
                        extra={},
                        permissions=None,
                        plugin_tools=None,
                        plugin_skills=None,
                        agent_session=None,
                        _runtime=None,
                    )
                    run_ctx = SimpleNamespace(context=agent_ctx, messages=[], tool_call_timeout=60)
                gen = FunctionToolExecutor.execute(
                    live_tool,
                    run_ctx,
                    **(arguments if isinstance(arguments, dict) else {}),
                )
                results_accum = []
                async with aclosing(gen):
                    async for item in gen:
                        if item is not None:
                            results_accum.append(item)
                exec_res = results_accum[-1] if results_accum else None
        except Exception as error:
            elapsed = max(int((time.monotonic() - t_mono) * 1000), max(0, self.runtime.clock() - started))
            return self._save_action(
                stable_key=stable_key,
                job_id=job["id"],
                scope=job["scope"],
                source_evidence_id=source["id"],
                source_external_id=source["external_id"],
                capability_kind="llm_tool",
                plugin_name=entry.plugin_name,
                target_name=tool_name,
                handler_full_name="",
                is_write_op=False,
                state="failed",
                reason_code="HOST_TOOL_ERROR",
                plugin_replied=False,
                plugin_stopped=derived_event.is_stopped(),
                receipt=None,
                duration_ms=elapsed,
                detail={"error": f"{type(error).__name__}: {error}"[:200]},
                expires_at=expires_at,
            )

        sent_texts = [_serialize_send_payload(p) for p in derived_event.captured_sends if _serialize_send_payload(p)]
        for payload in derived_event.captured_sends:
            await live_event.send(payload)
        output_text = ""
        if isinstance(exec_res, str):
            output_text = exec_res
        elif hasattr(exec_res, "content"):
            parts = []
            for item in getattr(exec_res, "content", ()) or ():
                txt = getattr(item, "text", None)
                if txt:
                    parts.append(str(txt))
            output_text = "\n".join(parts) if parts else str(exec_res)
        elif exec_res is not None:
            output_text = str(exec_res)

        elapsed = max(int((time.monotonic() - t_mono) * 1000), max(0, self.runtime.clock() - started))
        return self._save_action(
            stable_key=stable_key,
            job_id=job["id"],
            scope=job["scope"],
            source_evidence_id=source["id"],
            source_external_id=source["external_id"],
            capability_kind="llm_tool",
            plugin_name=entry.plugin_name,
            target_name=tool_name,
            handler_full_name="",
            is_write_op=False,
            state="succeeded",
            reason_code="OK",
            plugin_replied=bool(sent_texts),
            plugin_stopped=derived_event.is_stopped(),
            receipt={"output_preview": output_text[:300]},
            duration_ms=elapsed,
            detail={"output": output_text[:2000], "reply_texts": sent_texts, "do_not_repeat": bool(sent_texts)},
            expires_at=expires_at,
        )

    def _find_handler_by_full_name(self, full_name: str) -> Any | None:
        reg = self.catalog._handlers_registry()
        getter = getattr(reg, "get_handler_by_full_name", None)
        if callable(getter):
            return getter(full_name)
        for h in reg or ():
            if getattr(h, "handler_full_name", "") == full_name:
                return h
        return None

    def _verify_filters(
        self,
        *,
        handler_meta: Any,
        derived_event: DerivedCommandEvent,
        cfg: dict[str, Any],
    ) -> tuple[str, str, dict[str, Any]]:
        filters = list(getattr(handler_meta, "event_filters", ()) or ())
        if not filters:
            return "not_executable", "FILTER_UNVERIFIABLE", {}
        derived_event._extras.pop("parsed_params", None)
        permission_denied = False
        for flt in filters:
            try:
                ok = flt.filter(derived_event, cfg)
            except ValueError as err:
                return "failed", f"INVALID_COMMAND_PARAMS:{err}"[:64], {}
            except Exception as err:
                return "failed", f"FILTER_ERROR:{type(err).__name__}", {}
            if _is_permission_filter(flt):
                if not ok:
                    permission_denied = True
            elif not ok:
                return "not_executable", "FILTER_NOT_MATCHED", {}
        if permission_denied:
            return "permission_denied", "FILTER_PERMISSION_DENIED", {}
        params = derived_event.get_extra("parsed_params")
        return "ok", "", dict(params) if isinstance(params, dict) else {}

    async def execute_command(
        self,
        *,
        job: dict[str, Any],
        source: dict[str, Any],
        command: str,
        args: str = "",
        expires_at: int,
    ) -> dict[str, Any]:
        started = self.runtime.clock()
        t_mono = time.monotonic()
        await self.catalog.ensure_fresh()
        norm_cmd = (command or "").strip().lstrip("/")
        stable_key = f"command:{job['id']}:{norm_cmd}:{args.strip()}"
        live_event = (
            self.runtime.event_registry.get(job["scope"], source["external_id"])
            if self.runtime.event_registry is not None
            else None
        )
        if live_event is None:
            return self._save_action(
                stable_key=stable_key,
                job_id=job["id"],
                scope=job["scope"],
                source_evidence_id=source["id"],
                source_external_id=source["external_id"],
                capability_kind="command",
                plugin_name="",
                target_name=norm_cmd,
                handler_full_name="",
                is_write_op=False,
                state="event_unavailable",
                reason_code="EVENT_UNAVAILABLE",
                plugin_replied=False,
                plugin_stopped=False,
                receipt=None,
                duration_ms=0,
                detail={},
                expires_at=expires_at,
            )

        cfg = self._effective_config(job["scope"], live_event)
        _, visible_cmds = self.catalog.visible_for_session(cfg)
        matches = [
            c
            for c in visible_cmds
            if norm_cmd.lower() == c.effective_command.lower()
            or norm_cmd.lower() in {a.lower() for a in c.aliases}
        ]
        if not matches:
            return self._save_action(
                stable_key=stable_key,
                job_id=job["id"],
                scope=job["scope"],
                source_evidence_id=source["id"],
                source_external_id=source["external_id"],
                capability_kind="command",
                plugin_name="",
                target_name=norm_cmd,
                handler_full_name="",
                is_write_op=False,
                state="not_executable",
                reason_code="COMMAND_NOT_FOUND",
                plugin_replied=False,
                plugin_stopped=False,
                receipt=None,
                duration_ms=0,
                detail={},
                expires_at=expires_at,
            )
        if len(matches) != 1 or matches[0].has_conflict:
            return self._save_action(
                stable_key=stable_key,
                job_id=job["id"],
                scope=job["scope"],
                source_evidence_id=source["id"],
                source_external_id=source["external_id"],
                capability_kind="command",
                plugin_name=matches[0].plugin_name,
                target_name=norm_cmd,
                handler_full_name="",
                is_write_op=False,
                state="not_executable",
                reason_code="COMMAND_AMBIGUOUS",
                plugin_replied=False,
                plugin_stopped=False,
                receipt=None,
                duration_ms=0,
                detail={"candidate_handlers": [m.handler_full_name for m in matches]},
                expires_at=expires_at,
            )

        entry = matches[0]
        if entry.is_qqadmin_recall:
            return self._save_action(
                stable_key=stable_key,
                job_id=job["id"],
                scope=job["scope"],
                source_evidence_id=source["id"],
                source_external_id=source["external_id"],
                capability_kind="command",
                plugin_name=entry.plugin_name,
                target_name=entry.effective_command,
                handler_full_name=entry.handler_full_name,
                is_write_op=True,
                state="blocked",
                reason_code="USE_QQADMIN_RECALL_TOOL",
                plugin_replied=False,
                plugin_stopped=False,
                receipt=None,
                duration_ms=0,
                detail={},
                expires_at=expires_at,
            )

        handler_meta = self._find_handler_by_full_name(entry.handler_full_name)
        if handler_meta is None or not getattr(handler_meta, "enabled", True):
            return self._save_action(
                stable_key=stable_key,
                job_id=job["id"],
                scope=job["scope"],
                source_evidence_id=source["id"],
                source_external_id=source["external_id"],
                capability_kind="command",
                plugin_name=entry.plugin_name,
                target_name=entry.effective_command,
                handler_full_name=entry.handler_full_name,
                is_write_op=False,
                state="not_executable",
                reason_code="HANDLER_NOT_FOUND",
                plugin_replied=False,
                plugin_stopped=False,
                receipt=None,
                duration_ms=0,
                detail={},
                expires_at=expires_at,
            )

        cmd_line = f"{entry.effective_command} {args.strip()}".strip() if args and args.strip() else entry.effective_command
        _, _, plugins_name = _session_allowed_plugins(cfg, self.catalog._star_map())
        derived_event = DerivedCommandEvent(
            live_event,
            derived_chain=[_make_plain_component(cmd_line)],
            message_str=cmd_line,
            plugins_name=plugins_name,
        )
        f_state, f_reason, parsed_params = self._verify_filters(
            handler_meta=handler_meta,
            derived_event=derived_event,
            cfg=cfg,
        )
        if f_state != "ok":
            elapsed = max(int((time.monotonic() - t_mono) * 1000), max(0, self.runtime.clock() - started))
            return self._save_action(
                stable_key=stable_key,
                job_id=job["id"],
                scope=job["scope"],
                source_evidence_id=source["id"],
                source_external_id=source["external_id"],
                capability_kind="command",
                plugin_name=entry.plugin_name,
                target_name=entry.effective_command,
                handler_full_name=entry.handler_full_name,
                is_write_op=False,
                state=f_state,
                reason_code=f_reason,
                plugin_replied=False,
                plugin_stopped=derived_event.is_stopped(),
                receipt=None,
                duration_ms=elapsed,
                detail={},
                expires_at=expires_at,
            )

        (replied, stopped, reply_texts, error_text), sent_payloads = await self._invoke_handler_isolated(
            derived_event=derived_event,
            handler_meta=handler_meta,
            parsed_params=parsed_params,
        )
        for payload in sent_payloads:
            await live_event.send(payload)
        elapsed = max(int((time.monotonic() - t_mono) * 1000), max(0, self.runtime.clock() - started))
        final_state = "failed" if error_text else "succeeded"
        return self._save_action(
            stable_key=stable_key,
            job_id=job["id"],
            scope=job["scope"],
            source_evidence_id=source["id"],
            source_external_id=source["external_id"],
            capability_kind="command",
            plugin_name=entry.plugin_name,
            target_name=entry.effective_command,
            handler_full_name=entry.handler_full_name,
            is_write_op=False,
            state=final_state,
            reason_code="HANDLER_ERROR" if error_text else "OK",
            plugin_replied=replied,
            plugin_stopped=stopped,
            receipt={"reply_texts": reply_texts} if reply_texts else None,
            duration_ms=elapsed,
            detail={"reply_texts": reply_texts, "do_not_repeat": replied, "error": error_text},
            expires_at=expires_at,
        )

    def _is_cross_scope_reply_id(self, scope: str, reply_id: str) -> bool:
        conn = self.runtime.repository.connection
        other_ev = conn.execute(
            "SELECT scope FROM yy_evidence WHERE external_id=? AND scope!=? LIMIT 1",
            (reply_id, scope),
        ).fetchone()
        if other_ev is not None:
            return True
        if conn.execute("SELECT 1 FROM sqlite_master WHERE name='yy_outbound_message_ids'").fetchone():
            other_out = conn.execute(
                "SELECT scope FROM yy_outbound_message_ids WHERE message_id=? AND scope!=? LIMIT 1",
                (reply_id, scope),
            ).fetchone()
            if other_out is not None:
                return True
        return False

    def _check_local_reply_target_state(
        self, scope: str, reply_id: str, *, source_external_id: str
    ) -> tuple[str, str | None]:
        if self._is_cross_scope_reply_id(scope, reply_id):
            return ("invalid", "CROSS_SCOPE_TARGET")
        conn = self.runtime.repository.connection
        prior_target = conn.execute(
            "SELECT state FROM yy_host_capability_actions "
            "WHERE scope=? AND capability_kind='qqadmin_recall' AND target_name=? "
            "AND source_external_id!=? AND state IN ('succeeded','uncertain') "
            "ORDER BY updated_at DESC LIMIT 1",
            (scope, reply_id, source_external_id),
        ).fetchone()
        if prior_target is not None:
            if prior_target["state"] == "succeeded":
                return ("invalid", "TARGET_INVALIDATED_OR_RETRACTED")
            return ("invalid", "TARGET_RECALL_UNCERTAIN")

        active_here = False
        ev_row = conn.execute(
            "SELECT status FROM yy_evidence WHERE scope=? AND external_id=? "
            "ORDER BY ingest_seq DESC LIMIT 1",
            (scope, reply_id),
        ).fetchone()
        if ev_row is not None:
            if ev_row["status"] != "active":
                return ("invalid", "TARGET_INVALIDATED_OR_RETRACTED")
            active_here = True

        if conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='yy_outbound_message_ids'"
        ).fetchone():
            om_row = conn.execute(
                "SELECT om.state AS om_state, s.state AS speech_state "
                "FROM yy_outbound_message_ids om "
                "LEFT JOIN yy_speeches s ON s.id=om.speech_id "
                "WHERE om.scope=? AND om.message_id=? LIMIT 1",
                (scope, reply_id),
            ).fetchone()
            if om_row is not None:
                if om_row["om_state"] not in ("submitted", "confirmed") or (
                    om_row["speech_state"] is not None
                    and om_row["speech_state"] not in ("submitted", "confirmed")
                ):
                    return ("invalid", "TARGET_INVALIDATED_OR_RETRACTED")
                active_here = True

        att_row = conn.execute(
            "SELECT s.state FROM yy_delivery_attempts a "
            "JOIN yy_speeches s ON s.id=a.speech_id "
            "WHERE s.scope=? AND a.message_id=? LIMIT 1",
            (scope, reply_id),
        ).fetchone()
        if att_row is not None:
            if att_row["state"] not in ("submitted", "confirmed"):
                return ("invalid", "TARGET_INVALIDATED_OR_RETRACTED")
            active_here = True

        sp_row = conn.execute(
            "SELECT state FROM yy_speeches WHERE scope=? AND message_id=? LIMIT 1",
            (scope, reply_id),
        ).fetchone()
        if sp_row is not None:
            if sp_row["state"] not in ("submitted", "confirmed"):
                return ("invalid", "TARGET_INVALIDATED_OR_RETRACTED")
            active_here = True

        return ("active", None) if active_here else ("unknown", None)

    async def _verify_recall_target_valid(
        self,
        *,
        scope: str,
        reply_id: str,
        source_external_id: str,
        live_event: Any,
    ) -> tuple[bool, str | None, dict[str, Any]]:
        local_status, local_reason = self._check_local_reply_target_state(
            scope, reply_id, source_external_id=source_external_id
        )
        if local_status == "invalid":
            return (False, local_reason, {"verification": "local_ledger"})

        bot = getattr(live_event, "bot", None)
        get_msg_fn = getattr(bot, "get_msg", None) if bot is not None else None
        if not callable(get_msg_fn):
            api = getattr(bot, "api", None) if bot is not None else None
            get_msg_fn = getattr(api, "get_msg", None) if api is not None else None

        if callable(get_msg_fn):
            try:
                resp = await asyncio.wait_for(get_msg_fn(message_id=int(reply_id)), timeout=3.0)
            except (asyncio.TimeoutError, TimeoutError):
                return (False, "TARGET_VALIDITY_UNVERIFIED", {"verification": "get_msg_timeout"})
            except Exception as exc:
                msg = str(exc).lower()
                retcode = getattr(exc, "retcode", None)
                if (retcode is not None and retcode != 0) or any(
                    tok in msg
                    for tok in (
                        "not found",
                        "不存在",
                        "recalled",
                        "撤回",
                        "deleted",
                        "invalid",
                        "actionfailed",
                        "failed",
                    )
                ):
                    return (
                        False,
                        "TARGET_INVALIDATED_OR_RETRACTED",
                        {"verification": "get_msg_error", "error": str(exc)[:200]},
                    )
                return (
                    False,
                    "TARGET_VALIDITY_UNVERIFIED",
                    {"verification": "get_msg_exception", "error": str(exc)[:200]},
                )

            if not isinstance(resp, dict):
                return (False, "TARGET_INVALIDATED_OR_RETRACTED", {"verification": "get_msg_empty"})
            retcode = resp.get("retcode")
            if resp.get("status") == "failed" or (retcode is not None and int(retcode) != 0):
                return (False, "TARGET_INVALIDATED_OR_RETRACTED", {"verification": "get_msg_failed"})
            data = resp["data"] if isinstance(resp.get("data"), dict) else resp
            if not isinstance(data, dict) or not data:
                return (False, "TARGET_INVALIDATED_OR_RETRACTED", {"verification": "get_msg_empty"})
            if (
                data.get("deleted")
                or data.get("recalled")
                or str(data.get("status") or "").lower()
                in {"deleted", "recalled", "retracted", "invalid"}
            ):
                return (False, "TARGET_INVALIDATED_OR_RETRACTED", {"verification": "get_msg_deleted"})

            expected_group_id = ""
            if callable(getattr(live_event, "get_group_id", None)):
                expected_group_id = str(live_event.get_group_id() or "").strip()
            if not expected_group_id:
                try:
                    expected_group_id = str(ScopeKey.parse(scope).conversation_id)
                except ValueError:
                    expected_group_id = ""

            msg_type = data.get("message_type")
            if msg_type is not None and str(msg_type).strip().lower() != "group":
                return (False, "CROSS_SCOPE_TARGET", {"verification": "get_msg_wrong_type"})

            raw_group_id = data.get("group_id")
            if raw_group_id is not None and str(raw_group_id).strip():
                if str(raw_group_id).strip() != expected_group_id:
                    return (False, "CROSS_SCOPE_TARGET", {"verification": "get_msg_wrong_group"})
            elif local_status != "active":
                return (False, "TARGET_VALIDITY_UNVERIFIED", {"verification": "get_msg_missing_group"})

            resp_msg_id = str(data.get("message_id") or "").strip()
            resp_real_id = str(data.get("real_id") or "").strip()
            if resp_msg_id or resp_real_id:
                if resp_msg_id != reply_id and resp_real_id != reply_id:
                    return (
                        False,
                        "TARGET_INVALIDATED_OR_RETRACTED",
                        {"verification": "get_msg_id_mismatch"},
                    )
            elif local_status != "active":
                return (False, "TARGET_VALIDITY_UNVERIFIED", {"verification": "get_msg_missing_id"})
            return (True, None, {"verification": "get_msg"})

        if local_status == "active":
            return (True, None, {"verification": "local_ledger"})
        return (False, "TARGET_VALIDITY_UNVERIFIED", {"verification": "no_positive_proof"})

    async def execute_qqadmin_recall(
        self,
        *,
        job: dict[str, Any],
        source: dict[str, Any],
        confirm_reply: bool,
        expires_at: int,
    ) -> dict[str, Any]:
        started = self.runtime.clock()
        t_mono = time.monotonic()
        scope = job["scope"]
        live_event = (
            self.runtime.event_registry.get(scope, source["external_id"])
            if self.runtime.event_registry is not None
            else None
        )
        # Inspect reply component if live event present; use stable dedup key
        reply_comp = None
        reply_id = ""
        if live_event is not None and callable(getattr(live_event, "get_messages", None)):
            reply_comp = next((c for c in live_event.get_messages() if _is_reply_component(c)), None)
            if reply_comp is not None:
                reply_id = str(getattr(reply_comp, "id", "") or "").strip()

        stable_key = f"qqadmin_recall:{scope}:{source['external_id']}:{reply_id or 'no_reply'}"
        existing = self._check_existing_action(stable_key, is_write_op=True)
        if existing is not None:
            return existing

        # Also protect cross-job replay on the same scope + target reply_id
        if reply_id:
            prior_same_target = self.runtime.repository.connection.execute(
                "SELECT stable_key FROM yy_host_capability_actions "
                "WHERE scope=? AND capability_kind='qqadmin_recall' AND source_external_id=? AND target_name=? AND state IN ('succeeded','uncertain') LIMIT 1",
                (scope, source["external_id"], reply_id),
            ).fetchone()
            if prior_same_target is not None:
                reused = self._check_existing_action(prior_same_target["stable_key"], is_write_op=True)
                if reused is not None:
                    return reused

        if live_event is None:
            prior_for_source = self.runtime.repository.connection.execute(
                "SELECT stable_key FROM yy_host_capability_actions "
                "WHERE scope=? AND capability_kind='qqadmin_recall' AND source_external_id=? "
                "ORDER BY updated_at DESC LIMIT 1",
                (scope, source["external_id"]),
            ).fetchone()
            if prior_for_source is not None:
                reused = self._check_existing_action(prior_for_source["stable_key"], is_write_op=True)
                if reused is not None:
                    return reused
            return self._save_action(
                stable_key=stable_key,
                job_id=job["id"],
                scope=scope,
                source_evidence_id=source["id"],
                source_external_id=source["external_id"],
                capability_kind="qqadmin_recall",
                plugin_name="astrbot_plugin_qqadmin",
                target_name=reply_id or "撤回",
                handler_full_name="",
                is_write_op=True,
                state="event_unavailable",
                reason_code="EVENT_UNAVAILABLE",
                plugin_replied=False,
                plugin_stopped=False,
                receipt=None,
                duration_ms=0,
                detail={},
                expires_at=expires_at,
            )

        if not confirm_reply or reply_comp is None or not reply_id or not reply_id.isdigit():
            return self._save_action(
                stable_key=stable_key,
                job_id=job["id"],
                scope=scope,
                source_evidence_id=source["id"],
                source_external_id=source["external_id"],
                capability_kind="qqadmin_recall",
                plugin_name="astrbot_plugin_qqadmin",
                target_name=reply_id or "missing_reply",
                handler_full_name="",
                is_write_op=True,
                state="blocked",
                reason_code="CLARIFICATION_REQUIRED",
                plugin_replied=False,
                plugin_stopped=False,
                receipt=None,
                duration_ms=0,
                detail={"needs_clarification": True},
                expires_at=expires_at,
            )

        if self._is_cross_scope_reply_id(scope, reply_id):
            return self._save_action(
                stable_key=stable_key,
                job_id=job["id"],
                scope=scope,
                source_evidence_id=source["id"],
                source_external_id=source["external_id"],
                capability_kind="qqadmin_recall",
                plugin_name="astrbot_plugin_qqadmin",
                target_name=reply_id,
                handler_full_name="",
                is_write_op=True,
                state="not_executable",
                reason_code="CROSS_SCOPE_TARGET",
                plugin_replied=False,
                plugin_stopped=False,
                receipt=None,
                duration_ms=0,
                detail={},
                expires_at=expires_at,
            )

        await self.catalog.ensure_fresh()
        cfg = self._effective_config(scope, live_event)
        recall_entry = self.catalog.find_qqadmin_recall(cfg)
        handler_meta = (
            self._find_handler_by_full_name(recall_entry.handler_full_name)
            if recall_entry is not None
            else None
        )
        if recall_entry is None or handler_meta is None or not getattr(handler_meta, "enabled", True):
            return self._save_action(
                stable_key=stable_key,
                job_id=job["id"],
                scope=scope,
                source_evidence_id=source["id"],
                source_external_id=source["external_id"],
                capability_kind="qqadmin_recall",
                plugin_name="astrbot_plugin_qqadmin",
                target_name=reply_id,
                handler_full_name=recall_entry.handler_full_name if recall_entry else "",
                is_write_op=True,
                state="not_executable",
                reason_code="QQADMIN_RECALL_UNAVAILABLE",
                plugin_replied=False,
                plugin_stopped=False,
                receipt=None,
                duration_ms=0,
                detail={},
                expires_at=expires_at,
            )

        target_ok, target_reason, target_detail = await self._verify_recall_target_valid(
            scope=scope,
            reply_id=reply_id,
            source_external_id=source["external_id"],
            live_event=live_event,
        )
        if not target_ok:
            elapsed = max(
                int((time.monotonic() - t_mono) * 1000),
                max(0, self.runtime.clock() - started),
            )
            return self._save_action(
                stable_key=stable_key,
                job_id=job["id"],
                scope=scope,
                source_evidence_id=source["id"],
                source_external_id=source["external_id"],
                capability_kind="qqadmin_recall",
                plugin_name=recall_entry.plugin_name,
                target_name=reply_id,
                handler_full_name=recall_entry.handler_full_name,
                is_write_op=True,
                state="not_executable",
                reason_code=target_reason or "TARGET_VALIDITY_UNVERIFIED",
                plugin_replied=False,
                plugin_stopped=False,
                receipt=None,
                duration_ms=elapsed,
                detail=target_detail,
                expires_at=expires_at,
            )

        # Persist 'running' state before irreversible external write
        self._save_action(
            stable_key=stable_key,
            job_id=job["id"],
            scope=scope,
            source_evidence_id=source["id"],
            source_external_id=source["external_id"],
            capability_kind="qqadmin_recall",
            plugin_name=recall_entry.plugin_name,
            target_name=reply_id,
            handler_full_name=recall_entry.handler_full_name,
            is_write_op=True,
            state="running",
            reason_code="DISPATCHING",
            plugin_replied=False,
            plugin_stopped=False,
            receipt=None,
            duration_ms=0,
            detail={"command": recall_entry.effective_command},
            expires_at=expires_at,
        )

        # Strictly construct derived chain: [real Reply, Plain(effective_command)], stripping all At
        derived_chain = [
            _normalize_reply_component(reply_comp),
            _make_plain_component(recall_entry.effective_command),
        ]
        bot_proxy = _SingleDeleteBotProxy(getattr(live_event, "bot", None), reply_id)
        _, _, plugins_name = _session_allowed_plugins(cfg, self.catalog._star_map())
        derived_event = DerivedCommandEvent(
            live_event,
            derived_chain=derived_chain,
            message_str=recall_entry.effective_command,
            plugins_name=plugins_name,
            bot_override=bot_proxy,
        )

        f_state, f_reason, parsed_params = self._verify_filters(
            handler_meta=handler_meta,
            derived_event=derived_event,
            cfg=cfg,
        )
        if f_state != "ok":
            elapsed = max(int((time.monotonic() - t_mono) * 1000), max(0, self.runtime.clock() - started))
            return self._save_action(
                stable_key=stable_key,
                job_id=job["id"],
                scope=scope,
                source_evidence_id=source["id"],
                source_external_id=source["external_id"],
                capability_kind="qqadmin_recall",
                plugin_name=recall_entry.plugin_name,
                target_name=reply_id,
                handler_full_name=recall_entry.handler_full_name,
                is_write_op=True,
                state=f_state,
                reason_code=f_reason,
                plugin_replied=False,
                plugin_stopped=derived_event.is_stopped(),
                receipt=None,
                duration_ms=elapsed,
                detail={"command": recall_entry.effective_command},
                expires_at=expires_at,
            )

        (replied, stopped, reply_texts, error_text), sent_payloads = await self._invoke_handler_isolated(
            derived_event=derived_event,
            handler_meta=handler_meta,
            parsed_params=parsed_params,
        )

        elapsed = max(int((time.monotonic() - t_mono) * 1000), max(0, self.runtime.clock() - started))

        if bot_proxy.outcome == "succeeded":
            for payload in sent_payloads:
                await live_event.send(payload)
            return self._save_action(
                stable_key=stable_key,
                job_id=job["id"],
                scope=scope,
                source_evidence_id=source["id"],
                source_external_id=source["external_id"],
                capability_kind="qqadmin_recall",
                plugin_name=recall_entry.plugin_name,
                target_name=reply_id,
                handler_full_name=recall_entry.handler_full_name,
                is_write_op=True,
                state="succeeded",
                reason_code="OK",
                plugin_replied=replied,
                plugin_stopped=stopped,
                receipt=bot_proxy.receipt,
                duration_ms=elapsed,
                detail={
                    "command": recall_entry.effective_command,
                    "reply_texts": reply_texts,
                    "do_not_repeat": replied,
                    "delete_calls": bot_proxy.called_count,
                },
                expires_at=expires_at,
            )

        if bot_proxy.outcome == "uncertain":
            # Do not echo misleading "我无权撤回" text generated by QQAdmin on timeout
            return self._save_action(
                stable_key=stable_key,
                job_id=job["id"],
                scope=scope,
                source_evidence_id=source["id"],
                source_external_id=source["external_id"],
                capability_kind="qqadmin_recall",
                plugin_name=recall_entry.plugin_name,
                target_name=reply_id,
                handler_full_name=recall_entry.handler_full_name,
                is_write_op=True,
                state="uncertain",
                reason_code="PLATFORM_TIMEOUT_UNCERTAIN",
                plugin_replied=False,
                plugin_stopped=stopped,
                receipt=None,
                duration_ms=elapsed,
                detail={
                    "command": recall_entry.effective_command,
                    "error": bot_proxy.error_detail,
                    "delete_calls": bot_proxy.called_count,
                },
                expires_at=expires_at,
            )

        if bot_proxy.outcome == "failed":
            for payload in sent_payloads:
                await live_event.send(payload)
            return self._save_action(
                stable_key=stable_key,
                job_id=job["id"],
                scope=scope,
                source_evidence_id=source["id"],
                source_external_id=source["external_id"],
                capability_kind="qqadmin_recall",
                plugin_name=recall_entry.plugin_name,
                target_name=reply_id,
                handler_full_name=recall_entry.handler_full_name,
                is_write_op=True,
                state="failed",
                reason_code="PLATFORM_FAILED",
                plugin_replied=replied,
                plugin_stopped=stopped,
                receipt=None,
                duration_ms=elapsed,
                detail={
                    "command": recall_entry.effective_command,
                    "reply_texts": reply_texts,
                    "do_not_repeat": replied,
                    "error": bot_proxy.error_detail,
                    "delete_calls": bot_proxy.called_count,
                },
                expires_at=expires_at,
            )

        # delete_msg was NOT called: permission wrapper / filter / generator rejected
        if replied or stopped:
            for payload in sent_payloads:
                await live_event.send(payload)
            return self._save_action(
                stable_key=stable_key,
                job_id=job["id"],
                scope=scope,
                source_evidence_id=source["id"],
                source_external_id=source["external_id"],
                capability_kind="qqadmin_recall",
                plugin_name=recall_entry.plugin_name,
                target_name=reply_id,
                handler_full_name=recall_entry.handler_full_name,
                is_write_op=True,
                state="permission_denied",
                reason_code="PERMISSION_DENIED",
                plugin_replied=replied,
                plugin_stopped=stopped,
                receipt=None,
                duration_ms=elapsed,
                detail={
                    "command": recall_entry.effective_command,
                    "reply_texts": reply_texts,
                    "do_not_repeat": replied,
                },
                expires_at=expires_at,
            )

        return self._save_action(
            stable_key=stable_key,
            job_id=job["id"],
            scope=scope,
            source_evidence_id=source["id"],
            source_external_id=source["external_id"],
            capability_kind="qqadmin_recall",
            plugin_name=recall_entry.plugin_name,
            target_name=reply_id,
            handler_full_name=recall_entry.handler_full_name,
            is_write_op=True,
            state="not_executable",
            reason_code="HANDLER_NOOP_OR_FILTERED",
            plugin_replied=False,
            plugin_stopped=stopped,
            receipt=None,
            duration_ms=elapsed,
            detail={"error": error_text},
            expires_at=expires_at,
        )
