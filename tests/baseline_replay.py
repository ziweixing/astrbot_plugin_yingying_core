"""Repeatable offline baseline replay harness for Batch 0.

Runs fixed synthetic QQ Official / OneBot scenarios through the real plugin
assembly, runtime, memory, media, reminder, and delivery ledgers without any
live AstrBot host, network calls, or production/backup user data.
"""

from __future__ import annotations

import argparse
import ast
import asyncio
import hashlib
import json
import re
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import time as stdlib_time
from collections.abc import Callable
from contextlib import ExitStack, asynccontextmanager
from copy import deepcopy
from datetime import datetime
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

from PIL import Image

if __package__ in (None, ""):
    _repo_parent = str(Path(__file__).resolve().parents[2])
    if _repo_parent not in sys.path:
        sys.path.insert(0, _repo_parent)

from astrbot_plugin_yingying_core import assembly_plugin
from astrbot_plugin_yingying_core.activity_view import read_activity, read_turn_diagnostics
from astrbot_plugin_yingying_core.adapters import plugin_http
from astrbot_plugin_yingying_core.contracts import Actor, ScopeKey
from astrbot_plugin_yingying_core.delivery import Receipt
from astrbot_plugin_yingying_core.mvp0 import MVP0Profile
from astrbot_plugin_yingying_core.person import PersonService
from astrbot_plugin_yingying_core.store import Repository, StoreError

FIXTURE_PATH = Path(__file__).parent / "fixtures" / "batch0_baseline_scenarios.json"
PLUGIN_ROOT = Path(__file__).resolve().parents[1]
OFFICIAL_PLATFORM_MODULE = (
    "astrbot.core.platform.sources.qqofficial.qqofficial_platform_adapter"
)
OFFICIAL_EVENT_MODULE = (
    "astrbot.core.platform.sources.qqofficial.qqofficial_message_event"
)
ONEBOT_PLATFORM_MODULE = (
    "astrbot.core.platform.sources.aiocqhttp.aiocqhttp_platform_adapter"
)
ONEBOT_EVENT_MODULE = (
    "astrbot.core.platform.sources.aiocqhttp.aiocqhttp_message_event"
)
MEDIA_UTILS_MODULE = "astrbot.core.utils.media_utils"

_UUID_RE = re.compile(
    r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}", re.I
)
_PLUGIN_CLASS_CACHE = None


def load_plugin_class():
    """Compile YingyingCore from main.py without importing the live AstrBot host."""
    global _PLUGIN_CLASS_CACHE
    if _PLUGIN_CLASS_CACHE is not None:
        return _PLUGIN_CLASS_CACHE
    source = PLUGIN_ROOT / "main.py"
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
        "time": stdlib_time,
        "Path": Path,
        "__package__": "astrbot_plugin_yingying_core",
    }
    exec(
        compile(ast.Module(body=[definition], type_ignores=[]), str(source), "exec"),
        namespace,
    )
    _PLUGIN_CLASS_CACHE = namespace["YingyingCore"]
    return _PLUGIN_CLASS_CACHE


class FakeClock:
    """Deterministic UTC millisecond clock shared across assembled plugin services."""

    def __init__(self, origin_ms: int):
        self._now_ms = int(origin_ms)

    def now_ms(self) -> int:
        return self._now_ms

    def time_ns(self) -> int:
        return self._now_ms * 1_000_000

    def advance(self, delta_ms: int, runtime=None) -> int:
        self._now_ms += int(delta_ms)
        _ = runtime
        return self._now_ms

    def time_module(self):
        return SimpleNamespace(time_ns=self.time_ns, time=lambda: self._now_ms / 1000)


def load_fixture() -> dict:
    return json.loads(FIXTURE_PATH.read_text(encoding="utf-8"))


def migration_manifest() -> dict:
    files = sorted((PLUGIN_ROOT / "migrations").glob("[0-9][0-9][0-9]_*.sql"))
    digest = hashlib.sha256()
    items = []
    for item in files:
        file_sha = hashlib.sha256(item.read_bytes()).hexdigest()
        digest.update((item.name + ":" + file_sha + "\n").encode("utf-8"))
        items.append({"name": item.name, "sha256": file_sha})
    return {
        "count": len(files),
        "first": files[0].name if files else None,
        "last": files[-1].name if files else None,
        "manifest_sha256": digest.hexdigest(),
        "files": items,
    }


class ScriptedHTTP:
    """Offline aiohttp.ClientSession replacement recording every model wire payload."""

    def __init__(
        self,
        clock: FakeClock,
        *,
        step_ms: int = 120,
        endpoint: str = "https://fixture.example/v1/chat/completions",
    ):
        self.clock = clock
        self.step_ms = step_ms
        self.endpoint = endpoint
        self.queue: list[dict | Callable[[dict], dict]] = []
        self.requests: list[dict] = []

    def push_text(self, text: str, *, model: str = "deepseek-flash", tokens: int = 25):
        self.queue.append({"status": 200, "content": text, "model": model, "tokens": tokens})

    def push_json(self, obj: dict, *, model: str = "deepseek-flash", tokens: int = 25):
        self.push_text(json.dumps(obj, ensure_ascii=False), model=model, tokens=tokens)

    def push_tool_call(
        self,
        *,
        call_id: str,
        name: str,
        arguments: dict,
        model: str = "deepseek-flash",
        tokens: int = 25,
    ):
        self.queue.append(
            {
                "status": 200,
                "content": None,
                "extra_message": {
                    "tool_calls": [
                        {
                            "id": call_id,
                            "type": "function",
                            "function": {
                                "name": name,
                                "arguments": json.dumps(arguments, ensure_ascii=False),
                            },
                        }
                    ]
                },
                "model": model,
                "tokens": tokens,
            }
        )

    def push_http_status(self, status: int):
        self.queue.append({"status": status})

    def push_handler(self, fn: Callable[[dict], dict]):
        self.queue.append(fn)

    def session_factory(self):
        parent = self

        class FakeResponse:
            def __init__(self, spec: dict):
                self.status = spec.get("status", 200)
                self._spec = spec
                self.content = self

            async def __aenter__(self):
                return self

            async def __aexit__(self, *_):
                return False

            async def read(self, _limit):
                message = {
                    "role": "assistant",
                    "content": self._spec.get("content"),
                    **(self._spec.get("extra_message") or {}),
                }
                return json.dumps(
                    {
                        "model": self._spec.get("model", "deepseek-flash"),
                        "usage": {"total_tokens": self._spec.get("tokens", 25)},
                        "choices": [{"message": message}],
                    },
                    ensure_ascii=False,
                ).encode("utf-8")

        class FakeClientSession:
            def __init__(self, **kwargs):
                assert kwargs.get("trust_env") is False

            async def __aenter__(self):
                return self

            async def __aexit__(self, *_):
                return False

            def post(self, endpoint, *, json, headers, allow_redirects):
                assert endpoint == parent.endpoint
                assert headers["Authorization"] == "Bearer fixture-key"
                assert allow_redirects is False
                parent.clock.advance(parent.step_ms)
                parent.requests.append(deepcopy(json))
                if not parent.queue:
                    spec = {"status": 200, "content": "ok"}
                else:
                    nxt = parent.queue.pop(0)
                    spec = nxt(json) if callable(nxt) else nxt
                return FakeResponse(spec)

        return FakeClientSession


def inspect_prompt_locations(payload: dict) -> dict:
    """Inspect where persona, M4 rules, history, memory, media, and recent blocks land."""
    messages = payload.get("messages") or []
    system_text = messages[0].get("content", "") if messages and messages[0].get("role") == "system" else ""
    current_msg = messages[-1] if messages else {}
    current_text = current_msg.get("content", "")
    if not isinstance(current_text, str):
        current_text = json.dumps(current_text, ensure_ascii=False)
    middle = messages[1:-1] if len(messages) >= 2 else []
    memory_msgs = [
        m.get("content", "")
        for m in middle
        if m.get("role") == "user"
        and isinstance(m.get("content"), str)
        and m.get("content", "").startswith("Scoped memory notes")
    ]
    image_msgs = [
        m.get("content", "")
        for m in middle
        if m.get("role") == "user"
        and isinstance(m.get("content"), str)
        and "以下是按原消息位置排列的图片资料和派生观察" in m.get("content", "")
    ]
    media_msgs = [
        m.get("content", "")
        for m in middle
        if m.get("role") == "user"
        and isinstance(m.get("content"), str)
        and "以下是视频或音频资料及带时间的派生观察" in m.get("content", "")
    ]
    history_msgs = [
        m
        for m in middle
        if not (
            m.get("role") == "user"
            and isinstance(m.get("content"), str)
            and (
                m.get("content", "").startswith("Scoped memory notes")
                or "以下是按原消息位置排列的图片资料和派生观察" in m.get("content", "")
                or "以下是视频或音频资料及带时间的派生观察" in m.get("content", "")
            )
        )
    ]
    current_duplicated = False
    if "当前会话近期消息（用户内容，仅作交流背景）：\n" in current_text and "\n当前消息：\n" in current_text:
        recent_part, tail_part = current_text.split("\n当前消息：\n", 1)
        tail_stripped = tail_part.strip()
        if tail_stripped and tail_stripped in recent_part:
            current_duplicated = True
    tools = [
        t.get("function", {}).get("name")
        for t in (payload.get("tools") or [])
        if isinstance(t, dict)
    ]
    return {
        "model": payload.get("model"),
        "message_count": len(messages),
        "tools_offered": tools,
        "has_response_format": "response_format" in payload,
        "has_thinking_param": "thinking" in payload,
        "system_has_persona": "trusted fixture persona" in system_text,
        "system_has_m4_instruction": "根据当前场景决定是否自然参与" in system_text,
        "history_message_count": len(history_msgs),
        "history_has_submitted_tag": any(
            "[本地发送记录：仅提交，未确认送达" in (m.get("content") or "")
            for m in history_msgs
            if isinstance(m.get("content"), str)
        ),
        "has_memory_notes_msg": bool(memory_msgs),
        "memory_notes_has_reflection": any(
            "reflection:" in item for item in memory_msgs
        ),
        "memory_notes_has_source_scope": any(
            "来源场景：" in item for item in memory_msgs
        ),
        "has_image_context_msg": bool(image_msgs),
        "has_temporal_media_context_msg": bool(media_msgs),
        "current_has_verified_person_id": "Verified internal person ID:" in current_text,
        "current_has_own_recent_block": "你（盈盈）最近发过的话" in current_text,
        "current_has_uncertain_mark": "已提交未确认送达" in current_text,
        "current_has_works_block": "你的近期作品（最新版）：" in current_text,
        "current_has_recent_messages_block": "当前会话近期消息（用户内容，仅作交流背景）：" in current_text,
        "current_has_current_block": "\n当前消息：\n" in current_text,
        "current_message_duplicated_in_recent": current_duplicated,
        "current_has_reply_marker": "，引用消息 " in current_text,
    }


def make_official_event(
    message_id: str,
    sends: list,
    *,
    client,
    text: str = "hello",
    group: str = "group-456",
    actor: str = "user-openid",
    private: bool = False,
    directed: bool = True,
    parts: list | None = None,
    fail: bool = False,
    clock: FakeClock | None = None,
    send_step_ms: int = 40,
):
    Plain = type("Plain", (), {"text": text})
    At = type("At", (), {"qq": "qq_official"})

    async def send(self, message):
        if clock is not None:
            clock.advance(send_step_ms)
        entry = {
            "channel": "qq_official_event",
            "message_id": message_id,
            "text": (
                message
                if isinstance(message, str)
                else message.get("text", str(message))
                if isinstance(message, dict)
                else str(message)
            ),
        }
        if isinstance(message, dict):
            entry["payload"] = message
        sends.append(entry)
        if fail:
            raise TimeoutError("fixture ambiguous")

    if parts is None:
        resolved_parts = [Plain()] if (private or not directed) else [Plain(), At()]
    else:
        resolved_parts = parts
    cls = type(
        "QQOfficialMessageEvent",
        (),
        {
            "__module__": OFFICIAL_EVENT_MODULE,
            "get_platform_id": lambda s: "official",
            "get_message_type": lambda s: SimpleNamespace(
                name="FRIEND_MESSAGE" if private else "GROUP_MESSAGE"
            ),
            "get_group_id": lambda s: group,
            "get_sender_id": lambda s: actor,
            "get_self_id": lambda s: "qq_official",
            "get_messages": lambda s: resolved_parts,
            "get_message_str": lambda s: text,
            "is_at_or_wake_command": directed,
            "message_obj": SimpleNamespace(message_id=message_id),
            "bot": client,
            "send": send,
            "stop_event": lambda s: setattr(s, "stopped_by_plugin", True),
            "is_stopped": lambda s: getattr(s, "stopped_by_plugin", False),
            "set_extra": lambda s, key, value: None,
            "get_extra": lambda s, key: None,
        },
    )
    obj = cls()
    obj.stopped_by_plugin = False
    return obj


def make_onebot_event(
    message_id: str,
    sends: list,
    *,
    client,
    text: str = "你好",
    group: str = "group-456",
    actor: str = "member-a",
    sender_name: str = "成员甲",
    self_id: str = "bot-2",
    directed: bool = True,
    private: bool = False,
    parts: list | None = None,
    fail: bool = False,
    clock: FakeClock | None = None,
    send_step_ms: int = 40,
):
    Plain = type("Plain", (), {"text": text})
    At = type("At", (), {"qq": self_id})

    async def send(self, value):
        if clock is not None:
            clock.advance(send_step_ms)
        entry = {
            "channel": "aiocqhttp_event",
            "message_id": message_id,
            "text": (
                value
                if isinstance(value, str)
                else value.get("text", str(value))
                if isinstance(value, dict)
                else str(value)
            ),
        }
        if isinstance(value, dict):
            entry["payload"] = value
        sends.append(entry)
        if fail:
            raise TimeoutError("fixture ambiguous")

    if parts is None:
        resolved_parts = [Plain()] if (private or not directed) else [Plain(), At()]
    else:
        resolved_parts = parts
    cls = type(
        "AiocqhttpMessageEvent",
        (),
        {
            "__module__": ONEBOT_EVENT_MODULE,
            "get_platform_id": lambda s: "napcat",
            "get_self_id": lambda s: self_id,
            "get_sender_id": lambda s: actor,
            "get_sender_name": lambda s: sender_name,
            "get_group_id": lambda s: group,
            "get_message_type": lambda s: SimpleNamespace(
                name="FRIEND_MESSAGE" if private else "GROUP_MESSAGE"
            ),
            "get_messages": lambda s: resolved_parts,
            "get_message_str": lambda s: text,
            "message_obj": SimpleNamespace(message_id=message_id, raw_message={}),
            "bot": client,
            "send": send,
            "is_stopped": lambda s: getattr(s, "stopped_by_plugin", False),
            "stop_event": lambda s: setattr(s, "stopped_by_plugin", True),
            "set_extra": lambda s, k, v: None,
            "get_extra": lambda s, k: None,
        },
    )
    obj = cls()
    obj.stopped_by_plugin = False
    return obj


class ReplayHarness:
    """Isolated per-scenario runtime/plugin builder with fake adapters and clock."""

    def __init__(self, workdir: Path, fixture: dict):
        self.workdir = workdir
        self.fixture = fixture
        self.cfg = fixture["fixed_model_config"]
        origin_ms = int(datetime.fromisoformat(fixture["clock_origin_iso"]).timestamp() * 1000)
        self.clock = FakeClock(origin_ms)
        self.http = ScriptedHTTP(
            self.clock,
            step_ms=fixture["timing_steps_ms"]["model_call_ms"],
            endpoint=self.cfg["endpoint"],
        )
        self.official_client = object()
        self.onebot_client = object()
        self.context_sends: list[dict] = []
        self.event_sends: list[dict] = []
        self.context_send_fail = False
        self._stack = ExitStack()
        self.plugin = None
        self.runtime = None
        self.official_platform = None
        self.onebot_platform = None

    def _install_patches(self):
        for mod_name in (
            OFFICIAL_PLATFORM_MODULE,
            OFFICIAL_EVENT_MODULE,
            ONEBOT_PLATFORM_MODULE,
            ONEBOT_EVENT_MODULE,
        ):
            self._stack.enter_context(
                patch.dict(sys.modules, {mod_name: SimpleNamespace(__file__=__file__)})
            )
        self._stack.enter_context(
            patch.object(assembly_plugin, "time", self.clock.time_module())
        )
        self._stack.enter_context(
            patch.object(plugin_http.aiohttp, "ClientSession", self.http.session_factory())
        )

    def install_local_media_resolver(self, allowed_types: set[str]):
        class LocalResolver:
            def __init__(self, ref, *, media_type):
                assert media_type in allowed_types
                self.ref = ref

            @asynccontextmanager
            async def as_path(self):
                yield SimpleNamespace(path=Path(self.ref))

        self._stack.enter_context(
            patch.dict(
                sys.modules,
                {
                    MEDIA_UTILS_MODULE: SimpleNamespace(
                        MediaResolver=LocalResolver,
                        DownloadFileHTTPError=type(
                            "DownloadFileHTTPError", (RuntimeError,), {}
                        ),
                    )
                },
            )
        )

    async def start(
        self,
        *,
        m4_groups: tuple[str, ...] = (),
        napcat_m4_groups: tuple[str, ...] = (),
        napcat_self_account: str = "bot-2",
        napcat_groups: tuple[str, ...] = ("group-456",),
        enable_napcat: bool = False,
        m5_enabled: bool = False,
        memory_enabled: bool = False,
        unlimited: bool = False,
        vision: bool = False,
        ffmpeg_tools: tuple[str, str] | None = None,
        asr_audio: bool = False,
        scene_prompts_enabled: bool = False,
        scene_prompts: dict[str, str] | None = None,
        m4_batch_enabled: bool = False,
        m4_wait_enabled: bool = False,
        m4_batch_window_ms: int | None = None,
        m4_batch_max_messages: int | None = None,
        m4_wait_max_ms: int | None = None,
        m4_background_pending_limit: int | None = None,
        memory_extraction_v2_enabled: bool = False,
        self_experience_enabled: bool = False,
        memory_recall_relax_enabled: bool = False,
        memory_recall_window_days: int | None = None,
        rolling_summary_enabled: bool = False,
        rolling_summary_trigger_messages: int | None = None,
        rolling_summary_keep_recent: int | None = None,
        rolling_summary_ttl_hours: int | None = None,
        qq_quote_enabled: bool = False,
        qq_quote_mode: str | None = None,
        multi_segment_delivery_enabled: bool = False,
        casual_bubble_split_enabled: bool = False,
        casual_bubble_max_segments: int | None = None,
        typing_simulation_enabled: bool = False,
        typing_delay_max_ms: int | None = None,
        qq_emoji_enabled: bool = False,
        qq_emoji_allowed_scopes: tuple[str, ...] = (),
        qq_voice_enabled: bool = False,
        audience_isolation_enabled: bool = False,
        link_preread_enabled: bool = False,
        link_preread_allowed_scopes: tuple[str, ...] = (),
        link_preread_daily_limit: int | None = None,
        autonomous_share_mode: str | None = None,
        autonomous_share_allowed_scopes: tuple[str, ...] = (),
        share_quiet_hours_start: int | None = None,
        share_quiet_hours_end: int | None = None,
        share_followup_window_ms: int | None = None,
        group_expression_enabled: bool = False,
        group_expression_max_phrases: int | None = None,
        reminder_confirm_card_enabled: bool = False,
        reminder_draft_ttl_ms: int | None = None,
        memory_management_view_enabled: bool = False,
        autonomous_interest_v1_enabled: bool = False,
        autonomous_interest_help_scope: str | None = None,
    ):
        self._install_patches()
        self.workdir.mkdir(parents=True, exist_ok=True)
        (self.workdir / "persona").write_text("trusted fixture persona", encoding="utf-8")
        (self.workdir / "delete").write_text("[]", encoding="utf-8")
        conn_payload = {
            "provider_id": self.cfg["provider_id"],
            "model": self.cfg["model"],
            "endpoint": self.cfg["endpoint"],
            "api_key": "fixture-key",
            "timeout_seconds": 10,
        }
        (self.workdir / "connection").write_text(json.dumps(conn_payload), encoding="utf-8")
        profile_data = {
            "version": "mvp0-plugin-qq-v1",
            "owned_scope": "official/app-123/group/group-456",
            "qq_group_allowlist": list(
                dict.fromkeys(["group-456", "group-789", *napcat_groups, *napcat_m4_groups])
            ),
            "m4_enabled": bool(m4_groups or napcat_m4_groups),
            "m4_groups": list(m4_groups) if (m4_groups or napcat_m4_groups) else [],
            "m5_enabled": m5_enabled,
            "database_path": str(self.workdir / "runtime.db"),
            "provider_id": self.cfg["provider_id"],
            "model": self.cfg["model"],
            "persona_path": str(self.workdir / "persona"),
            "persona_sha256": hashlib.sha256(b"trusted fixture persona").hexdigest(),
            "deletion_manifest_path": str(self.workdir / "delete"),
            "cutover_manifest_path": str(self.workdir / "cutover"),
            "connection_path": str(self.workdir / "connection"),
            "daily_limit": self.cfg["daily_limit"],
            "token_limits_disabled": unlimited,
            "max_http_attempts": self.cfg["max_http_attempts"],
            "max_send_attempts": self.cfg["max_send_attempts"],
            "history_rounds": self.cfg["history_rounds"],
            "isolation": "existing_instance",
            "memory_enabled": memory_enabled,
            "memory_maintenance_limit": 10000 if memory_enabled else 0,
        }
        if (m4_groups or napcat_m4_groups) and not m4_groups:
            profile_data["m4_groups"] = ["group-456"]
        if enable_napcat:
            profile_data["additional_qq_accounts"] = [
                {
                    "platform_instance": "napcat",
                    "self_account": napcat_self_account,
                    "groups": list(napcat_groups),
                    "m4_groups": list(napcat_m4_groups),
                }
            ]
        if vision:
            v_conn = {
                "provider_id": "vision-provider",
                "model": self.cfg["vision_model"],
                "endpoint": self.cfg["endpoint"],
                "api_key": "fixture-key",
                "timeout_seconds": 10,
            }
            v_path = self.workdir / "vision-conn"
            v_path.write_text(json.dumps(v_conn), encoding="utf-8")
            profile_data["vision"] = {
                "provider_id": "vision-provider",
                "model": self.cfg["vision_model"],
                "connection_path": str(v_path),
            }
        if asr_audio:
            for kind in ("asr", "audio"):
                a_conn = {
                    "provider_id": f"{kind}-provider",
                    "model": self.cfg[f"{kind}_model"],
                    "endpoint": self.cfg["endpoint"],
                    "api_key": "fixture-key",
                    "timeout_seconds": 10,
                }
                a_path = self.workdir / f"{kind}-conn"
                a_path.write_text(json.dumps(a_conn), encoding="utf-8")
                profile_data[kind] = {
                    "provider_id": f"{kind}-provider",
                    "model": self.cfg[f"{kind}_model"],
                    "connection_path": str(a_path),
                }
        if ffmpeg_tools is not None:
            profile_data["ffmpeg_path"] = ffmpeg_tools[0]
            profile_data["ffprobe_path"] = ffmpeg_tools[1]
        if scene_prompts_enabled:
            profile_data["scene_prompts_enabled"] = True
        if scene_prompts:
            profile_data["scene_prompts"] = dict(scene_prompts)
        if m4_batch_enabled:
            profile_data["m4_batch_enabled"] = True
        if m4_wait_enabled:
            profile_data["m4_wait_enabled"] = True
        if m4_batch_window_ms is not None:
            profile_data["m4_batch_window_ms"] = int(m4_batch_window_ms)
        if m4_batch_max_messages is not None:
            profile_data["m4_batch_max_messages"] = int(m4_batch_max_messages)
        if m4_wait_max_ms is not None:
            profile_data["m4_wait_max_ms"] = int(m4_wait_max_ms)
        if m4_background_pending_limit is not None:
            profile_data["m4_background_pending_limit"] = int(m4_background_pending_limit)
        if memory_extraction_v2_enabled:
            profile_data["memory_extraction_v2_enabled"] = True
        if self_experience_enabled:
            profile_data["self_experience_enabled"] = True
        if memory_recall_relax_enabled:
            profile_data["memory_recall_relax_enabled"] = True
        if memory_recall_window_days is not None:
            profile_data["memory_recall_window_days"] = int(memory_recall_window_days)
        if rolling_summary_enabled:
            profile_data["rolling_summary_enabled"] = True
        if rolling_summary_trigger_messages is not None:
            profile_data["rolling_summary_trigger_messages"] = int(
                rolling_summary_trigger_messages
            )
        if rolling_summary_keep_recent is not None:
            profile_data["rolling_summary_keep_recent"] = int(
                rolling_summary_keep_recent
            )
        if rolling_summary_ttl_hours is not None:
            profile_data["rolling_summary_ttl_hours"] = int(rolling_summary_ttl_hours)
        if qq_quote_enabled:
            profile_data["qq_quote_enabled"] = True
        if qq_quote_mode is not None:
            profile_data["qq_quote_mode"] = str(qq_quote_mode)
        if multi_segment_delivery_enabled:
            profile_data["multi_segment_delivery_enabled"] = True
        if casual_bubble_split_enabled:
            profile_data["casual_bubble_split_enabled"] = True
        if casual_bubble_max_segments is not None:
            profile_data["casual_bubble_max_segments"] = int(casual_bubble_max_segments)
        if typing_simulation_enabled:
            profile_data["typing_simulation_enabled"] = True
        if typing_delay_max_ms is not None:
            profile_data["typing_delay_max_ms"] = int(typing_delay_max_ms)
        if qq_emoji_enabled:
            profile_data["qq_emoji_enabled"] = True
        if qq_emoji_allowed_scopes:
            profile_data["qq_emoji_allowed_scopes"] = list(qq_emoji_allowed_scopes)
        if qq_voice_enabled:
            profile_data["qq_voice_enabled"] = True
        if audience_isolation_enabled:
            profile_data["audience_isolation_enabled"] = True
        if link_preread_enabled:
            profile_data["link_preread_enabled"] = True
        if link_preread_allowed_scopes:
            profile_data["link_preread_allowed_scopes"] = list(link_preread_allowed_scopes)
        if link_preread_daily_limit is not None:
            profile_data["link_preread_daily_limit"] = int(link_preread_daily_limit)
        if autonomous_share_mode is not None:
            profile_data["autonomous_share_mode"] = str(autonomous_share_mode)
        if autonomous_share_allowed_scopes:
            profile_data["autonomous_share_allowed_scopes"] = list(
                autonomous_share_allowed_scopes
            )
        if share_quiet_hours_start is not None:
            profile_data["share_quiet_hours_start"] = int(share_quiet_hours_start)
        if share_quiet_hours_end is not None:
            profile_data["share_quiet_hours_end"] = int(share_quiet_hours_end)
        if share_followup_window_ms is not None:
            profile_data["share_followup_window_ms"] = int(share_followup_window_ms)
        if group_expression_enabled:
            profile_data["group_expression_enabled"] = True
        if group_expression_max_phrases is not None:
            profile_data["group_expression_max_phrases"] = int(
                group_expression_max_phrases
            )
        if reminder_confirm_card_enabled:
            profile_data["reminder_confirm_card_enabled"] = True
        if reminder_draft_ttl_ms is not None:
            profile_data["reminder_draft_ttl_ms"] = int(reminder_draft_ttl_ms)
        if memory_management_view_enabled:
            profile_data["memory_management_view_enabled"] = True
        if autonomous_interest_v1_enabled:
            profile_data["autonomous_interest_v1_enabled"] = True
        if autonomous_interest_help_scope is not None:
            profile_data["autonomous_interest_help_scope"] = str(
                autonomous_interest_help_scope
            )

        profile_path = self.workdir / "profile.json"
        profile_obj = MVP0Profile.model_validate_json(json.dumps(profile_data))
        profile_path.write_text(profile_obj.model_dump_json(), encoding="utf-8")

        OfficialPlatform = type(
            "Platform",
            (),
            {
                "__module__": OFFICIAL_PLATFORM_MODULE,
                "appid": "app-123",
                "get_client": lambda s: self.official_client,
                "remember_session_scene": lambda s, grp, scene: setattr(
                    s, "last_scene", (grp, scene)
                ),
                "meta": lambda s: SimpleNamespace(id="official"),
            },
        )
        OneBotPlatform = type(
            "AiocqhttpAdapter",
            (),
            {
                "__module__": ONEBOT_PLATFORM_MODULE,
                "get_client": lambda s: self.onebot_client,
                "meta": lambda s: SimpleNamespace(id="napcat"),
            },
        )
        official_platform = OfficialPlatform()
        onebot_platform = OneBotPlatform()
        self.official_platform = official_platform
        self.onebot_platform = onebot_platform

        async def send_message(session, chain):
            self.clock.advance(self.fixture["timing_steps_ms"]["send_ms"])
            self.context_sends.append(
                {
                    "channel": "context.send_message",
                    "session": session,
                    "chain": chain,
                }
            )
            if self.context_send_fail:
                raise TimeoutError("context send failed")
            return True

        context = SimpleNamespace(
            get_platform_inst=lambda name: (
                official_platform
                if name == "official"
                else onebot_platform
                if name == "napcat"
                else None
            ),
            send_message=send_message,
            get_config=lambda: {},
        )
        runtime, binding, deletions, probe = assembly_plugin.assemble_plugin_mvp0(
            context, profile_path
        )
        runtime.transport.chain_factory = lambda text: text
        runtime.transport.session_factory = lambda scope: (
            scope.platform_instance,
            scope.conversation_type,
            scope.conversation_id,
        )
        runtime.transport.notice_chain_factory = lambda text, member: {
            "at_member": member,
            "text": text,
        }
        plugin = load_plugin_class()(context, {"enabled": True})
        plugin.bind_runtime(
            runtime, binding, deletion_manifest=deletions, legacy_writer_probe=probe
        )
        await plugin.initialize()
        if runtime.background is not None:
            runtime.background.cancel()
            await asyncio.gather(runtime.background, return_exceptions=True)
        self.plugin = plugin
        self.runtime = runtime
        return runtime, plugin

    async def drain(self, *, catch_store_error: bool = False) -> list[str]:
        errors = []
        assert self.runtime is not None
        while True:
            pending = self.runtime.repository.connection.execute(
                "SELECT MIN(due_at) FROM yy_jobs WHERE kind IN ('ingress','proactive') "
                "AND state='pending' AND due_at>?",
                (self.clock.now_ms(),),
            ).fetchone()[0]
            if pending is not None:
                self.clock.advance(pending - self.clock.now_ms() + 10, self.runtime)
            try:
                ran = await self.runtime.run_next()
            except StoreError as error:
                if not catch_store_error:
                    raise
                errors.append(error.code)
                ran = True
            if not ran:
                break
        return errors

    async def close(self):
        try:
            if self.plugin is not None:
                await self.plugin.terminate()
        finally:
            self._stack.close()


def _summarize_scenario(
    scenario_id: str,
    spec: dict,
    harness: ReplayHarness,
    *,
    findings: dict | None = None,
) -> dict:
    runtime = harness.runtime
    assert runtime is not None
    diag = read_turn_diagnostics(runtime, limit=None)
    outbound = [
        *[
            {
                "channel": item["channel"],
                "message_id": item["message_id"],
                "chars": len(item["text"]),
                "preview": item["text"][:80],
            }
            for item in harness.event_sends
        ],
        *[
            {
                "channel": item["channel"],
                "session": list(item["session"]),
                "chars": len(item["chain"]["text"] if isinstance(item["chain"], dict) else item["chain"]),
                "preview": (item["chain"]["text"] if isinstance(item["chain"], dict) else item["chain"])[:80],
                "at_member": item["chain"].get("at_member") if isinstance(item["chain"], dict) else None,
            }
            for item in harness.context_sends
        ],
    ]
    return {
        "scenario_id": scenario_id,
        "title": spec["title"],
        "adapter": spec.get("adapter"),
        "status": "ok",
        "model_call_count": len(harness.http.requests),
        "prompt_locations": [inspect_prompt_locations(req) for req in harness.http.requests],
        "first_visible_latency_ms": [
            turn["first_visible_latency_ms"]
            for turn in reversed(diag["turns"])
            if turn["first_visible_latency_ms"] is not None
        ],
        "m4_decisions": [
            {
                "external_id": turn["external_id"],
                "decision": turn["m4_decision"],
                "reason_code": turn["reason_code"],
            }
            for turn in reversed(diag["turns"])
            if turn["job_kind"] == "proactive"
        ],
        "reply_targets": [
            turn["reply_target"] for turn in reversed(diag["turns"])
        ],
        "speech_states": [
            {
                "external_id": turn["external_id"],
                "outcome": turn["outcome"],
                "reason_code": turn["reason_code"],
                "speech_state": turn["speech"]["state"] if turn["speech"] else None,
                "segment_count": turn["speech"]["segment_count"] if turn["speech"] else 0,
            }
            for turn in reversed(diag["turns"])
        ],
        "outbound_messages": outbound,
        "activity_turn_summary": diag["summary"],
        "activity_turns": diag["turns"],
        "activity_notifications": diag["notifications"],
        "findings": findings or {},
    }


async def _run_s01(workdir: Path, fixture: dict) -> dict:
    spec = fixture["scenarios"]["S01_private_chat"]
    harness = ReplayHarness(workdir, fixture)
    try:
        runtime, plugin = await harness.start()
        turn0, turn1 = spec["turns"]
        harness.http.push_text(turn0["scripted_reply"])
        await plugin.ingress_event(
            make_official_event(
                turn0["external_id"],
                harness.event_sends,
                client=harness.official_client,
                text=turn0["text"],
                actor=turn0["actor_id"],
                private=True,
                clock=harness.clock,
            )
        )
        await harness.drain()
        queued_snapshot = read_turn_diagnostics(runtime, limit=None)["turns"][0]
        send0 = await runtime.send_next()
        attempt_id = runtime.repository.connection.execute(
            "SELECT id FROM yy_delivery_attempts WHERE speech_id=?",
            (send0["id"],),
        ).fetchone()[0]
        confirmed = await runtime.delivery.record_receipt(
            Receipt(
                command_id="s01-confirm-1",
                attempt_id=attempt_id,
                scope=spec["scope"],
                kind="confirmed",
                occurred_at=harness.clock.now_ms(),
                platform_message_id=spec["confirm_first_receipt"]["platform_message_id"],
            )
        )
        harness.clock.advance(1000, runtime)
        harness.http.push_text(turn1["scripted_reply"])
        await plugin.ingress_event(
            make_official_event(
                turn1["external_id"],
                harness.event_sends,
                client=harness.official_client,
                text=turn1["text"],
                actor=turn1["actor_id"],
                private=True,
                clock=harness.clock,
            )
        )
        await harness.drain()
        send1 = await runtime.send_next()
        return _summarize_scenario(
            "S01_private_chat",
            spec,
            harness,
            findings={
                "pre_send_outcome": queued_snapshot["outcome"],
                "first_send_state": send0["state"],
                "first_confirmed_state": confirmed["state"],
                "second_send_state": send1["state"],
                "round2_duplicated_current_in_recent": inspect_prompt_locations(
                    harness.http.requests[1]
                )["current_message_duplicated_in_recent"],
            },
        )
    finally:
        await harness.close()


async def _run_s02(workdir: Path, fixture: dict) -> dict:
    spec = fixture["scenarios"]["S02_multi_user_group_m4"]
    harness = ReplayHarness(workdir, fixture)
    try:
        runtime, plugin = await harness.start(
            enable_napcat=True, napcat_m4_groups=("group-456",)
        )
        for turn in spec["turns"]:
            if turn.get("advance_ms"):
                harness.clock.advance(turn["advance_ms"], runtime)
            if turn.get("expect_blocked_by") == "PROACTIVE_CIRCUIT_OPEN":
                runtime.delivery.set_proactive_breaker_enabled(True)
                for _ in range(3):
                    harness.clock.advance(1000, runtime)
                    runtime.delivery.record_proactive_outcome(
                        spec["scope"], succeeded=False, reason="PROACTIVE_REJECTED"
                    )
            if "scripted_decision" in turn:
                harness.http.push_json(turn["scripted_decision"])
            await plugin.ingress_event(
                make_onebot_event(
                    turn["external_id"],
                    harness.event_sends,
                    client=harness.onebot_client,
                    text=turn["text"],
                    actor=turn["actor_id"],
                    sender_name=turn["sender_name"],
                    directed=turn["directed"],
                    clock=harness.clock,
                )
            )
            await harness.drain()
            await runtime.send_next()
        return _summarize_scenario(
            "S02_multi_user_group_m4",
            spec,
            harness,
            findings={"cooldown_blocked_before_model": len(harness.http.requests) == 2},
        )
    finally:
        await harness.close()


async def _run_s03(workdir: Path, fixture: dict) -> dict:
    spec = fixture["scenarios"]["S03_short_burst_flood"]
    harness = ReplayHarness(workdir, fixture)
    try:
        runtime, plugin = await harness.start(
            m4_groups=("group-456",), m4_batch_enabled=True
        )
        step = fixture["timing_steps_ms"]["burst_interval_ms"]
        for item in spec["burst_messages"]:
            harness.clock.advance(step, runtime)
            await plugin.ingress_event(
                make_official_event(
                    item["external_id"],
                    harness.event_sends,
                    client=harness.official_client,
                    text=item["text"],
                    actor=item["actor_id"],
                    directed=False,
                    clock=harness.clock,
                )
            )
        harness.http.push_json(spec["burst_decision"])
        await harness.drain()
        burst_send = await runtime.send_next()
        # Reset proactive admission timestamp to test direct preemption of queued proactive speech.
        runtime.repository.connection.execute(
            "UPDATE yy_speech_admissions SET admitted_at=admitted_at-1300000"
        )
        harness.clock.advance(5000, runtime)
        pair = spec["preempt_pair"]
        harness.http.push_json(pair["proactive"]["decision"])
        await plugin.ingress_event(
            make_official_event(
                pair["proactive"]["external_id"],
                harness.event_sends,
                client=harness.official_client,
                text=pair["proactive"]["text"],
                actor=pair["proactive"]["actor_id"],
                directed=False,
                clock=harness.clock,
            )
        )
        await harness.drain()
        harness.http.push_text(pair["direct"]["reply"])
        await plugin.ingress_event(
            make_official_event(
                pair["direct"]["external_id"],
                harness.event_sends,
                client=harness.official_client,
                text=pair["direct"]["text"],
                actor=pair["direct"]["actor_id"],
                directed=True,
                clock=harness.clock,
            )
        )
        await harness.drain()
        direct_send = await runtime.send_next()
        assert await runtime.send_next() is None
        return _summarize_scenario(
            "S03_short_burst_flood",
            spec,
            harness,
            findings={
                "burst_5_merged_into_one_call": inspect_prompt_locations(
                    harness.http.requests[0]
                )["current_has_recent_messages_block"],
                "burst_send_state": burst_send["state"],
                "direct_send_state": direct_send["state"],
                "queued_proactive_stale_count": runtime.repository.connection.execute(
                    "SELECT COUNT(*) FROM yy_speeches WHERE purpose='proactive' AND state='stale'"
                ).fetchone()[0],
            },
        )
    finally:
        await harness.close()


async def _run_s04(workdir: Path, fixture: dict) -> dict:
    spec = fixture["scenarios"]["S04_at_mention_and_model_failure"]
    harness = ReplayHarness(workdir, fixture)
    try:
        runtime, plugin = await harness.start(m4_groups=("group-456",))
        # 1. Successful @ direct turn
        harness.http.push_text(spec["direct_ok"]["reply"])
        await plugin.ingress_event(
            make_official_event(
                spec["direct_ok"]["external_id"],
                harness.event_sends,
                client=harness.official_client,
                text=spec["direct_ok"]["text"],
                directed=True,
                clock=harness.clock,
            )
        )
        await harness.drain()
        ok_send = await runtime.send_next()

        # 2. Host slash command passes through untouched
        cmd_ev = make_official_event(
            spec["host_command"]["external_id"],
            harness.event_sends,
            client=harness.official_client,
            text=spec["host_command"]["text"],
            directed=True,
            clock=harness.clock,
        )
        await plugin.ingress_event(cmd_ev)
        await harness.drain()

        # 3. Malformed M4 JSON fails closed
        harness.http.push_text(spec["m4_malformed"]["raw_content"])
        await plugin.ingress_event(
            make_official_event(
                spec["m4_malformed"]["external_id"],
                harness.event_sends,
                client=harness.official_client,
                text=spec["m4_malformed"]["text"],
                directed=False,
                clock=harness.clock,
            )
        )
        m4_errors = await harness.drain(catch_store_error=True)

        # 4. HTTP 500 model error
        harness.http.push_http_status(spec["http_500"]["http_status"])
        await plugin.ingress_event(
            make_official_event(
                spec["http_500"]["external_id"],
                harness.event_sends,
                client=harness.official_client,
                text=spec["http_500"]["text"],
                directed=True,
                clock=harness.clock,
            )
        )
        http_errors = await harness.drain(catch_store_error=True)

        # 5. Queued -> transport timeout -> uncertain (no replay)
        harness.http.push_text(spec["queued_then_uncertain"]["reply"])
        await plugin.ingress_event(
            make_official_event(
                spec["queued_then_uncertain"]["external_id"],
                harness.event_sends,
                client=harness.official_client,
                text=spec["queued_then_uncertain"]["text"],
                directed=True,
                fail=True,
                clock=harness.clock,
            )
        )
        await harness.drain()
        queued_before_send = read_turn_diagnostics(runtime, limit=1)["turns"][0]["outcome"]
        uncertain_send = await runtime.send_next()
        retry_send = await runtime.send_next()

        # 6. Leave one enqueued speech unsent so queued state is visible in final summary
        harness.http.push_text(spec["queued_pending"]["reply"])
        await plugin.ingress_event(
            make_official_event(
                spec["queued_pending"]["external_id"],
                harness.event_sends,
                client=harness.official_client,
                text=spec["queued_pending"]["text"],
                directed=True,
                clock=harness.clock,
            )
        )
        await harness.drain()
        return _summarize_scenario(
            "S04_at_mention_and_model_failure",
            spec,
            harness,
            findings={
                "direct_ok_state": ok_send["state"],
                "host_command_passed_through": not cmd_ev.stopped_by_plugin,
                "m4_malformed_errors": m4_errors,
                "http_500_errors": http_errors,
                "pre_send_queued_outcome": queued_before_send,
                "uncertain_send_state": uncertain_send["state"],
                "second_send_attempt_result": retry_send,
                "end_queued_outcome": read_turn_diagnostics(runtime, limit=1)["turns"][0]["outcome"],
            },
        )
    finally:
        await harness.close()


def _inspect_entry_handler(entry_index: int = -1, question: str | None = None, call_id: str = "inspect-1"):
    from astrbot_plugin_yingying_core.images import OVERVIEW

    q = question or OVERVIEW

    def _fn(payload: dict) -> dict:
        entries = []
        for msg in payload.get("messages") or []:
            content = msg.get("content")
            if isinstance(content, str) and "以下是按原消息位置排列的图片资料" in content:
                entries = json.loads(content.split("\n", 1)[1])
                break
        target_id = entries[entry_index]["image_id"]
        return {
            "status": 200,
            "content": None,
            "extra_message": {
                "tool_calls": [
                    {
                        "id": call_id,
                        "type": "function",
                        "function": {
                            "name": "inspect_image",
                            "arguments": json.dumps(
                                {"image_id": target_id, "question": q},
                                ensure_ascii=False,
                            ),
                        },
                    }
                ]
            },
            "model": "deepseek-flash",
            "tokens": 25,
        }

    return _fn


async def _run_s05(workdir: Path, fixture: dict) -> dict:
    spec = fixture["scenarios"]["S05_image_message"]
    harness = ReplayHarness(workdir, fixture)
    harness.install_local_media_resolver({"image"})
    img1 = workdir / "split.png"
    img2 = workdir / "blue.png"
    workdir.mkdir(parents=True, exist_ok=True)
    im1 = Image.new("RGB", (10, 6), (193, 30, 42))
    im1.paste((26, 48, 225), (5, 0, 10, 6))
    im1.save(img1)
    Image.new("RGB", (6, 6), (26, 48, 225)).save(img2)
    PartImg1 = type("Image", (), {"file": str(img1), "url": None})
    PartImg2 = type("Image", (), {"file": str(img2), "url": None})

    try:
        runtime, plugin = await harness.start(
            enable_napcat=True,
            napcat_m4_groups=("group-456",),
            vision=True,
            unlimited=True,
        )
        priv = spec["private_image"]
        harness.http.push_handler(_inspect_entry_handler(0, call_id="s05-priv"))
        harness.http.push_text(priv["vision_overview"], model=harness.cfg["vision_model"])
        harness.http.push_text(priv["chat_reply"])
        await plugin.ingress_event(
            make_official_event(
                priv["external_id"],
                harness.event_sends,
                client=harness.official_client,
                text="",
                private=True,
                directed=True,
                parts=[PartImg1()],
                clock=harness.clock,
            )
        )
        await harness.drain()
        s1 = await runtime.send_next()

        grp = spec["group_mixed"]
        harness.http.push_handler(_inspect_entry_handler(0, call_id="s05-grp-0"))
        harness.http.push_text(grp["vision_overviews"][0], model=harness.cfg["vision_model"])
        harness.http.push_handler(_inspect_entry_handler(1, call_id="s05-grp-1"))
        harness.http.push_text(grp["vision_overviews"][1], model=harness.cfg["vision_model"])
        harness.http.push_text(grp["chat_reply"])
        Plain = type("Plain", (), {"text": grp["text"]})
        At = type("At", (), {"qq": "bot-2"})
        await plugin.ingress_event(
            make_onebot_event(
                grp["external_id"],
                harness.event_sends,
                client=harness.onebot_client,
                text=grp["text"],
                actor=grp["actor_id"],
                sender_name=grp["sender_name"],
                directed=True,
                parts=[At(), PartImg1(), Plain(), PartImg2()],
                clock=harness.clock,
            )
        )
        await harness.drain()
        s2 = await runtime.send_next()
        return _summarize_scenario(
            "S05_image_message",
            spec,
            harness,
            findings={
                "private_send_state": s1["state"],
                "group_send_state": s2["state"],
                "vision_call_count": runtime.repository.connection.execute(
                    "SELECT COUNT(*) FROM yy_model_calls WHERE profile='m1-vision-v1'"
                ).fetchone()[0],
            },
        )
    finally:
        await harness.close()


async def _run_s06(workdir: Path, fixture: dict) -> dict:
    spec = fixture["scenarios"]["S06_old_message_reply"]
    harness = ReplayHarness(workdir, fixture)
    try:
        runtime, plugin = await harness.start(
            enable_napcat=True, napcat_m4_groups=("group-456",)
        )
        for msg in spec["messages"]:
            harness.clock.advance(5000, runtime)
            parts = None
            if msg.get("reply_to"):
                Reply = type(
                    "Reply",
                    (),
                    {"id": msg["reply_to"], "sender_id": msg["reply_to_sender"]},
                )
                Plain = type("Plain", (), {"text": msg["text"]})
                At = type("At", (), {"qq": "bot-2"})
                parts = [Reply(), Plain(), At()]
            if "decision" in msg:
                harness.http.push_json(msg["decision"])
            elif "scripted_reply" in msg:
                harness.http.push_text(msg["scripted_reply"])
            await plugin.ingress_event(
                make_onebot_event(
                    msg["external_id"],
                    harness.event_sends,
                    client=harness.onebot_client,
                    text=msg["text"],
                    actor=msg["actor_id"],
                    sender_name=msg["sender_name"],
                    directed=msg["directed"],
                    parts=parts,
                    clock=harness.clock,
                )
            )
            if msg is spec["messages"][0]:
                # Archive the first message as passive context without prompting.
                runtime.repository.connection.execute(
                    "UPDATE yy_jobs SET state='cancelled',reason_code='TEST_ARCHIVE' WHERE kind='proactive'"
                )
            else:
                await harness.drain()
                await runtime.send_next()
        obs = runtime.repository.connection.execute(
            "SELECT o.reply_to, o.reply_to_self FROM yy_message_observations o "
            "JOIN yy_evidence e ON e.id=o.evidence_id WHERE e.external_id='s06-reply-1'"
        ).fetchone()
        return _summarize_scenario(
            "S06_old_message_reply",
            spec,
            harness,
            findings={
                "stored_reply_to": obs["reply_to"],
                "stored_reply_to_self": bool(obs["reply_to_self"]),
                "prompt_has_reply_marker": inspect_prompt_locations(
                    harness.http.requests[-1]
                )["current_has_reply_marker"],
                "outbound_uses_native_quote_segment": False,
            },
        )
    finally:
        await harness.close()


async def _run_s07(workdir: Path, fixture: dict) -> dict:
    spec = fixture["scenarios"]["S07_evidence_revocation"]
    harness = ReplayHarness(workdir, fixture)
    try:
        runtime, plugin = await harness.start()
        db = runtime.repository.connection
        # Subcase A: revoke after enqueue, before send_next
        q_item = spec["queued_revoke"]
        harness.http.push_text(q_item["reply"])
        await plugin.ingress_event(
            make_official_event(
                q_item["external_id"],
                harness.event_sends,
                client=harness.official_client,
                text=q_item["text"],
                directed=True,
                clock=harness.clock,
            )
        )
        await harness.drain()
        ev_q = db.execute(
            "SELECT id, scope, revision FROM yy_evidence WHERE external_id=?",
            (q_item["external_id"],),
        ).fetchone()
        await runtime.evidence.tombstone(
            command_id="s07-tombstone-q",
            scope=ev_q["scope"],
            evidence_id=ev_q["id"],
            expected_revision=ev_q["revision"],
        )
        blocked_send = await runtime.send_next()
        stale_state = db.execute(
            "SELECT state FROM yy_speeches WHERE cause_id=?",
            ("ingress:" + ev_q["id"],),
        ).fetchone()[0]

        # Subcase B: revoke after send, verify excluded from subsequent history
        h_item = spec["history_revoke"]
        harness.http.push_text(h_item["reply"])
        await plugin.ingress_event(
            make_official_event(
                h_item["external_id"],
                harness.event_sends,
                client=harness.official_client,
                text=h_item["text"],
                directed=True,
                clock=harness.clock,
            )
        )
        await harness.drain()
        await runtime.send_next()
        ev_h = db.execute(
            "SELECT id, scope, revision FROM yy_evidence WHERE external_id=?",
            (h_item["external_id"],),
        ).fetchone()
        await runtime.evidence.tombstone(
            command_id="s07-tombstone-h",
            scope=ev_h["scope"],
            evidence_id=ev_h["id"],
            expected_revision=ev_h["revision"],
        )

        a_item = spec["after_revoke"]
        harness.http.push_text(a_item["reply"])
        await plugin.ingress_event(
            make_official_event(
                a_item["external_id"],
                harness.event_sends,
                client=harness.official_client,
                text=a_item["text"],
                directed=True,
                clock=harness.clock,
            )
        )
        await harness.drain()
        await runtime.send_next()
        last_prompt_dump = json.dumps(harness.http.requests[-1], ensure_ascii=False)

        # Subcase C: revoke BEFORE run_next executes -> source_revoked without model call
        pre_item = spec["before_run_revoke"]
        await plugin.ingress_event(
            make_official_event(
                pre_item["external_id"],
                harness.event_sends,
                client=harness.official_client,
                text=pre_item["text"],
                directed=True,
                clock=harness.clock,
            )
        )
        ev_pre = db.execute(
            "SELECT id, scope, revision FROM yy_evidence WHERE external_id=?",
            (pre_item["external_id"],),
        ).fetchone()
        await runtime.evidence.tombstone(
            command_id="s07-tombstone-pre",
            scope=ev_pre["scope"],
            evidence_id=ev_pre["id"],
            expected_revision=ev_pre["revision"],
        )
        await harness.drain()
        return _summarize_scenario(
            "S07_evidence_revocation",
            spec,
            harness,
            findings={
                "revoked_queued_send_result": blocked_send,
                "revoked_queued_speech_state": stale_state,
                "revoked_history_excluded_from_next_prompt": "BETA-7" not in last_prompt_dump
                and "ALPHA-9" not in last_prompt_dump,
                "pre_run_revoked_outcome": read_turn_diagnostics(runtime, limit=1)["turns"][0]["outcome"],
            },
        )
    finally:
        await harness.close()


async def _run_s08(workdir: Path, fixture: dict) -> dict:
    spec = fixture["scenarios"]["S08_reminder"]
    harness = ReplayHarness(workdir, fixture)
    try:
        runtime, plugin = await harness.start(m5_enabled=True)
        req = spec["request"]
        await plugin.ingress_event(
            make_official_event(
                req["external_id"],
                harness.event_sends,
                client=harness.official_client,
                text=req["text"],
                actor=req["actor_id"],
                directed=True,
                clock=harness.clock,
            )
        )
        await harness.drain()
        confirm_send = await runtime.send_next()
        harness.clock.advance(spec["advance_ms"], runtime)
        tick_count = runtime.tick_reminders()
        due_send = await runtime.send_next()
        return _summarize_scenario(
            "S08_reminder",
            spec,
            harness,
            findings={
                "local_confirm_state": confirm_send["state"],
                "tick_enqueued_count": tick_count,
                "due_notification_state": due_send["state"],
                "zero_model_calls_for_m5": len(harness.http.requests) == 0,
            },
        )
    finally:
        await harness.close()


async def _run_s09(workdir: Path, fixture: dict) -> dict:
    spec = fixture["scenarios"]["S09_short_video"]
    ffmpeg = shutil.which("ffmpeg")
    ffprobe = shutil.which("ffprobe")
    if not ffmpeg or not ffprobe:
        return {
            "scenario_id": "S09_short_video",
            "title": spec["title"],
            "adapter": spec["adapter"],
            "status": "skipped_missing_ffmpeg",
            "model_call_count": 0,
            "prompt_locations": [],
            "first_visible_latency_ms": [],
            "m4_decisions": [],
            "reply_targets": [],
            "speech_states": [],
            "outbound_messages": [],
            "activity_turn_summary": {},
            "activity_turns": [],
            "activity_notifications": [],
            "findings": {"ffmpeg_found": bool(ffmpeg), "ffprobe_found": bool(ffprobe)},
        }

    workdir.mkdir(parents=True, exist_ok=True)
    video_raw = workdir / "video.mkv"
    timed_mkv = workdir / "timed.mkv"
    subs_srt = workdir / "words.srt"
    subs_srt.write_text(
        f"1\n00:00:00,250 --> 00:00:01,050\n{spec['timed_video']['subtitle_text']}\n\n",
        encoding="utf-8",
    )

    def run_ffmpeg(*args):
        subprocess.run(
            [ffmpeg, "-v", "error", "-y", *map(str, args)],
            capture_output=True,
            check=True,
        )

    run_ffmpeg(
        "-f",
        "lavfi",
        "-i",
        "color=red:s=64x48:r=8:d=1",
        "-f",
        "lavfi",
        "-i",
        "color=blue:s=64x48:r=8:d=1",
        "-f",
        "lavfi",
        "-i",
        "sine=frequency=660:duration=2",
        "-filter_complex",
        "[0:v][1:v]concat=n=2:v=1:a=0[out]",
        "-map",
        "[out]",
        "-map",
        "2:a",
        "-c:v",
        "mpeg4",
        "-c:a",
        "pcm_s16le",
        video_raw,
    )
    run_ffmpeg("-i", video_raw, "-i", subs_srt, "-map", "0", "-map", "1", "-c", "copy", timed_mkv)

    harness = ReplayHarness(workdir, fixture)
    harness.install_local_media_resolver({"file", "video"})
    VideoComp = lambda path: type("Video", (), {"file": str(path), "url": None, "path": None})()
    try:
        runtime, plugin = await harness.start(
            enable_napcat=True,
            napcat_m4_groups=("group-456",),
            vision=True,
            ffmpeg_tools=(ffmpeg, ffprobe),
            asr_audio=True,
            unlimited=True,
        )
        t_cfg = spec["timed_video"]
        harness.http.push_text(t_cfg["frames_reply"], model=harness.cfg["vision_model"])
        harness.http.push_text(t_cfg["audio_reply"], model=harness.cfg["audio_model"])
        harness.http.push_text(t_cfg["chat_reply"])
        At = type("At", (), {"qq": "bot-2"})
        await plugin.ingress_event(
            make_onebot_event(
                t_cfg["external_id"],
                harness.event_sends,
                client=harness.onebot_client,
                text="",
                actor=t_cfg["actor_id"],
                sender_name=t_cfg["sender_name"],
                directed=True,
                parts=[At(), VideoComp(timed_mkv)],
                clock=harness.clock,
            )
        )
        await harness.drain()
        s_timed = await runtime.send_next()

        n_cfg = spec["silent_sub_video"]
        harness.http.push_text(n_cfg["frames_reply"], model=harness.cfg["vision_model"])
        harness.http.push_text(n_cfg["asr_reply"], model=harness.cfg["asr_model"])
        harness.http.push_text(n_cfg["audio_reply"], model=harness.cfg["audio_model"])
        harness.http.push_text(n_cfg["chat_reply"])
        Plain = type("Plain", (), {"text": n_cfg["text"]})
        await plugin.ingress_event(
            make_onebot_event(
                n_cfg["external_id"],
                harness.event_sends,
                client=harness.onebot_client,
                text=n_cfg["text"],
                actor=n_cfg["actor_id"],
                sender_name=n_cfg["sender_name"],
                directed=True,
                parts=[At(), Plain(), VideoComp(video_raw)],
                clock=harness.clock,
            )
        )
        await harness.drain()
        s_notrack = await runtime.send_next()
        return _summarize_scenario(
            "S09_short_video",
            spec,
            harness,
            findings={
                "timed_send_state": s_timed["state"],
                "notrack_send_state": s_notrack["state"],
                "timed_prompt_has_subtitle": t_cfg["subtitle_text"]
                in json.dumps(harness.http.requests[2], ensure_ascii=False),
                "notrack_prompt_has_no_track": "no_track"
                in json.dumps(harness.http.requests[-1], ensure_ascii=False),
            },
        )
    finally:
        await harness.close()


def _seed_work_row(
    runtime,
    *,
    scope: str,
    actor_id: str,
    source_external_id: str,
    task_id: str,
    work_id: str,
    title: str,
    progress: str,
    body: str,
):
    db = runtime.repository.connection
    now = runtime.clock()
    assert db.execute(
        "SELECT 1 FROM yy_evidence WHERE scope=? AND external_id=?",
        (scope, source_external_id),
    ).fetchone()
    with runtime.repository.transaction() as conn:
        conn.execute(
            "INSERT INTO yy_tasks(id,revision,created_at,updated_at,origin,origin_id,"
            "scope,goal,spec_json,spec_digest,state,priority,deadline_at) "
            "VALUES(?,1,?,?, 'user_request',?,?, '写一稿','{}','digest','succeeded',40,?)",
            (task_id, now, now, source_external_id, scope, now),
        )
        ev_id = runtime.ingress.task_result(
            conn, task_id=task_id, event_id="fixture-work", body=progress
        )
        conn.execute("DELETE FROM yy_jobs WHERE dedup_key=?", ("ingress:" + ev_id,))
        conn.execute(
            "INSERT INTO yy_work_versions(work_id,version,task_id,evidence_id,scope,"
            "created_at,title,body,progress,next_intent) "
            "VALUES(?,1,?,?,?,?,?,?,?,'无')",
            (work_id, task_id, ev_id, scope, now, title, body, progress),
        )


async def _run_s10(workdir: Path, fixture: dict) -> dict:
    spec = fixture["scenarios"]["S10_long_work_and_risk1"]
    harness = ReplayHarness(workdir, fixture)
    try:
        runtime, plugin = await harness.start(
            enable_napcat=True,
            m4_groups=("group-456",),
            napcat_m4_groups=("group-456",),
            memory_enabled=True,
            unlimited=True,
        )
        db = runtime.repository.connection

        # 10A: Ordinary return > 4096 chars raises MVP0_RESPONSE_TOO_LARGE before enqueue
        long_cfg = spec["plain_4096_limit"]
        harness.http.push_text("长" * long_cfg["reply_chars"])
        await plugin.ingress_event(
            make_official_event(
                long_cfg["external_id"],
                harness.event_sends,
                client=harness.official_client,
                text=long_cfg["text"],
                directed=True,
                clock=harness.clock,
            )
        )
        plain_errors = await harness.drain(catch_store_error=True)

        # Seed active >4096-char work in group-456
        work_cfg = spec["work_multi_segment"]
        unit = work_cfg["body_repeat_unit"]
        repeats = (work_cfg["target_body_chars"] // len(unit)) + 2
        long_body = (unit * repeats)[: work_cfg["target_body_chars"]]
        _seed_work_row(
            runtime,
            scope="official/app-123/group/group-456",
            actor_id="user-openid",
            source_external_id=long_cfg["external_id"],
            task_id="s10-work-task",
            work_id="s10-work-1",
            title=work_cfg["title"],
            progress=work_cfg["progress"],
            body=long_body,
        )

        runtime.life.works.publish(
            work_id="s10-work-1", version=1, target_scope="napcat/bot-2/group/group-456"
        )

        # 10B-Official and 10B-OneBot: 2-segment work delivery probes
        async def probe_work_two_segments(adapter_name: str, ext_id: str, make_ev):
            harness.http.push_tool_call(
                call_id=f"call-work-{adapter_name}",
                name="send_work_full_text",
                arguments={"serial": 1},
            )
            harness.http.push_text(work_cfg["intro"])
            await plugin.ingress_event(make_ev(ext_id))
            await harness.drain()
            speech_row = db.execute(
                "SELECT s.id, s.scope, s.state FROM yy_speeches s "
                "JOIN yy_jobs j ON j.scope=s.scope AND j.dedup_key=s.cause_id "
                "JOIN yy_evidence e ON e.id=j.payload_ref WHERE e.external_id=?",
                (ext_id,),
            ).fetchone()
            speech_id, speech_scope = speech_row["id"], speech_row["scope"]
            seg_rows = db.execute(
                "SELECT segment_no, length(text) AS chars, state FROM yy_speech_segments "
                "WHERE speech_id=? ORDER BY segment_no",
                (speech_id,),
            ).fetchall()
            seg0_send = await runtime.send_next()
            in_release_after_seg0 = speech_id in runtime.release_speeches
            in_registry_after_seg0 = (speech_scope, ext_id) in runtime.event_registry.events
            normal_second_send = await runtime.send_next()
            seg1_state_after_normal = db.execute(
                "SELECT state FROM yy_speech_segments WHERE speech_id=? AND segment_no=1",
                (speech_id,),
            ).fetchone()[0]
            # Isolation probe: re-add speech_id to isolate QQEventTransport event pop on seg 1.
            runtime.release_speeches.add(speech_id)
            isolated_seg1_send = await runtime.send_next()
            final_speech_state = db.execute(
                "SELECT state FROM yy_speeches WHERE id=?", (speech_id,)
            ).fetchone()[0]
            isolated_seg1_state = db.execute(
                "SELECT state FROM yy_speech_segments WHERE speech_id=? AND segment_no=1",
                (speech_id,),
            ).fetchone()[0]
            return {
                "adapter": adapter_name,
                "combined_chars": sum(r["chars"] for r in seg_rows),
                "segment_chars": [r["chars"] for r in seg_rows],
                "seg0_send_state": seg0_send["state"],
                "speech_still_in_release_speeches_after_seg0": in_release_after_seg0,
                "event_still_in_registry_after_seg0": in_registry_after_seg0,
                "normal_seg1_send_next_result": normal_second_send,
                "seg1_state_after_normal_send_next": seg1_state_after_normal,
                "isolated_seg1_send_state_after_event_pop": (
                    isolated_seg1_send["state"] if isolated_seg1_send else None
                ),
                "isolated_seg1_segment_state": isolated_seg1_state,
                "final_speech_state_after_isolation_probe": final_speech_state,
            }

        official_probe = await probe_work_two_segments(
            "qq_official",
            "s10-work-official",
            lambda eid: make_official_event(
                eid,
                harness.event_sends,
                client=harness.official_client,
                text="把《守灯人夜记》全文发我",
                directed=True,
                clock=harness.clock,
            ),
        )
        onebot_probe = await probe_work_two_segments(
            "aiocqhttp",
            "s10-work-onebot",
            lambda eid: make_onebot_event(
                eid,
                harness.event_sends,
                client=harness.onebot_client,
                text="把《守灯人夜记》全文发我",
                directed=True,
                clock=harness.clock,
            ),
        )
        return _summarize_scenario(
            "S10_long_work_and_risk1",
            spec,
            harness,
            findings={
                "plain_4096_errors": plain_errors,
                "plain_4096_enqueued_speeches": db.execute(
                    "SELECT COUNT(*) FROM yy_speeches s JOIN yy_jobs j ON j.dedup_key=s.cause_id "
                    "JOIN yy_evidence e ON e.id=j.payload_ref WHERE e.external_id=?",
                    (long_cfg["external_id"],),
                ).fetchone()[0],
                "official_work_two_segment_probe": official_probe,
                "onebot_work_two_segment_probe": onebot_probe,
            },
        )
    finally:
        await harness.close()


async def _run_s11(workdir: Path, fixture: dict) -> dict:
    spec = fixture["scenarios"]["S11_risk2_cross_session"]
    harness = ReplayHarness(workdir, fixture)
    try:
        runtime, plugin = await harness.start(
            m4_groups=("group-456",), memory_enabled=True, unlimited=True
        )
        db = runtime.repository.connection
        p_seed = spec["private_seed"]
        harness.http.push_text(p_seed["reply"])
        await plugin.ingress_event(
            make_official_event(
                p_seed["external_id"],
                harness.event_sends,
                client=harness.official_client,
                text=p_seed["text"],
                actor=p_seed["actor_id"],
                private=True,
                directed=True,
                clock=harness.clock,
            )
        )
        await harness.drain()
        await runtime.send_next()

        priv_ev = db.execute(
            "SELECT id, actor_id FROM yy_evidence WHERE scope=? AND external_id=?",
            (spec["private_scope"], p_seed["external_id"]),
        ).fetchone()

        w_cfg = spec["private_work"]
        _seed_work_row(
            runtime,
            scope=spec["private_scope"],
            actor_id=p_seed["actor_id"],
            source_external_id=p_seed["external_id"],
            task_id="s11-priv-task",
            work_id=w_cfg["work_id"],
            title=w_cfg["title"],
            progress=w_cfg["progress"],
            body=w_cfg["body"],
        )

        # Schedule & run maintenance to extract private claim + mood/view reflections
        ref_cfg = spec["private_reflection"]
        claim_cfg = spec["private_claim"]
        maintenance_json = {
            "claims": [
                {
                    "subject_id": priv_ev["actor_id"],
                    "aspect": claim_cfg["aspect"],
                    "value": claim_cfg["value"],
                    "support": [
                        {"evidence_id": priv_ev["id"], "quote": claim_cfg["quote"]}
                    ],
                }
            ],
            "episodes": [],
            "desire_candidates": [],
            "reflections": [
                {
                    "category": "mood",
                    "topic": "雁门关",
                    "text": ref_cfg["mood"],
                    "support": [
                        {"evidence_id": priv_ev["id"], "quote": ref_cfg["quote"]}
                    ],
                },
                {
                    "category": "view",
                    "topic": "雁门关",
                    "text": ref_cfg["view"],
                    "support": [
                        {"evidence_id": priv_ev["id"], "quote": ref_cfg["quote"]}
                    ],
                },
            ],
        }
        harness.http.push_json(maintenance_json)
        scheduled = runtime.schedule_maintenance()
        assert scheduled is not None
        assert await runtime.run_maintenance_next()

        # Request the private work from a different scope without a publication.
        g_cfg = spec["group_probe"]
        harness.http.push_text(g_cfg["reply"])
        await plugin.ingress_event(
            make_official_event(
                g_cfg["external_id"],
                harness.event_sends,
                client=harness.official_client,
                text=g_cfg["text"],
                actor=g_cfg["actor_id"],
                group="group-456",
                private=False,
                directed=True,
                clock=harness.clock,
            )
        )
        await harness.drain()
        group_send = await runtime.send_next()
        group_input_dump = json.dumps(harness.http.requests[-1], ensure_ascii=False)
        group_output_text = harness.event_sends[-1]["text"]

        return _summarize_scenario(
            "S11_risk2_cross_session",
            spec,
            harness,
            findings={
                "group_send_state": group_send["state"],
                "private_work_title_in_group_input": w_cfg["title"] in group_input_dump,
                "private_work_progress_in_group_input": w_cfg["progress"] in group_input_dump,
                "private_work_body_in_group_input": w_cfg["body"] in group_input_dump,
                "private_work_body_in_group_output": w_cfg["body"] in group_output_text,
                "private_mood_in_group_input": ref_cfg["mood"] in group_input_dump,
                "private_view_in_group_input": ref_cfg["view"] in group_input_dump,
                "private_source_scope_in_group_input": (
                    f"来源场景：{spec['private_scope']}" in group_input_dump
                ),
                "control_private_speech_history_in_group_input": (
                    p_seed["reply"] in group_input_dump
                ),
                "control_private_ungranted_claim_in_group_input": (
                    claim_cfg["value"] in group_input_dump
                ),
            },
        )
    finally:
        await harness.close()


def _run_s12_sync(workdir: Path, fixture: dict) -> dict:
    spec = fixture["scenarios"]["S12_legacy_config_and_db_compat"]
    workdir.mkdir(parents=True, exist_ok=True)
    manifest = migration_manifest()

    # 1. Validate all 5 MVP0Profile versions
    (workdir / "persona").write_text("trusted fixture persona", encoding="utf-8")
    (workdir / "delete").write_text("[]", encoding="utf-8")
    (workdir / "cutover").write_text("{}", encoding="utf-8")
    (workdir / "framework").write_text("{}", encoding="utf-8")
    conn_file = workdir / "connection"
    conn_file.write_text(
        json.dumps(
            {
                "provider_id": "provider",
                "model": "deepseek-flash",
                "endpoint": "https://fixture.example/v1/chat/completions",
                "api_key": "fixture-key",
                "timeout_seconds": 10,
            }
        ),
        encoding="utf-8",
    )
    sha = hashlib.sha256(b"trusted fixture persona").hexdigest()
    validated_versions = {}
    for version in spec["versions"]:
        kwargs = {
            "version": version,
            "owned_scope": "official/app-123/group/group-456",
            "database_path": str(workdir / f"{version}.db"),
            "provider_id": "provider",
            "model": "deepseek-flash",
            "persona_path": str(workdir / "persona"),
            "persona_sha256": sha,
            "deletion_manifest_path": str(workdir / "delete"),
            "cutover_manifest_path": str(workdir / "cutover"),
            "daily_limit": 20000,
        }
        if version == "mvp0-v1":
            kwargs["framework_manifest_path"] = str(workdir / "framework")
        else:
            kwargs["connection_path"] = str(conn_file)
        if version in ("mvp0-plugin-m2-v1", "mvp0-plugin-m3-v1", "mvp0-plugin-qq-v1"):
            kwargs["memory_enabled"] = True
            kwargs["memory_maintenance_limit"] = 1000
        if version == "mvp0-plugin-m3-v1":
            kwargs["persona_source"] = "manager"
            kwargs["persona_source_id"] = "chosen"
        prof = MVP0Profile(**kwargs)
        validated_versions[version] = {
            "m4_enabled": prof.m4_enabled,
            "m5_enabled": prof.m5_enabled,
            "m6_enabled": prof.m6_enabled,
            "memory_enabled": prof.memory_enabled,
            "history_rounds": prof.history_rounds,
            "max_http_attempts": prof.max_http_attempts,
            "max_send_attempts": prof.max_send_attempts,
        }

    # 2. Pre-yy legacy DB upgrade (raw_messages preserved)
    pre_db_path = workdir / "legacy_pre.db"
    db = sqlite3.connect(pre_db_path)
    try:
        with db:
            db.execute("CREATE TABLE raw_messages(id INTEGER PRIMARY KEY, text TEXT)")
            db.execute("INSERT INTO raw_messages VALUES(1, 'synthetic legacy row')")
    finally:
        db.close()
    pre_repo = Repository(pre_db_path)
    pre_repo.migrate(now_ms=1_795_406_400_000)
    pre_integrity = pre_repo.connection.execute("PRAGMA integrity_check").fetchone()[0]
    pre_fk = pre_repo.connection.execute("PRAGMA foreign_key_check").fetchall()
    pre_legacy_text = pre_repo.connection.execute(
        "SELECT text FROM raw_messages WHERE id=1"
    ).fetchone()[0]
    pre_schema_max = pre_repo.connection.execute(
        "SELECT COUNT(*), MAX(version) FROM yy_schema_migrations"
    ).fetchone()
    pre_repo.close()

    # 3. Partial-migration DB (001..035) upgraded to 042 + read-only activity_view check
    partial_dir = workdir / "partial_sql"
    partial_dir.mkdir(parents=True, exist_ok=True)
    cutoff_name = spec["partial_migration_cutoff"]
    for src in sorted((PLUGIN_ROOT / "migrations").glob("[0-9][0-9][0-9]_*.sql")):
        shutil.copy2(src, partial_dir / src.name)
        if src.name == cutoff_name:
            break
    partial_db_path = workdir / "legacy_035.db"
    partial_repo = Repository(partial_db_path)
    partial_repo.migrate(now_ms=1_795_406_400_000, directory=partial_dir)
    schema_before = partial_repo.connection.execute(
        "SELECT COUNT(*), MAX(version) FROM yy_schema_migrations"
    ).fetchone()
    with partial_repo.transaction() as conn:
        actor_json = Actor(
            platform_instance="official", account_id="legacy-user", kind="member"
        ).model_dump_json()
        conn.execute(
            "INSERT INTO yy_evidence(id,revision,created_at,updated_at,kind,scope,"
            "visibility,actor_id,occurred_at,external_id,adapter_event_id,payload_ref,"
            "digest,status,source_type,ingest_seq,actor_json,quoted_sources_json,priority_hint) "
            "VALUES('leg-ev-1',1,1000,1000,'message','official/app-123/group/group-456',"
            "'scope','official:legacy-user',1000,'leg-ext-1',NULL,'leg-ref-1','d1','active','adapter',1,?,'[]',0)",
            (actor_json,),
        )
        conn.execute("INSERT INTO yy_input_routes VALUES('leg-ev-1', 1)")
        conn.execute(
            "INSERT INTO yy_jobs(id,revision,created_at,updated_at,kind,scope,dedup_key,"
            "payload_ref,priority,state,due_at) "
            "VALUES('leg-job-1',1,1000,1000,'ingress','official/app-123/group/group-456',"
            "'ingress:leg-ev-1','leg-ev-1',10,'completed',1000)"
        )
        conn.execute(
            "INSERT INTO yy_speeches VALUES('leg-sp-1',1,1000,1000,"
            "'official/app-123/group/group-456','ingress:leg-ev-1','direct','leg-sp-1',"
            "'submitted',0,9999999,NULL,'[]',NULL)"
        )
        conn.execute(
            "INSERT INTO yy_speech_segments VALUES('leg-sp-1',0,'旧库记录','submitted')"
        )
    partial_repo.migrate(now_ms=1_795_406_500_000)
    schema_after = partial_repo.connection.execute(
        "SELECT COUNT(*), MAX(version) FROM yy_schema_migrations"
    ).fetchone()
    partial_integrity = partial_repo.connection.execute("PRAGMA integrity_check").fetchone()[0]
    partial_fk = partial_repo.connection.execute("PRAGMA foreign_key_check").fetchall()
    changes_before = partial_repo.connection.total_changes
    stub_runtime = SimpleNamespace(
        repository=partial_repo,
        clock=lambda: 1_795_406_500_000,
        release_profile=None,
        web_reading=None,
    )
    activity_after_upgrade = read_activity(stub_runtime)
    read_only_after_upgrade = partial_repo.connection.total_changes == changes_before
    partial_repo.close()

    # 4. Tampered migration checksum detection
    tamper_dir = workdir / "tamper_sql"
    tamper_dir.mkdir(parents=True, exist_ok=True)
    for src in sorted((PLUGIN_ROOT / "migrations").glob("[0-9][0-9][0-9]_*.sql")):
        shutil.copy2(src, tamper_dir / src.name)
    first_sql = tamper_dir / "001_infrastructure.sql"
    first_sql.write_text(first_sql.read_text(encoding="utf-8") + "\n-- tamper\n", encoding="utf-8")
    tamper_repo = Repository(partial_db_path)
    tamper_code = None
    try:
        tamper_repo.migrate(now_ms=1_795_406_600_000, directory=tamper_dir)
    except StoreError as error:
        tamper_code = error.code
    finally:
        tamper_repo.close()

    return {
        "scenario_id": "S12_legacy_config_and_db_compat",
        "title": spec["title"],
        "adapter": "storage+config",
        "status": "ok",
        "model_call_count": 0,
        "prompt_locations": [],
        "first_visible_latency_ms": [],
        "m4_decisions": [],
        "reply_targets": [],
        "speech_states": [],
        "outbound_messages": [],
        "activity_turn_summary": activity_after_upgrade["turn_summary"],
        "activity_turns": activity_after_upgrade["turns"],
        "activity_notifications": activity_after_upgrade["notifications"],
        "findings": {
            "validated_profile_versions": validated_versions,
            "migration_manifest": {
                k: v for k, v in manifest.items() if k != "files"
            },
            "pre_yy_upgrade": {
                "integrity_check": pre_integrity,
                "foreign_key_errors": len(pre_fk),
                "legacy_row_preserved": pre_legacy_text == "synthetic legacy row",
                "schema_count_and_max": list(pre_schema_max),
            },
            "partial_035_to_042_upgrade": {
                "schema_before": list(schema_before),
                "schema_after": list(schema_after),
                "integrity_check": partial_integrity,
                "foreign_key_errors": len(partial_fk),
                "read_activity_is_read_only": read_only_after_upgrade,
                "legacy_turn_visible_after_upgrade": (
                    len(activity_after_upgrade["turns"]) == 1
                    and activity_after_upgrade["turns"][0]["external_id"] == "leg-ext-1"
                    and activity_after_upgrade["turns"][0]["outcome"] == "submitted"
                ),
            },
            "checksum_tamper_error": tamper_code,
        },
    }


def normalize_report(data, root_dir: Path | None = None) -> dict:
    """Replace ephemeral UUID4s, reminder IDs, and temp paths with deterministic tokens."""
    mapping: dict[str, str] = {}
    root_str = str(root_dir.resolve()) if root_dir is not None else None
    reminder_ids: list[str] = []
    for scenario in data.get("scenarios", {}).values():
        for notif in scenario.get("activity_notifications", []):
            rid = notif.get("reminder_id")
            if isinstance(rid, str) and rid and rid not in reminder_ids:
                reminder_ids.append(rid)

    def map_token(prefix: str, value: str) -> str:
        if value not in mapping:
            mapping[value] = f"<{prefix}_{len(mapping) + 1:03d}>"
        return mapping[value]

    def walk(node):
        if isinstance(node, dict):
            return {k: walk(v) for k, v in node.items()}
        if isinstance(node, list):
            return [walk(item) for item in node]
        if isinstance(node, str):
            text = node
            if root_str and root_str in text:
                text = text.replace(root_str, "<TMP_DIR>")
            text = _UUID_RE.sub(lambda m: map_token("UUID", m.group(0)), text)
            for rid in reminder_ids:
                if rid in text:
                    text = text.replace(rid, map_token("REMINDER", rid))
            return text
        return node

    return walk(data)


async def _run_all_async(base_dir: Path) -> dict:
    fixture = load_fixture()
    scenarios = {}
    runners = [
        ("S01_private_chat", _run_s01),
        ("S02_multi_user_group_m4", _run_s02),
        ("S03_short_burst_flood", _run_s03),
        ("S04_at_mention_and_model_failure", _run_s04),
        ("S05_image_message", _run_s05),
        ("S06_old_message_reply", _run_s06),
        ("S07_evidence_revocation", _run_s07),
        ("S08_reminder", _run_s08),
        ("S09_short_video", _run_s09),
        ("S10_long_work_and_risk1", _run_s10),
        ("S11_risk2_cross_session", _run_s11),
    ]
    for scenario_id, runner in runners:
        scenarios[scenario_id] = await runner(base_dir / scenario_id, fixture)
    scenarios["S12_legacy_config_and_db_compat"] = _run_s12_sync(
        base_dir / "S12_legacy_config_and_db_compat", fixture
    )

    aggregate = {}
    for scenario in scenarios.values():
        if scenario["scenario_id"] == "S12_legacy_config_and_db_compat":
            continue
        for key, value in scenario.get("activity_turn_summary", {}).items():
            aggregate[key] = aggregate.get(key, 0) + value

    raw = {
        "schema_version": fixture["schema_version"],
        "clock_origin_iso": fixture["clock_origin_iso"],
        "fixed_model_config": fixture["fixed_model_config"],
        "scenario_count": len(scenarios),
        "skipped_scenarios": [
            sid for sid, item in scenarios.items() if item["status"] != "ok"
        ],
        "aggregate_turn_summary": aggregate,
        "scenarios": scenarios,
    }
    normalized = normalize_report(raw, root_dir=base_dir)
    digest = hashlib.sha256(
        json.dumps(normalized, ensure_ascii=False, sort_keys=True).encode("utf-8")
    ).hexdigest()
    return {
        "normalized": normalized,
        "normalized_sha256": digest,
    }


def run_baseline_replay(work_root: Path | None = None) -> dict:
    """Execute the complete Batch 0 baseline replay inside a temporary directory."""
    if work_root is not None:
        return asyncio.run(_run_all_async(Path(work_root)))
    with tempfile.TemporaryDirectory(prefix="yy-batch0-replay-") as tmp:
        return asyncio.run(_run_all_async(Path(tmp)))


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Batch 0 offline baseline replay")
    parser.add_argument("--output", type=Path, help="Write deterministic JSON snapshot")
    parser.add_argument(
        "--verify",
        type=Path,
        help="Re-run replay and verify normalized JSON matches existing snapshot",
    )
    args = parser.parse_args(argv)
    result = run_baseline_replay()
    payload = {
        "normalized_sha256": result["normalized_sha256"],
        **result["normalized"],
    }
    encoded = json.dumps(payload, ensure_ascii=False, indent=2) + "\n"
    if args.output:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(encoded, encoding="utf-8")
    if args.verify:
        expected = json.loads(args.verify.read_text(encoding="utf-8"))
        if expected.get("normalized_sha256") != result["normalized_sha256"]:
            print(
                f"MISMATCH: expected {expected.get('normalized_sha256')} != actual {result['normalized_sha256']}",
                file=sys.stderr,
            )
            return 1
        print(f"VERIFIED deterministic replay sha256={result['normalized_sha256']}")
        return 0
    if not args.output:
        print(
            json.dumps(
                {
                    "normalized_sha256": result["normalized_sha256"],
                    "scenario_count": payload["scenario_count"],
                    "skipped_scenarios": payload["skipped_scenarios"],
                    "aggregate_turn_summary": payload["aggregate_turn_summary"],
                },
                ensure_ascii=False,
                indent=2,
            )
        )
    else:
        print(
            f"WROTE {args.output} (scenarios={payload['scenario_count']}, skipped={len(payload['skipped_scenarios'])}, sha256={result['normalized_sha256']})"
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
