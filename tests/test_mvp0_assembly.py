"""Validate the assembly factory and cutover probe without a native application."""

import asyncio
import hashlib
import json
import sys
import time
from types import ModuleType, SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest
from astrbot_plugin_yingying_core import assembly
from astrbot_plugin_yingying_core.store import StoreError
from test_model_invocation import invocation as invocation
from test_mvp0 import create_mvp
from test_runtime_integration import SCOPE
from test_runtime_integration import configured as configured


def test_factory_requires_release_hashes_and_live_cutover(
    configured, tmp_path, monkeypatch
):
    candidate = create_mvp(configured, tmp_path)
    profile = candidate.release_profile
    asyncio.run(candidate.close())
    path = tmp_path / "profile.json"
    path.write_text(profile.model_dump_json(), encoding="utf-8")
    (tmp_path / "persona.txt").write_text("trusted fixture persona", encoding="utf-8")
    (tmp_path / "deletions.json").write_text("[]", encoding="utf-8")
    required = [
        "astrbot/core/star/context.py",
        "astrbot/core/pipeline/context_utils.py",
        "astrbot/core/agent/runners/tool_loop_agent_runner.py",
        "astrbot/core/provider/sources/attempt_context.py",
        "astrbot/core/provider/sources/openai_source.py",
        "astrbot/core/provider/sources/request_retry.py",
        "astrbot/core/platform/submission_context.py",
        "astrbot/core/platform/sources/aiocqhttp/aiocqhttp_platform_adapter.py",
        "astrbot/core/platform/sources/aiocqhttp/aiocqhttp_message_event.py",
    ]
    native = tmp_path / "native"
    for relative in required:
        file = native / relative
        file.parent.mkdir(parents=True, exist_ok=True)
        file.write_text("fixture source", encoding="utf-8")
    dependency = tmp_path / "aiocqhttp"
    dependency.mkdir()
    for name in ["__init__.py", "api_impl.py"]:
        (dependency / name).write_text("fixture dependency", encoding="utf-8")
    framework = {
        "files": {
            p: hashlib.sha256((native / p).read_bytes()).hexdigest() for p in required
        },
        "aiocqhttp_files": {
            p: hashlib.sha256((dependency / p).read_bytes()).hexdigest()
            for p in ["__init__.py", "api_impl.py"]
        },
    }
    (tmp_path / "framework.json").write_text(json.dumps(framework), encoding="utf-8")
    inventory = tmp_path / "inventory.json"
    inventory.write_text('{"fixture_only":true}', encoding="utf-8")
    cutover = {
        "scope": SCOPE,
        "legacy_instance_root": str(tmp_path / "legacy"),
        "old_process_ids": [2147483000],
        "handoff_complete": True,
        "checked_at_ms": time.time_ns() // 1000000,
        "inventory_path": str(inventory),
        "inventory_sha256": hashlib.sha256(inventory.read_bytes()).hexdigest(),
    }
    (tmp_path / "legacy").mkdir()
    (tmp_path / "cutover.json").write_text(json.dumps(cutover), encoding="utf-8")
    client = SimpleNamespace()
    platform = SimpleNamespace(
        meta=lambda: SimpleNamespace(id="fixture"), get_client=lambda: client
    )
    provider = SimpleNamespace(
        meta=lambda: SimpleNamespace(id="provider"),
        yingying_attempt_protocol_version=1,
        client=SimpleNamespace(max_retries=0),
    )

    class FixtureContext:
        pass

    context = FixtureContext()
    context.platform_manager = SimpleNamespace(platform_insts=[platform])
    context.provider_manager = SimpleNamespace(rerank_provider_insts=[])
    context.cron_manager = SimpleNamespace(list_jobs=AsyncMock(return_value=[]))
    context.kb_manager = SimpleNamespace(list_kbs=AsyncMock(return_value=[]))
    context.get_provider_by_id = lambda _: provider
    context.get_all_providers = lambda: [provider]
    context.get_all_stars = lambda: [
        SimpleNamespace(name="yingying_core", activated=True)
    ]
    for name in ["embedding", "stt", "tts"]:
        setattr(context, f"get_all_{name}_providers", lambda: [])
    context.get_config = lambda **_: {
        "provider_settings": {"enable": False},
        "provider_ltm_settings": {"group_message_history_enable": False},
    }
    monkeypatch.setattr(
        assembly.inspect,
        "getfile",
        lambda cls: (
            str(native / "astrbot/core/star/context.py")
            if cls is FixtureContext
            else str(dependency / "__init__.py")
        ),
    )
    monkeypatch.setattr(assembly, "account_reader", lambda _: "bot")
    monkeypatch.setattr(
        assembly, "AstrBotConversationRunner", Mock(return_value=Mock())
    )
    monkeypatch.setattr(assembly, "AstrBotTextTransport", Mock(return_value=Mock()))
    module = ModuleType("astrbot.core.platform.message_session")
    module.MessageSession = lambda *args: SimpleNamespace()
    monkeypatch.setitem(sys.modules, module.__name__, module)
    module = ModuleType("astrbot.core.platform.message_type")
    module.MessageType = SimpleNamespace(GROUP_MESSAGE="GroupMessage")
    monkeypatch.setitem(sys.modules, module.__name__, module)
    process_state = {"old_running": True, "restarted": False}

    def process_result(argv, **kwargs):
        if argv[0] == "tasklist":
            return SimpleNamespace(
                stdout='"old.exe","2147483000"'
                if process_state["old_running"]
                else "INFO: no matching task"
            )
        assert argv[0] == "powershell.exe"
        assert kwargs["env"]["YY_MVP0_LEGACY_ROOT"] == str(tmp_path / "legacy")
        return SimpleNamespace(stdout="[12345]" if process_state["restarted"] else "[]")

    process_probe = Mock(side_effect=process_result)
    monkeypatch.setattr(assembly.subprocess, "run", process_probe)

    async def run():
        runtime, binding, manifest, probe = assembly.assemble_mvp0(context, path)
        try:
            assert manifest == () and binding.scopes == frozenset({SCOPE})
            assert runtime.state == "created"
            with pytest.raises(StoreError, match="MVP0_LEGACY_PROCESS_RUNNING"):
                await probe()
            process_state["old_running"] = False
            assert await probe()
            process_state["restarted"] = True
            with pytest.raises(StoreError, match="MVP0_LEGACY_PROCESS_RESTARTED"):
                await probe()
            process_state["restarted"] = False
            context.get_all_stars = lambda: [
                SimpleNamespace(name="legacy", activated=True)
            ]
            with pytest.raises(StoreError, match="MVP0_COMPETING_PLUGIN"):
                await probe()
        finally:
            await runtime.close()
        (native / required[0]).write_text("changed source", encoding="utf-8")
        with pytest.raises(StoreError, match="MVP0_FRAMEWORK_HASH_MISMATCH"):
            assembly.assemble_mvp0(context, path)

    asyncio.run(run())
