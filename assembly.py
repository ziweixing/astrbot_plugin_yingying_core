"""Assemble the opt-in MVP0 lifecycle on a separately audited AstrBot instance."""

import asyncio
import csv
import hashlib
import inspect
import json
import os
import subprocess
import time
from pathlib import Path

from .adapters.astrbot import AstrBotModelAdapter
from .adapters.event_registry import EventRegistry
from .adapters.ingress import AstrBotIngressBinding
from .adapters.native_runner import AstrBotConversationRunner
from .adapters.transport import AstrBotTextTransport
from .contracts import ScopeKey
from .mvp0 import MVP0Profile
from .runtime import Runtime
from .store import StoreError


def account_reader(platform):
    """Read only an unambiguous live OneBot reverse-WebSocket account binding.

    Args:
        platform: Audited aiocqhttp adapter instance.

    Returns:
        Connected account ID, never a configuration nickname or wildcard.

    Raises:
        StoreError: Unsupported adapter, multiple accounts or missing connection.
    """
    if (
        type(platform).__module__
        != "astrbot.core.platform.sources.aiocqhttp.aiocqhttp_platform_adapter"
    ):
        raise StoreError("MVP0_ADAPTER_UNVERIFIED")
    client = platform.get_client()
    if (
        getattr(
            getattr(getattr(client, "_api", None), "_http_api", None),
            "_api_root",
            "unverified",
        )
        is not None
    ):
        raise StoreError("MVP0_HTTP_FALLBACK_UNVERIFIED")
    clients = getattr(client, "_wsr_api_clients", None)
    if not isinstance(clients, dict) or len(clients) != 1:
        raise StoreError("MVP0_ACCOUNT_UNAVAILABLE")
    account = next(iter(clients))
    if not isinstance(account, str) or not account.isdecimal():
        raise StoreError("MVP0_ACCOUNT_UNAVAILABLE")
    return account


def assemble_mvp0(context, profile_path):
    """Build bindings without making a model or platform submission request.

    Args:
        context: Actual AstrBot Context in the reviewed isolated instance.
        profile_path: Absolute trusted local release configuration.

    Returns:
        Runtime, ingress adapter, deletion manifest and startup cutover probe.

    Raises:
        StoreError: Release hashes, provider, account or isolation are unsupported.
    """
    from astrbot.core.platform.message_session import MessageSession
    from astrbot.core.platform.message_type import MessageType

    profile = MVP0Profile.model_validate_json(profile_path.read_text(encoding="utf-8"))
    persona = Path(profile.persona_path).read_text(encoding="utf-8")
    deletion = json.loads(
        Path(profile.deletion_manifest_path).read_text(encoding="utf-8")
    )
    if not isinstance(deletion, list) or any(
        not isinstance(item, dict) for item in deletion
    ):
        raise StoreError("MVP0_DELETION_MANIFEST_REQUIRED")
    scope = ScopeKey.parse(profile.owned_scope)
    native_root = Path(inspect.getfile(type(context))).resolve().parents[3]
    framework = json.loads(
        Path(profile.framework_manifest_path).read_text(encoding="utf-8")
    )
    expected = framework.get("files", {})
    required = {
        "astrbot/core/star/context.py",
        "astrbot/core/pipeline/context_utils.py",
        "astrbot/core/agent/runners/tool_loop_agent_runner.py",
        "astrbot/core/provider/sources/attempt_context.py",
        "astrbot/core/provider/sources/openai_source.py",
        "astrbot/core/provider/sources/request_retry.py",
        "astrbot/core/platform/submission_context.py",
        "astrbot/core/platform/sources/aiocqhttp/aiocqhttp_platform_adapter.py",
        "astrbot/core/platform/sources/aiocqhttp/aiocqhttp_message_event.py",
    }
    if set(expected) != required:
        raise StoreError("MVP0_FRAMEWORK_MANIFEST_REQUIRED")
    for relative, digest in expected.items():
        file = native_root / relative
        if (
            not file.is_file()
            or hashlib.sha256(file.read_bytes()).hexdigest() != digest
        ):
            raise StoreError("MVP0_FRAMEWORK_HASH_MISMATCH")
    provider = context.get_provider_by_id(profile.provider_id)
    if (
        provider is None
        or provider.meta().id != profile.provider_id
        or getattr(provider, "yingying_attempt_protocol_version", None) != 1
        or getattr(getattr(provider, "client", None), "max_retries", None) != 0
    ):
        raise StoreError("MVP0_PROVIDER_UNVERIFIED")
    platforms = [
        p
        for p in context.platform_manager.platform_insts
        if p.meta().id == scope.platform_instance
    ]
    if len(platforms) != 1 or account_reader(platforms[0]) != scope.bot_account:
        raise StoreError("MVP0_ACCOUNT_UNAVAILABLE")
    dependency_root = (
        Path(inspect.getfile(type(platforms[0].get_client()))).resolve().parent
    )
    dependencies = framework.get("aiocqhttp_files", {})
    if set(dependencies) != {"__init__.py", "api_impl.py"} or any(
        hashlib.sha256((dependency_root / relative).read_bytes()).hexdigest() != digest
        for relative, digest in dependencies.items()
    ):
        raise StoreError("MVP0_ADAPTER_DEPENDENCY_HASH_MISMATCH")
    target = MessageSession(
        scope.platform_instance, MessageType.GROUP_MESSAGE, scope.conversation_id
    )

    def clock():
        """Return epoch milliseconds without invoking a remote service."""
        return time.time_ns() // 1000000

    registry = EventRegistry(clock, profile.event_capacity)
    runner = AstrBotConversationRunner(
        context,
        resolve_event=lambda request: registry.resolve(request, runtime.repository),
        attempt_limit=profile.max_http_attempts,
    )
    transport = AstrBotTextTransport(
        context, routes={profile.owned_scope: target}, account_reader=account_reader
    )
    runtime = Runtime(
        Path(profile.database_path),
        clock,
        model_adapter=AstrBotModelAdapter(context.get_provider_by_id),
        conversation_runner=runner,
        transport=transport,
        persona_text=persona,
        provider_id=profile.provider_id,
        model=profile.model,
        daily_limit=profile.daily_limit,
        maintenance_limit=0,
        segment_size=4096,
        release_profile=profile,
        event_registry=registry,
    )

    async def legacy_writer_probe():
        """Fail closed unless local old processes and competing plugins are stopped.

        Returns:
            True only for the explicit, recently audited isolated cutover.
        """
        cutover = json.loads(
            Path(profile.cutover_manifest_path).read_text(encoding="utf-8")
        )
        legacy_root = Path(cutover.get("legacy_instance_root", ""))
        if (
            not legacy_root.is_absolute()
            or not legacy_root.is_dir()
            or native_root.is_relative_to(legacy_root.resolve())
        ):
            raise StoreError("MVP0_ISOLATED_ROOT_REQUIRED")
        pids = cutover.get("old_process_ids")
        if (
            cutover.get("scope") != profile.owned_scope
            or cutover.get("handoff_complete") is not True
            or not isinstance(cutover.get("checked_at_ms"), int)
            or not 0 <= clock() - cutover["checked_at_ms"] <= 600000
            or not isinstance(pids, list)
            or not pids
            or any(
                type(pid) is not int or pid <= 0 or pid == os.getpid() for pid in pids
            )
        ):
            raise StoreError("MVP0_CUTOVER_EVIDENCE_REQUIRED")
        inventory = Path(cutover.get("inventory_path", ""))
        if (
            not inventory.is_absolute()
            or not inventory.is_file()
            or hashlib.sha256(inventory.read_bytes()).hexdigest()
            != cutover.get("inventory_sha256")
        ):
            raise StoreError("MVP0_HANDOFF_INVENTORY_REQUIRED")
        # This candidate deliberately supports only the audited Windows deployment.
        if os.name != "nt":
            raise StoreError("MVP0_PROCESS_PROBE_UNVERIFIED")
        for pid in pids:
            result = await asyncio.to_thread(
                subprocess.run,
                ["tasklist", "/FI", f"PID eq {pid}", "/FO", "CSV", "/NH"],
                capture_output=True,
                text=True,
                check=True,
                timeout=5,
                creationflags=subprocess.CREATE_NO_WINDOW,
            )
            if any(
                len(row) > 1 and row[1] == str(pid)
                for row in csv.reader(result.stdout.splitlines())
            ):
                raise StoreError("MVP0_LEGACY_PROCESS_RUNNING")
        # PID lists alone miss a launcher restarting the old instance with new PIDs.
        scan = await asyncio.to_thread(
            subprocess.run,
            [
                "powershell.exe",
                "-NoProfile",
                "-NonInteractive",
                "-Command",
                "$ErrorActionPreference='Stop'; "
                "$root=[IO.Path]::GetFullPath($env:YY_MVP0_LEGACY_ROOT).TrimEnd('\\')+'\\'; "
                "@(Get-CimInstance Win32_Process | Where-Object { "
                "$_.Name -match '^python(w)?\\.exe$' -and "
                "(($_.ExecutablePath -and $_.ExecutablePath.StartsWith($root,[StringComparison]::OrdinalIgnoreCase)) "
                "-or ($_.CommandLine -and $_.CommandLine.IndexOf($root,[StringComparison]::OrdinalIgnoreCase) -ge 0)) "
                "} | ForEach-Object { [int]$_.ProcessId }) | ConvertTo-Json -Compress",
            ],
            env={**os.environ, "YY_MVP0_LEGACY_ROOT": str(legacy_root.resolve())},
            capture_output=True,
            text=True,
            check=True,
            timeout=10,
            creationflags=subprocess.CREATE_NO_WINDOW,
        )
        restarted = json.loads(scan.stdout) if scan.stdout.strip() else []
        if restarted not in (None, []):
            raise StoreError("MVP0_LEGACY_PROCESS_RESTARTED")
        if any(
            star.activated and star.name != "yingying_core"
            for star in context.get_all_stars()
        ):
            raise StoreError("MVP0_COMPETING_PLUGIN")
        if (
            {p.meta().id for p in context.get_all_providers()} != {profile.provider_id}
            or context.get_all_embedding_providers()
            or context.provider_manager.rerank_provider_insts
            or context.get_all_tts_providers()
            or context.get_all_stt_providers()
        ):
            raise StoreError("MVP0_COMPETING_PROVIDER")
        if (
            await context.cron_manager.list_jobs()
            or await context.kb_manager.list_kbs()
        ):
            raise StoreError("MVP0_NATIVE_BACKGROUND_NOT_EMPTY")
        settings = context.get_config(umo=str(target))
        if (
            settings.get("provider_settings", {}).get("enable") is not False
            or settings.get("provider_ltm_settings", {}).get(
                "group_message_history_enable"
            )
            is not False
        ):
            raise StoreError("MVP0_NATIVE_BACKGROUND_NOT_DISABLED")
        if account_reader(platforms[0]) != scope.bot_account:
            raise StoreError("ACCOUNT_CHANGED")
        return True

    return (
        runtime,
        AstrBotIngressBinding(frozenset({profile.owned_scope})),
        tuple(deletion),
        legacy_writer_probe,
    )
