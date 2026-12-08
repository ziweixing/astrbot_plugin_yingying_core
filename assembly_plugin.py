"""Assemble MVP0 solely from plugin code and public platform APIs."""

import asyncio
import csv
import hashlib
import json
import os
import subprocess
import time
from pathlib import Path

from .adapters.host_models import configured_models, resolve_host_model
from .adapters.ingress import AstrBotIngressBinding
from .adapters.plugin_http import HTTPBinding, PluginHTTPAdapter
from .adapters.plugin_runner import DurableEventRegistry, PluginConversationRunner
from .adapters.plugin_transport import PluginTextTransport
from .mvp0 import MVP0Profile
from .runtime import Runtime
from .store import StoreError


async def _dedicated_old_process_probe(cutover, clock):
    """Reject a still-running legacy process during an isolated handoff."""
    legacy_root = Path(cutover.get("legacy_instance_root", ""))
    pids = cutover.get("old_process_ids")
    if (
        not legacy_root.is_absolute()
        or not legacy_root.is_dir()
        or not isinstance(pids, list)
        or not pids
        or any(type(pid) is not int or pid <= 0 or pid == os.getpid() for pid in pids)
    ):
        raise StoreError("MVP0_CUTOVER_EVIDENCE_REQUIRED")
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
    scan = await asyncio.to_thread(
        subprocess.run,
        [
            "powershell.exe",
            "-NoProfile",
            "-NonInteractive",
            "-Command",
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
    if scan.stdout.strip() and json.loads(scan.stdout) not in (None, []):
        raise StoreError("MVP0_LEGACY_PROCESS_RESTARTED")


def assemble_plugin_mvp0(context, profile_path: Path):
    """Create the isolated runtime without accessing framework internals.

    Args:
        context: AstrBot's published plugin context.
        profile_path: Administrator-controlled absolute profile path.

    Returns:
        Runtime, ingress binding, deletion list, and async writer probe.
    """
    profile = MVP0Profile.model_validate_json(profile_path.read_text(encoding="utf-8"))
    if profile.version not in (
        "mvp0-plugin-v1",
        "mvp0-plugin-m2-v1",
        "mvp0-plugin-m3-v1",
        "mvp0-plugin-qq-v1",
    ):
        raise StoreError("MVP0_PLUGIN_PROFILE_REQUIRED")
    qq_mode = profile.version == "mvp0-plugin-qq-v1"
    if profile.version in ("mvp0-plugin-m3-v1", "mvp0-plugin-qq-v1"):
        from .adapters.persona_snapshot import load_persona_snapshot

        snapshot = load_persona_snapshot(context, profile)
        persona, persona_version, persona_source_id = (
            snapshot.text,
            snapshot.version,
            snapshot.source_id,
        )
    else:
        persona = Path(profile.persona_path).read_text(encoding="utf-8")
        persona_version, persona_source_id = (
            "runtime-bound",
            "file:" + profile.persona_path,
        )
    deletion = json.loads(
        Path(profile.deletion_manifest_path).read_text(encoding="utf-8")
    )
    if not isinstance(deletion, list) or any(
        not isinstance(row, dict) for row in deletion
    ):
        raise StoreError("MVP0_DELETION_MANIFEST_REQUIRED")

    host_models = {}
    if profile.expression is not None or any(
        connection and connection.use_astrbot
        for connection in (profile, profile.vision, profile.asr, profile.audio, profile.video, profile.embedding)
    ):
        host_models = configured_models(context.get_config())

    def load_binding(role, connection):
        if connection is None:
            return None
        if connection.use_astrbot:
            return resolve_host_model(host_models, role, connection.provider_id, connection.model)
        return HTTPBinding.load(
            Path(connection.connection_path),
            provider_id=connection.provider_id,
            model=connection.model,
            allow_model_override=qq_mode,
            endpoint_suffix="/embeddings" if role == "embedding" else "/chat/completions",
        )

    expression_binding = None
    if profile.expression is not None:
        expression_binding = resolve_host_model(
            host_models,
            "text",
            profile.expression.provider_id,
            profile.expression.model,
        )
    model = PluginHTTPAdapter(
        load_binding("text", profile),
        expression_binding=expression_binding,
        max_http_attempts=profile.max_http_attempts,
        memory_enabled=profile.memory_enabled,
        knowledge_enabled=bool(profile.native_kb_names),
        continuous_release=qq_mode,
        unlimited_tokens=profile.token_limits_disabled,
        vision_binding=load_binding("vision", profile.vision),
        asr_binding=load_binding("asr", profile.asr),
        audio_binding=load_binding("audio", profile.audio),
        video_binding=load_binding("video", profile.video),
        embedding_binding=load_binding("embedding", profile.embedding),
    )

    def clock():
        """Return the UTC epoch in milliseconds."""
        return time.time_ns() // 1000000

    if qq_mode:
        from .adapters.host_channels import HostChannelIngress
        from .adapters.host_tts import build_host_tts_synthesizer
        from .adapters.qq_accounts import AccountIngress, OneBotIngress
        from .adapters.qq_event_transport import QQEventRegistry, QQEventTransport
        from .adapters.qq_official_inbound import OfficialQQIngress
        from .contracts import ScopeKey
        from .mvp0 import ChannelAccount, QQAccount

        bindings = []
        for account in profile.resolved_accounts(include_disabled=False):
            if account.adapter == "qq_official":
                first_group_scope = (
                    str(
                        ScopeKey(
                            account.platform_instance,
                            account.self_account,
                            "group",
                            account.groups[0],
                        )
                    )
                    if account.groups
                    else None
                )
                bindings.append(
                    OfficialQQIngress(
                        context,
                        platform_instance=account.platform_instance,
                        application_id=account.self_account,
                        scope=first_group_scope,
                        binding_revision=1,
                        allowed_groups=account.groups,
                        allow_private=account.allow_private,
                    )
                )
            elif account.adapter == "aiocqhttp":
                bindings.append(
                    OneBotIngress(
                        context,
                        QQAccount(
                            platform_instance=account.platform_instance,
                            self_account=account.self_account,
                            allow_private=account.allow_private,
                            groups=account.groups,
                            m4_groups=account.m4_groups,
                        ),
                    )
                )
            else:
                bindings.append(
                    HostChannelIngress(
                        context,
                        ChannelAccount(
                            platform_instance=account.platform_instance,
                            adapter=account.adapter,
                            self_account=account.self_account,
                            allow_private=account.allow_private,
                            groups=account.groups,
                            m4_groups=account.m4_groups,
                            active_send=account.active_send,
                        ),
                    )
                )
        binding = AccountIngress(context, bindings)
        registry = QQEventRegistry(clock, profile.event_capacity)
        transport = QQEventTransport(binding, registry)
        transport.multi_segment_enabled = bool(profile.multi_segment_delivery_enabled)
        transport.voice_synthesizer = build_host_tts_synthesizer(context)
    else:
        binding = AstrBotIngressBinding(frozenset({profile.owned_scope}))
        registry = DurableEventRegistry()
        transport = PluginTextTransport(context, profile.owned_scope)

    runtime = Runtime(
        Path(profile.database_path),
        clock,
        model_adapter=model,
        conversation_runner=PluginConversationRunner(profile.max_http_attempts),
        transport=transport,
        persona_text=persona,
        persona_version=persona_version,
        persona_source_id=persona_source_id,
        provider_id=profile.provider_id,
        model=profile.model,
        daily_limit=profile.daily_limit,
        maintenance_limit=profile.memory_maintenance_limit,
        segment_size=4096,
        release_profile=profile,
        event_registry=registry,
    )
    if profile.version in ("mvp0-plugin-m3-v1", "mvp0-plugin-qq-v1"):
        runtime.persona_loader = lambda: load_persona_snapshot(context, profile)
    if qq_mode:
        from .adapters.host_capabilities import HostCapabilityBridge

        transport.repository = runtime.repository
        runtime.host_capabilities = HostCapabilityBridge(context=context, runtime=runtime)
    if profile.m6_enabled:
        from .adapters.host_subtitles import HostSubtitleBinding
        from .user_read_tasks import UserReadTasks

        runtime.m6 = UserReadTasks(
            runtime,
            HostSubtitleBinding(profile.m6_cookie_path, profile.m6_expected_uid),
        )
    if profile.n5_bilibili:
        from .adapters.bilibili_video import BilibiliVideo
        from .platform_visit import MessageShareQueue, PlatformVisit

        config = profile.n5_bilibili
        platform = BilibiliVideo(config.cookie_path, config.expected_uid)
        runtime.share_visits = MessageShareQueue(runtime, platform)
        if config.bvid:
            runtime.n5 = PlatformVisit(
                runtime,
                platform,
                config.bvid,
                read_only=config.read_only,
            )
    if profile.kb_enabled:
        if profile.native_kb_names:
            from .adapters.native_kb import NativeKnowledge

            runtime.native_kb = NativeKnowledge(
                context.kb_manager, profile.native_kb_names, clock
            )
        else:
            from .adapters.fixed_kb import FixedKB

            manager = getattr(context, "kb_manager", None)
            if not callable(getattr(manager, "get_kb", None)):
                runtime.repository.close()
                raise StoreError("KB_API_UNAVAILABLE")
            runtime.fixed_kb = FixedKB(runtime.repository, clock, manager, profile)

    settings = (
        context.get_config().get("provider_settings", {})
        if callable(getattr(context, "get_config", None))
        else {}
    )
    from .adapters.web_reading import build_web_reading

    runtime.web_reading = build_web_reading(
        settings,
        clock,
        media_enabled=bool(profile.ffmpeg_path),
        host_context=context,
    )

    async def legacy_writer_probe():
        """Require a current handoff and verify the old instance did not restart."""
        if qq_mode:
            # The runtime lease owns startup; each transport checks its own account on use.
            return True
        cutover = json.loads(
            Path(profile.cutover_manifest_path).read_text(encoding="utf-8")
        )
        inventory = Path(cutover.get("inventory_path", ""))
        if (
            cutover.get("scope") != profile.owned_scope
            or cutover.get("isolation") != profile.isolation
            or cutover.get("handoff_complete") is not True
            or not isinstance(cutover.get("checked_at_ms"), int)
            or not 0 <= clock() - cutover["checked_at_ms"] <= 600000
            or not inventory.is_absolute()
            or not inventory.is_file()
            or hashlib.sha256(inventory.read_bytes()).hexdigest()
            != cutover.get("inventory_sha256")
        ):
            raise StoreError("MVP0_CUTOVER_EVIDENCE_REQUIRED")
        if profile.isolation == "dedicated_instance":
            await _dedicated_old_process_probe(cutover, clock)
        if any(
            star.activated and star.name != "astrbot_plugin_yingying_core"
            for star in context.get_all_stars()
        ):
            raise StoreError("MVP0_COMPETING_PLUGIN")
        if profile.isolation == "dedicated_instance" and context.get_all_providers():
            raise StoreError("MVP0_COMPETING_PROVIDER")
        target = transport.scope
        settings = context.get_config(
            umo=f"{target.platform_instance}:GroupMessage:{target.conversation_id}"
        )
        if (
            settings.get("provider_settings", {}).get("enable") is not False
            or settings.get("provider_ltm_settings", {}).get(
                "group_message_history_enable"
            )
            is not False
        ):
            raise StoreError("MVP0_NATIVE_BACKGROUND_NOT_DISABLED")
        await transport.verify_account(latch_failure=False)
        return True

    return (
        runtime,
        binding,
        tuple(deletion),
        legacy_writer_probe,
    )
