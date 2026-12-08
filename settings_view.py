"""Read and update the core profile through AstrBot's authenticated Web API."""

import hashlib
import json
import os
import re
import shutil
import sqlite3
from functools import partial
from pathlib import Path
from tempfile import NamedTemporaryFile

from pydantic import ValidationError

from .activity_view import (
    build_diagnostic_report,
    read_activity,
    read_prompt_cache_stats,
)
from .adapters.host_models import configured_models, resolve_host_model
from .adapters.plugin_http import HTTPBinding
from .contracts import ScopeKey
from .diagnostic_read import DiagnosticInputs, DiagnosticReader, UNAVAILABLE
from .adapters.host_capabilities import host_capabilities_metadata
from .group_observation import group_observation_metadata, w5_optimization_metadata
from .audience_sharing import autonomous_sharing_metadata
from .autonomous_interest import autonomous_interest_metadata
from .group_expression import personalization_admin_metadata
from .media_review_jobs import media_full_review_metadata, media_route_metadata, media_w4_metadata
from .memory.lifecycle import memory_v2_metadata
from .social_affect import social_affect_metadata
from .mvp0 import MVP0Profile
from .people_view import apply_people_operation, read_people
from .qq_expression import qq_expression_metadata
from .rolling_summary import memory_continuity_metadata
from .scene_prompts import (
    SCENE_KEYS,
    inspect_saved_scene_prompts,
    scene_prompt_metadata,
    validate_scene_prompts,
    validate_scene_template,
)
from .store import StoreError

MEDIA_ROLES = ("vision", "asr", "audio", "video")
ROLES = ("text", "expression", *MEDIA_ROLES, "embedding")
SWITCHES = ("memory_enabled", "m4_enabled", "m5_enabled")
TOOLS = ("ffmpeg_path", "ffprobe_path")
GROUP_OBSERVATION_FIELDS = (
    "m4_batch_enabled",
    "m4_wait_enabled",
    "m4_batch_window_ms",
    "m4_batch_max_messages",
    "m4_wait_max_ms",
    "m4_background_pending_limit",
)
MEMORY_CONTINUITY_FIELDS = (
    "memory_extraction_v2_enabled",
    "memory_recall_relax_enabled",
    "memory_recall_window_days",
    "rolling_summary_enabled",
    "rolling_summary_trigger_messages",
    "rolling_summary_keep_recent",
    "rolling_summary_ttl_hours",
)
QQ_EXPRESSION_FIELDS = (
    "qq_quote_enabled",
    "qq_quote_mode",
    "multi_segment_delivery_enabled",
    "casual_bubble_split_enabled",
    "casual_bubble_max_segments",
    "typing_simulation_enabled",
    "typing_delay_max_ms",
    "qq_emoji_enabled",
    "qq_emoji_allowed_scopes",
    "qq_voice_enabled",
)
AUTONOMOUS_SHARING_FIELDS = (
    "audience_isolation_enabled",
    "link_preread_enabled",
    "link_preread_allowed_scopes",
    "link_preread_daily_limit",
    "autonomous_share_mode",
    "autonomous_share_allowed_scopes",
    "share_quiet_hours_start",
    "share_quiet_hours_end",
    "share_followup_window_ms",
)
PERSONALIZATION_ADMIN_FIELDS = (
    "group_expression_enabled",
    "group_expression_max_phrases",
    "reminder_confirm_card_enabled",
    "reminder_draft_ttl_ms",
    "memory_management_view_enabled",
)
AUTONOMOUS_INTEREST_FIELDS = (
    "autonomous_interest_v1_enabled",
    "autonomous_interest_help_scope",
)
MEDIA_FULL_REVIEW_FIELDS = (
    "media_full_review_enabled",
    "media_full_review_on_share",
)
MEDIA_ROUTE_FIELDS = ("media_review_route_mode",)
MEDIA_W4_FIELDS = (
    "media_chapter_entities_enabled",
    "media_segment_parallel_tracks_enabled",
)
MEMORY_V2_FIELDS = (
    "memory_vector_enabled",
    "memory_humanization_enabled",
    "person_card_enabled",
    "self_experience_enabled",
    "memory_drain_enabled",
)
SOCIAL_AFFECT_FIELDS = (
    "group_mood_enabled",
    "joke_boundary_enabled",
    "reply_temperature_enabled",
    "private_burst_merge_enabled",
    "group_expression_auto_candidates_enabled",
)
W5_OPTIMIZATION_FIELDS = (
    "expression_fallback_to_main_enabled",
    "expression_fast_path_enabled",
    "qq_semantic_emoji_enabled",
    "proactive_circuit_breaker_enabled",
)
HOST_CAPABILITY_FIELDS = ("host_capabilities_enabled",)
HOT_CONFIG_FIELDS: frozenset[str] = frozenset(
    {
        "scene_prompts_enabled",
        "scene_prompts",
        "memory_recall_relax_enabled",
        "memory_recall_window_days",
        "qq_quote_enabled",
        "qq_quote_mode",
        "casual_bubble_split_enabled",
        "casual_bubble_max_segments",
        "typing_simulation_enabled",
        "typing_delay_max_ms",
        "qq_emoji_enabled",
        "qq_emoji_allowed_scopes",
        "qq_voice_enabled",
        "audience_isolation_enabled",
        "link_preread_enabled",
        "link_preread_allowed_scopes",
        "link_preread_daily_limit",
        "autonomous_share_mode",
        "autonomous_share_allowed_scopes",
        "share_quiet_hours_start",
        "share_quiet_hours_end",
        "share_followup_window_ms",
        "group_expression_enabled",
        "group_expression_max_phrases",
        "reminder_confirm_card_enabled",
        "reminder_draft_ttl_ms",
        "memory_management_view_enabled",
        "media_full_review_on_share",
        "media_review_route_mode",
        "media_chapter_entities_enabled",
        "media_segment_parallel_tracks_enabled",
        "memory_humanization_enabled",
        "person_card_enabled",
        "self_experience_enabled",
        "memory_drain_enabled",
        "group_mood_enabled",
        "joke_boundary_enabled",
        "reply_temperature_enabled",
        "private_burst_merge_enabled",
        "group_expression_auto_candidates_enabled",
        "expression_fallback_to_main_enabled",
        "expression_fast_path_enabled",
        "qq_semantic_emoji_enabled",
        "proactive_circuit_breaker_enabled",
    }
)
CONFIG_PRESETS: dict[str, dict] = {
    "steady_chat": {
        "id": "steady_chat",
        "label": "稳健对话",
        "description": "保留基础定向与低频群互动，关闭实验性拆分、主动分享扩展与长片深看。",
        "values": {
            "scene_prompts_enabled": True,
            "casual_bubble_split_enabled": False,
            "typing_simulation_enabled": False,
            "group_mood_enabled": True,
            "joke_boundary_enabled": True,
            "reply_temperature_enabled": False,
            "private_burst_merge_enabled": True,
            "expression_fallback_to_main_enabled": True,
            "expression_fast_path_enabled": True,
            "proactive_circuit_breaker_enabled": True,
        },
    },
    "natural_companion": {
        "id": "natural_companion",
        "label": "自然群聊与陪伴",
        "description": "开启拟人化记忆衰减、人卡分量、双气泡、群氛围/玩笑护栏与语义表情池（需开启对应记忆与主动群基础开关）。",
        "values": {
            "scene_prompts_enabled": True,
            "memory_humanization_enabled": True,
            "person_card_enabled": True,
            "self_experience_enabled": True,
            "memory_drain_enabled": True,
            "group_mood_enabled": True,
            "joke_boundary_enabled": True,
            "reply_temperature_enabled": True,
            "private_burst_merge_enabled": True,
            "group_expression_enabled": True,
            "group_expression_auto_candidates_enabled": True,
            "expression_fallback_to_main_enabled": True,
            "expression_fast_path_enabled": True,
            "proactive_circuit_breaker_enabled": True,
        },
    },
    "full_exploration": {
        "id": "full_exploration",
        "label": "完整探索与长片深看",
        "description": "在自然陪伴基础上打开跨章实体词表、分轨并发、链接预读与受控自主分享（依赖已启用媒体深看与记忆）。",
        "values": {
            "scene_prompts_enabled": True,
            "memory_humanization_enabled": True,
            "person_card_enabled": True,
            "self_experience_enabled": True,
            "memory_drain_enabled": True,
            "group_mood_enabled": True,
            "joke_boundary_enabled": True,
            "reply_temperature_enabled": True,
            "private_burst_merge_enabled": True,
            "audience_isolation_enabled": True,
            "link_preread_enabled": True,
            "media_chapter_entities_enabled": True,
            "media_segment_parallel_tracks_enabled": True,
            "media_review_route_mode": "adaptive",
            "expression_fallback_to_main_enabled": True,
            "expression_fast_path_enabled": True,
            "proactive_circuit_breaker_enabled": True,
        },
    },
}
FIELDS = (
    *SWITCHES,
    "memory_maintenance_limit",
    "m4_groups",
    "channel_accounts",
    *TOOLS,
    "scene_prompts_enabled",
    "scene_prompts",
    *GROUP_OBSERVATION_FIELDS,
    *MEMORY_CONTINUITY_FIELDS,
    *QQ_EXPRESSION_FIELDS,
    *AUTONOMOUS_SHARING_FIELDS,
    *PERSONALIZATION_ADMIN_FIELDS,
    *AUTONOMOUS_INTEREST_FIELDS,
    *MEDIA_FULL_REVIEW_FIELDS,
    *MEDIA_ROUTE_FIELDS,
    *MEDIA_W4_FIELDS,
    *MEMORY_V2_FIELDS,
    *SOCIAL_AFFECT_FIELDS,
    *W5_OPTIMIZATION_FIELDS,
    *HOST_CAPABILITY_FIELDS,
)


def bindings(profile):
    return {
        "text": {
            key: getattr(profile, key)
            for key in ("model", "provider_id", "connection_path", "use_astrbot")
        },
        "expression": (
            {
                **profile.expression.model_dump(),
                "connection_path": None,
                "use_astrbot": True,
            }
            if profile.expression is not None
            else None
        ),
        **{
            role: entry.model_dump() if (entry := getattr(profile, role)) else None
            for role in (*MEDIA_ROLES, "embedding")
        },
    }


def source_id(binding):
    identity = json.dumps([binding["provider_id"], binding["connection_path"]])
    return hashlib.sha256(identity.encode()).hexdigest()[:24]


def host_source_id(provider, model):
    return "astrbot:" + hashlib.sha256(json.dumps([provider, model]).encode()).hexdigest()


def inspect_binding(binding, *, override, role="text"):
    return HTTPBinding.load(
        Path(binding["connection_path"]),
        provider_id=binding["provider_id"],
        model=binding["model"],
        allow_model_override=override,
        endpoint_suffix="/embeddings" if role == "embedding" else "/chat/completions",
    )


def model_view(profile, *, host_models=None):
    result = {}
    for role, binding in bindings(profile).items():
        result[role] = None
        if not binding:
            continue
        model, provider = binding["model"], binding["provider_id"]
        host = binding["use_astrbot"]
        if host:
            source = host_source_id(provider, model)
        else:
            source = source_id(binding) if binding["connection_path"] else None
        entry = result[role] = {"model": model, "provider": provider, "source": source}
        if host_models is not None and source:
            try:
                if host:
                    host_role = "text" if role == "expression" else role
                    checked = resolve_host_model(host_models, host_role, provider, model)
                else:
                    checked = inspect_binding(
                        binding,
                        override=profile.version == "mvp0-plugin-qq-v1",
                        role=role,
                    )
                if role in ("asr", "audio"):
                    entry["audio_input"] = checked.audio_input
            except StoreError as error:
                entry["error"] = error.code
            except ValueError:
                entry["error"] = "MVP0_CONNECTION_INVALID"
    return result


def legacy_bindings(profile):
    return (
        binding
        for binding in (
            *(entry.model_dump() for entry in profile.legacy_models.values()),
            *bindings(profile).values(),
        )
        if binding and binding["connection_path"]
    )


def connections(*profiles):
    return {
        source_id(binding): binding
        for profile in profiles
        if profile is not None
        for binding in legacy_bindings(profile)
    }


def host_options(models):
    return {
        host_source_id(provider_id, binding.model): {
            "provider": provider_id,
            "model": binding.model,
            "roles": roles,
        }
        for provider_id, (binding, roles) in models.items()
    }


def source_options(config, available, *profiles):
    models = {}
    for profile in profiles:
        if profile is not None:
            for binding in legacy_bindings(profile):
                models.setdefault(source_id(binding), set()).add(binding["model"])
    local_models = {}
    for entry in config.get("provider") or ():
        if not isinstance(entry, dict):
            continue
        model = entry.get("model")
        provider = entry.get("provider_source_id") or entry.get("id")
        if isinstance(provider, str) and isinstance(model, str) and model.strip():
            local_models.setdefault(provider, set()).add(model)
    counts = {}
    for binding in available.values():
        provider = binding["provider_id"]
        counts[provider] = counts.get(provider, 0) + 1
    used = {}
    result = []
    for identity, binding in available.items():
        provider = binding["provider_id"]
        used[provider] = used.get(provider, 0) + 1
        label = (
            f"{provider} · 连接 {used[provider]}" if counts[provider] > 1 else provider
        )
        result.append(
            {
                "id": identity,
                "label": label,
                "models": sorted(models[identity] | local_models.get(provider, set())),
            }
        )
    return result


def executable(path):
    return bool(
        path
        and Path(path).is_absolute()
        and not path.startswith(("//", "\\\\"))
        and shutil.which(path)
    )


def classify_profile_changes(
    previous: MVP0Profile, updated: MVP0Profile, *, models_changed: bool = False
) -> dict:
    """Split changed MVP0Profile fields into hot-applicable fields vs reload-required cold fields."""
    hot_fields: list[str] = []
    cold_fields: list[str] = ["models"] if models_changed else []
    for name in MVP0Profile.model_fields:
        if name == "legacy_models":
            continue
        if getattr(previous, name) != getattr(updated, name):
            if name in HOT_CONFIG_FIELDS:
                hot_fields.append(name)
            else:
                cold_fields.append(name)
    return {
        "hot_fields": hot_fields,
        "cold_fields": cold_fields,
        "can_hot_apply": bool(hot_fields) and not cold_fields,
    }


def probe_model_capabilities(
    profile: MVP0Profile, *, host_models: dict | None = None, conn=None, cache_stats=None
) -> dict:
    """Summarize tool, vision, audio, video, and prompt-cache capabilities for configured roles."""
    if conn is not None and cache_stats is None:
        cache_stats = read_prompt_cache_stats(conn)
    cache_verified = bool(cache_stats and cache_stats.get("cached_prompt_tokens", 0) > 0)
    results: dict[str, dict] = {}
    for role, binding in bindings(profile).items():
        if not binding:
            results[role] = {
                "configured": False,
                "provider": None,
                "model": None,
                "supports_tools": False,
                "supports_vision": False,
                "supports_audio": False,
                "supports_video": False,
                "supports_prompt_cache": False,
                "cache_verified_from_ledger": False,
            }
            continue
        model_id = str(binding.get("model") or "")
        provider = str(binding.get("provider_id") or "")
        use_host = bool(binding.get("use_astrbot"))
        host_roles: tuple[str, ...] = ()
        if use_host and host_models and provider in host_models:
            host_roles = tuple(host_models[provider][1])
        model_lower = model_id.lower()
        supports_tools = role == "text"
        supports_vision = role == "vision" or "vision" in host_roles or any(
            k in model_lower for k in ("vl", "vision", "gemini", "gpt-4o", "omni")
        )
        supports_audio = role in ("asr", "audio") or "audio" in host_roles or "omni" in model_lower
        supports_video = role == "video" or "video" in host_roles or (
            "gemini" in model_lower and role == "video"
        )
        supports_prompt_cache = role in ("text", "expression") and (
            cache_verified
            or any(k in model_lower for k in ("deepseek", "claude", "gemini", "gpt", "qwen"))
        )
        results[role] = {
            "configured": True,
            "provider": provider,
            "model": model_id,
            "supports_tools": supports_tools,
            "supports_vision": supports_vision,
            "supports_audio": supports_audio,
            "supports_video": supports_video,
            "supports_prompt_cache": supports_prompt_cache,
            "cache_verified_from_ledger": cache_verified and role in ("text", "expression"),
        }
    return results


def _read_overview_ledger(conn, task_id=None):
    schema = conn.execute("SELECT MAX(version) FROM yy_schema_migrations").fetchone()[0]
    task = None
    if task_id is not None:
        row = conn.execute(
            "SELECT t.state, s.operation_id FROM yy_tasks t "
            "LEFT JOIN yy_task_steps s ON s.task_id=t.id AND s.step_no=0 WHERE t.id=?",
            (task_id,),
        ).fetchone()
        if row:
            task = {"state": row[0], "result": row[1]}
    return {"schema": schema, "bilibili_task": task, "prompt_cache_stats": read_prompt_cache_stats(conn)}


class SettingsView:
    def __init__(self, plugin):
        self.plugin = plugin

    def register(self, context):
        self.context = context
        register = getattr(context, "register_web_api", None)
        if register is not None:
            route = "/astrbot_plugin_yingying_core/settings"
            register(route, self.load, ["GET"], "Read Yingying settings")
            register(route, self.save, ["POST"], "Save Yingying settings")
            register(
                "/astrbot_plugin_yingying_core/activity", self.activity, ["GET"],
                "Read Yingying activity",
            )
            register(
                "/astrbot_plugin_yingying_core/memory_people", self.people, ["GET"],
                "Read Yingying memory and known people",
            )
            register(
                "/astrbot_plugin_yingying_core/memory_people", self.people_save, ["POST"],
                "Associate Yingying accounts as one person",
            )
            register(
                "/astrbot_plugin_yingying_core/logs", self.logs, ["GET"],
                "Read bounded in-memory diagnostic logs",
            )
            register(
                "/astrbot_plugin_yingying_core/diagnostics", self.diagnostics, ["GET"],
                "Read read-only ledger diagnostic report",
            )
            register(
                "/astrbot_plugin_yingying_core/db_health/check",
                self.check_db_health,
                ["POST"],
                "Run isolated read-only DB integrity check",
            )

    def _profile(self):
        filename = self.plugin.config.get("mvp0_profile_path")
        if not isinstance(filename, str) or not Path(filename).is_absolute():
            raise StoreError("PROFILE_REQUIRED")
        path = Path(filename).resolve()
        raw = path.read_bytes()
        return path, raw, MVP0Profile.model_validate_json(raw)

    def _active(self):
        runtime = self.plugin.runtime
        return runtime.release_profile if runtime and runtime.state == "ready" else None

    def _runtime_status(self):
        runtime = self.plugin.runtime
        enabled = self.plugin.config.get("enabled", False)
        error = self.plugin.lifecycle_error
        state = (
            "failed"
            if error
            else runtime.state
            if runtime
            else "starting"
            if self.plugin.startup and not self.plugin.startup.done()
            else "idle"
            if enabled
            else "disabled"
        )
        if state in {"failed", "corrupt", "read_only"} and error is None:
            error = (
                "DB_CORRUPT_READ_ONLY"
                if state == "corrupt"
                else "OWNER_LOCK_HELD"
                if state == "read_only"
                else "RUNTIME_BACKGROUND_FAILED"
            )
        return {"enabled": enabled, "state": state, "error": error}

    def _config(self):
        get_config = getattr(self.context, "get_config", None)
        return get_config() if get_config else {}

    def _overview(self, active, ledger):
        from .adapters.web_reading import describe_web_search

        runtime = self.plugin.runtime
        config = self._config()
        settings = config.get("provider_settings", {})
        loaded_web = getattr(runtime, "web_reading", None) if active else None
        web_search = describe_web_search(settings, loaded_adapter=loaded_web)
        return {
            **self._runtime_status(),
            "schema": ledger.get("schema"),
            "loaded_models": model_view(active) if active else {},
            "loaded_settings": {key: getattr(active, key) for key in FIELDS}
            if active
            else None,
            "tavily": {
                "enabled": bool(settings.get("web_search")),
                "selected": settings.get("websearch_provider") == "tavily",
                "configured": bool(settings.get("websearch_tavily_key")),
                "loaded": bool(
                    loaded_web and getattr(loaded_web, "provider", "tavily") == "tavily"
                ),
            },
            "web_search": web_search,
        }, config

    def _account(self, platform, account, loaded):
        getter = getattr(self.context, "get_platform_inst", None)
        return {
            "platform": platform,
            "account": account,
            "registered": bool(getter and getter(platform) is not None),
            "loaded": loaded,
        }

    def _platforms(self, profile, active, ledger):
        runtime = self.plugin.runtime
        getter = getattr(self.context, "get_platform_inst", None)
        active_accounts = (
            {
                (item.platform_instance, item.self_account)
                for item in active.resolved_accounts(include_disabled=False)
            }
            if active is not None
            else set()
        )
        runtime_statuses = (
            {
                (item["platform"], item["account"]): item
                for item in runtime.account_statuses()
            }
            if active is not None and callable(getattr(runtime, "account_statuses", None))
            else {}
        )
        from .adapters.host_channels import HostChannelIngress
        from .mvp0 import ChannelAccount

        unified_accounts = []
        qq = []
        channel_accounts = []
        for item in profile.resolved_accounts(include_disabled=True):
            key = (item.platform_instance, item.self_account)
            loaded = item.enabled and (key in active_accounts)
            rt_status = runtime_statuses.get(key)
            registered = bool(getter and getter(item.platform_instance) is not None)
            if item.adapter in {"qq_official", "aiocqhttp"}:
                available = rt_status["available"] if rt_status is not None else registered
                reason = rt_status["reason"] if rt_status is not None else (None if registered else "MVP0_ACCOUNT_UNAVAILABLE")
                qq.append(
                    {
                        "platform": item.platform_instance,
                        "adapter": item.adapter,
                        "account": item.self_account,
                        "enabled": item.enabled,
                        "registered": registered,
                        "available": available,
                        "loaded": loaded,
                        "reason": reason,
                    }
                )
            else:
                binding = HostChannelIngress(
                    self.context,
                    ChannelAccount(
                        platform_instance=item.platform_instance,
                        adapter=item.adapter,
                        self_account=item.self_account,
                        allow_private=item.allow_private,
                        groups=item.groups,
                        m4_groups=item.m4_groups,
                        active_send=item.active_send,
                    ),
                )
                reason = None
                try:
                    platform = binding._platform()
                    registered = True
                    available = binding._self_id(platform) == item.self_account
                    if not available:
                        reason = "CHANNEL_ACCOUNT_MISMATCH"
                except StoreError as error:
                    registered = available = False
                    reason = error.code
                channel_accounts.append(
                    {
                        "platform": item.platform_instance,
                        "adapter": item.adapter,
                        "account": item.self_account,
                        "enabled": item.enabled,
                        "registered": registered,
                        "available": available,
                        "loaded": loaded,
                        "private": item.allow_private,
                        "groups": item.groups,
                        "active_send": item.active_send,
                        "receipt": "unknown",
                        "reason": reason,
                    }
                )
            unified_accounts.append(
                {
                    "platform": item.platform_instance,
                    "adapter": item.adapter,
                    "account": item.self_account,
                    "enabled": item.enabled,
                    "registered": registered,
                    "available": available,
                    "loaded": loaded,
                    "private": item.allow_private,
                    "groups": item.groups,
                    "m4_groups": item.m4_groups,
                    "active_send": item.active_send,
                    "reason": reason,
                }
            )
        visit = profile.n5_bilibili
        bilibili = None
        if visit:
            bilibili = {
                "bvid": visit.bvid,
                "read_only": visit.read_only,
                "task": ledger.get("bilibili_task") if active and visit == active.n5_bilibili else None,
            }
        discovered = []
        live_instances = getattr(getattr(self.context, "platform_manager", None), "platform_insts", ())
        for instance in live_instances:
            meta = instance.meta()
            if meta.name not in {"qq_official", "aiocqhttp"}:
                discovered.append({"platform": meta.id, "adapter": meta.name})
        return {
            "accounts": unified_accounts,
            "qq": qq,
            "bilibili": bilibili,
            "channel_accounts": channel_accounts,
            "discovered_channels": discovered,
        }

    def _view(self, raw=None, profile=None, *, issue=None, changed=False, ledger=None, ledger_issue=None):
        active = self._active()
        runtime = self.plugin.runtime
        if ledger is None:
            ledger = {}
            if active is not None:
                try:
                    task = getattr(runtime, "n5", None)
                    ledger = _read_overview_ledger(runtime.repository.connection, getattr(task, "task_id", None))
                except sqlite3.Error:
                    ledger_issue = UNAVAILABLE
        overview, config = self._overview(active, ledger)
        result = {**overview, "editable": False, "profile_issue": issue}
        if profile is None:
            return result
        cache_stats = None if ledger_issue else ledger.get("prompt_cache_stats") or read_prompt_cache_stats(None)
        host_models = configured_models(config)
        from .account_commands import inspect_legacy_admins

        all_groups: list[str] = []
        for account in profile.resolved_accounts(include_disabled=False):
            for group in account.groups:
                if group not in all_groups:
                    all_groups.append(group)
        if not all_groups and profile.owned_scope is not None:
            all_groups.append(ScopeKey.parse(profile.owned_scope).conversation_id)
        try:
            admin_conn = (
                runtime.repository.connection
                if active is not None and runtime is not None and not ledger_issue
                else None
            )
            admin_identities_status = inspect_legacy_admins(
                admin_conn,
                profile=profile,
                legacy_admin_ids=(config or {}).get("admins_id") or (),
            )
        except sqlite3.Error:
            admin_identities_status = inspect_legacy_admins(
                None,
                profile=profile,
                legacy_admin_ids=(config or {}).get("admins_id") or (),
            )
        return {
            **result,
            "revision": hashlib.sha256(raw).hexdigest(),
            "editable": profile.version == "mvp0-plugin-qq-v1",
            "models": model_view(profile, host_models=host_models),
            "expression_model_schema": {
                "label": "语言表达模型",
                "description": "可选的独立语言表达模型。留空使用现有文本模型流程。",
                "type": "astrbot_model",
                "default": None,
                "host_role": "text",
                "applies_to": "当前发布配置接管的 QQ 会话",
                "takes_effect": "插件重载后生效",
            },
            "astrbot_models": host_options(host_models),
            "legacy_models": {
                role: {"source": source_id(binding.model_dump()), "model": binding.model}
                for role, binding in profile.legacy_models.items()
            },
            "sources": source_options(
                config, connections(active, profile), active, profile
            ),
            "settings": {key: getattr(profile, key) for key in FIELDS},
            "memory_required": bool(
                profile.n5_bilibili or profile.maintenance_recovery_once
            ),
            "daily_limit": profile.daily_limit,
            "groups": tuple(all_groups),
            "loaded_qq_m4_group_count": (
                sum(
                    len(account.m4_groups) for account in active.resolved_accounts()
                    if account.adapter in {"qq_official", "aiocqhttp"}
                )
                if active is not None else None
            ),
            "admin_identities_status": admin_identities_status,
            "tools": {key: executable(getattr(profile, key)) for key in TOOLS},
            "scene_prompts_schema": scene_prompt_metadata(),
            "scene_prompts_status": {
                "saved": inspect_saved_scene_prompts(profile.scene_prompts),
                "loaded": (
                    self.plugin.runtime.scene_prompts.snapshot()
                    if active and hasattr(self.plugin.runtime, "scene_prompts")
                    else None
                ),
            },
            "group_observation_schema": group_observation_metadata(),
            "group_observation_status": {
                "saved": {
                    "batch_enabled": profile.m4_batch_enabled,
                    "wait_enabled": profile.m4_wait_enabled,
                    "batch_window_ms": profile.m4_batch_window_ms,
                    "batch_max_messages": profile.m4_batch_max_messages,
                    "wait_max_ms": profile.m4_wait_max_ms,
                    "background_pending_limit": profile.m4_background_pending_limit,
                },
                "loaded": (
                    {
                        "batch_enabled": active.m4_batch_enabled,
                        "wait_enabled": active.m4_wait_enabled,
                        "batch_window_ms": active.m4_batch_window_ms,
                        "batch_max_messages": active.m4_batch_max_messages,
                        "wait_max_ms": active.m4_wait_max_ms,
                        "background_pending_limit": active.m4_background_pending_limit,
                    }
                    if active
                    else None
                ),
            },
            "memory_continuity_schema": memory_continuity_metadata(),
            "memory_continuity_status": {
                "saved": {
                    "extraction_v2_enabled": profile.memory_extraction_v2_enabled,
                    "recall_relax_enabled": profile.memory_recall_relax_enabled,
                    "recall_window_days": profile.memory_recall_window_days,
                    "rolling_summary_enabled": profile.rolling_summary_enabled,
                    "rolling_summary_trigger_messages": profile.rolling_summary_trigger_messages,
                    "rolling_summary_keep_recent": profile.rolling_summary_keep_recent,
                    "rolling_summary_ttl_hours": profile.rolling_summary_ttl_hours,
                },
                "loaded": (
                    {
                        "extraction_v2_enabled": active.memory_extraction_v2_enabled,
                        "recall_relax_enabled": active.memory_recall_relax_enabled,
                        "recall_window_days": active.memory_recall_window_days,
                        "rolling_summary_enabled": active.rolling_summary_enabled,
                        "rolling_summary_trigger_messages": active.rolling_summary_trigger_messages,
                        "rolling_summary_keep_recent": active.rolling_summary_keep_recent,
                        "rolling_summary_ttl_hours": active.rolling_summary_ttl_hours,
                    }
                    if active
                    else None
                ),
            },
            "qq_expression_schema": qq_expression_metadata(),
            "qq_expression_status": {
                "saved": {
                    key: getattr(profile, key) for key in QQ_EXPRESSION_FIELDS
                },
                "loaded": (
                    {key: getattr(active, key) for key in QQ_EXPRESSION_FIELDS}
                    if active
                    else None
                ),
            },
            "autonomous_sharing_schema": autonomous_sharing_metadata(),
            "autonomous_sharing_status": {
                "saved": {
                    key: getattr(profile, key) for key in AUTONOMOUS_SHARING_FIELDS
                },
                "loaded": (
                    {key: getattr(active, key) for key in AUTONOMOUS_SHARING_FIELDS}
                    if active
                    else None
                ),
            },
            "personalization_admin_schema": personalization_admin_metadata(),
            "personalization_admin_status": {
                "saved": {
                    key: getattr(profile, key) for key in PERSONALIZATION_ADMIN_FIELDS
                },
                "loaded": (
                    {key: getattr(active, key) for key in PERSONALIZATION_ADMIN_FIELDS}
                    if active
                    else None
                ),
            },
            "autonomous_interest_schema": autonomous_interest_metadata(),
            "autonomous_interest_status": {
                "saved": {
                    key: getattr(profile, key) for key in AUTONOMOUS_INTEREST_FIELDS
                },
                "loaded": (
                    {key: getattr(active, key) for key in AUTONOMOUS_INTEREST_FIELDS}
                    if active
                    else None
                ),
            },
            "media_full_review_schema": media_full_review_metadata(),
            "media_full_review_status": {
                "saved": {
                    key: getattr(profile, key) for key in MEDIA_FULL_REVIEW_FIELDS
                },
                "loaded": (
                    {key: getattr(active, key) for key in MEDIA_FULL_REVIEW_FIELDS}
                    if active
                    else None
                ),
            },
            "media_route_schema": media_route_metadata(),
            "media_route_status": {
                "saved": {key: getattr(profile, key) for key in MEDIA_ROUTE_FIELDS},
                "loaded": (
                    {key: getattr(active, key) for key in MEDIA_ROUTE_FIELDS}
                    if active
                    else None
                ),
            },
            "media_w4_schema": media_w4_metadata(),
            "media_w4_status": {
                "saved": {key: getattr(profile, key) for key in MEDIA_W4_FIELDS},
                "loaded": (
                    {key: getattr(active, key) for key in MEDIA_W4_FIELDS}
                    if active
                    else None
                ),
            },
            "memory_v2_schema": memory_v2_metadata(),
            "memory_v2_status": {
                "saved": {key: getattr(profile, key) for key in MEMORY_V2_FIELDS},
                "loaded": (
                    {key: getattr(active, key) for key in MEMORY_V2_FIELDS}
                    if active
                    else None
                ),
            },
            "social_affect_schema": social_affect_metadata(),
            "social_affect_status": {
                "saved": {key: getattr(profile, key) for key in SOCIAL_AFFECT_FIELDS},
                "loaded": (
                    {key: getattr(active, key) for key in SOCIAL_AFFECT_FIELDS}
                    if active
                    else None
                ),
            },
            "w5_optimization_schema": w5_optimization_metadata(),
            "w5_optimization_status": {
                "saved": {key: getattr(profile, key) for key in W5_OPTIMIZATION_FIELDS},
                "loaded": (
                    {key: getattr(active, key) for key in W5_OPTIMIZATION_FIELDS}
                    if active
                    else None
                ),
            },
            "host_capabilities_schema": host_capabilities_metadata(),
            "host_capabilities_status": {
                "saved": {key: getattr(profile, key) for key in HOST_CAPABILITY_FIELDS},
                "loaded": (
                    {key: getattr(active, key) for key in HOST_CAPABILITY_FIELDS}
                    if active
                    else None
                ),
                "catalog": (
                    self.plugin.runtime.host_capabilities.status_snapshot()
                    if getattr(self.plugin.runtime, "host_capabilities", None) is not None
                    else None
                ),
            },
            "media_capabilities": {
                "saved": {
                    "vision": bool(profile.vision),
                    "asr": bool(profile.asr),
                    "audio": bool(profile.audio),
                    "video": bool(profile.video),
                    "native_video": bool(profile.video),
                    "ffmpeg": executable(profile.ffmpeg_path),
                    "ffprobe": executable(profile.ffprobe_path),
                },
                "loaded": (
                    {
                        "vision": bool(active.vision),
                        "asr": bool(active.asr),
                        "audio": bool(active.audio),
                        "video": bool(active.video),
                        "native_video": bool(active.video),
                        "ffmpeg": executable(active.ffmpeg_path),
                        "ffprobe": executable(active.ffprobe_path),
                    }
                    if active
                    else None
                ),
            },
            "pending": (
                active != profile.model_copy(update={"legacy_models": active.legacy_models})
                if active else bool(changed or overview["enabled"])
            ),
            "config_hot_fields": sorted(HOT_CONFIG_FIELDS),
            "config_presets": CONFIG_PRESETS,
            "model_probe": probe_model_capabilities(
                profile, host_models=host_models, cache_stats=cache_stats
            ),
            "prompt_cache_stats": cache_stats,
            **({"prompt_cache_issue": ledger_issue} if ledger_issue else {}),
            "db_health": (
                dict(runtime.repository.last_health_check)
                if runtime is not None and runtime.repository.last_health_check is not None
                else None
            ),
            "ownership": (
                runtime.ownership_status()
                if runtime is not None and callable(getattr(runtime, "ownership_status", None))
                else None
            ),
            **self._platforms(profile, active, ledger),
        }

    @staticmethod
    def _error(error, field=None, detail=None):
        if isinstance(error, ValidationError):
            details = error.errors(include_input=False)
            fields = [
                str(item["loc"][0])
                for item in details
                if item["loc"] and item["loc"][0] in MVP0Profile.model_fields
            ]
            cause = str(details[0].get("ctx", {}).get("error", ""))
            code = (
                cause
                if re.fullmatch(r"[A-Z][A-Z_0-9]{2,64}", cause)
                else "PROFILE_INVALID"
            )
        elif isinstance(error, StoreError):
            code, fields = error.code, []
        else:
            code, fields = "PROFILE_IO_ERROR", []
        fields = [field] if field else sorted(set(fields))
        message = code + (": " + ", ".join(fields) if fields else "")
        payload = {"status": "error", "message": message, "fields": fields}
        if detail is not None:
            payload["detail"] = detail
        return payload

    def read_logs(
        self,
        *,
        level: str | None = None,
        keyword: str | None = None,
        scope: str | None = None,
        limit: int = 100,
    ) -> dict:
        runtime = self.plugin.runtime
        buf = (
            getattr(runtime, "log_buffer", None)
            if runtime is not None
            else None
        ) or getattr(self.plugin, "log_buffer", None)
        if buf is None:
            return {"items": [], "total": 0, "capacity": 0}
        return buf.query(level=level, keyword=keyword, scope=scope, limit=limit)

    async def logs(self):
        level = keyword = scope = None
        limit = 100
        try:
            from astrbot.api.web import request
        except ImportError:
            try:
                from quart import request
            except ImportError:
                request = None
        args = None
        if request is not None:
            try:
                args = getattr(request, "args", None)
            except (LookupError, RuntimeError, AttributeError):
                args = None
        if args is not None:
            level = args.get("level")
            keyword = args.get("keyword")
            scope = args.get("scope")
            try:
                if args.get("limit") is not None:
                    limit = int(args.get("limit"))
            except (TypeError, ValueError):
                limit = 100
        return {
            "status": "success",
            "data": self.read_logs(level=level, keyword=keyword, scope=scope, limit=limit),
        }

    def read_diagnostics(self, *, scope: str | None = None, limit: int = 10) -> dict:
        status = self._runtime_status()
        if status["state"] not in {"ready", "corrupt", "read_only"} or self.plugin.runtime is None:
            return {**status, "report": None}
        try:
            report = build_diagnostic_report(self.plugin.runtime, scope=scope, limit=limit)
            return {**status, "report": report}
        except sqlite3.Error:
            return {**status, "report": None, "issue": "ACTIVITY_LEDGER_UNAVAILABLE"}

    async def _read_ledger(self, kind, runtime, status, parameters, reader):
        repository = runtime.repository
        profile = runtime.release_profile
        coordinator = getattr(runtime, "_diagnostic_reader", None)
        if coordinator is None:
            coordinator = runtime._diagnostic_reader = DiagnosticReader()

        def stamp():
            if (self.plugin.runtime is not runtime or runtime.repository is not repository
                    or runtime.release_profile is not profile or self._runtime_status() != status):
                return None
            try:
                return repository.connection.total_changes
            except sqlite3.Error:
                return None

        # Equivalent requests may share only within the same runtime and profile.
        key = (kind, id(self.plugin), id(repository), id(profile), status["state"], *parameters)
        return await coordinator.read(
            key, partial(DiagnosticInputs.capture, runtime, activity=kind == "activity"), reader, stamp,
        )

    async def diagnostics(self, *, scope: str | None = None, limit: int = 10):
        status = self._runtime_status()
        runtime = self.plugin.runtime
        report = issue = None
        if runtime is not None and status["state"] in {"ready", "corrupt", "read_only"}:
            report, issue = await self._read_ledger(
                "diagnostics", runtime, status, (scope, limit),
                partial(build_diagnostic_report, scope=scope, limit=limit),
            )
        data = {**self._runtime_status(), "report": report}
        if issue is not None:
            data["issue"] = issue
        return {"status": "success", "data": data}

    async def check_db_health(self):
        runtime = self.plugin.runtime
        status = self._runtime_status()
        if runtime is None or status["state"] not in {"ready", "corrupt", "read_only"}:
            return {"status": "error", "message": "RUNTIME_NOT_READY", "fields": []}
        health = await runtime.run_db_health_check(trigger="manual")
        return {
            "status": "success",
            "data": {**self._runtime_status(), "db_health": health},
        }

    async def activity(self):
        status = self._runtime_status()
        runtime = self.plugin.runtime
        snapshot = issue = None
        if runtime is not None and status["state"] in {"ready", "read_only"}:
            snapshot, issue = await self._read_ledger("activity", runtime, status, (), read_activity)
        return {
            "status": "success",
            "data": {**self._runtime_status(), "activity": snapshot, "issue": issue},
        }

    async def people(self):
        status = self._runtime_status()
        snapshot = None
        issue = None
        if status["state"] == "ready":
            try:
                snapshot = read_people(self.plugin.runtime)
            except sqlite3.Error:
                issue = "PEOPLE_LEDGER_UNAVAILABLE"
        return {
            "status": "success",
            "data": {**status, "people": snapshot, "issue": issue},
        }

    async def people_save(self):
        try:
            from astrbot.api.web import request
        except ImportError:
            from quart import request

            return self.people_update(await request.get_json(silent=True))
        return self.people_update(await request.json())

    def people_update(self, data):
        runtime = self.plugin.runtime
        try:
            if not runtime or runtime.state != "ready":
                raise StoreError("CORE_NOT_READY")
            return {"status": "success", "data": apply_people_operation(runtime, data)}
        except StoreError as error:
            return self._error(error)

    async def _read_settings_ledger(self):
        status = self._runtime_status()
        runtime = self.plugin.runtime
        if status["state"] != "ready" or runtime.release_profile is None:
            return {}, None
        task_id = getattr(getattr(runtime, "n5", None), "task_id", None)
        ledger, issue = await self._read_ledger(
            "settings", runtime, status, (task_id,),
            lambda view: _read_overview_ledger(view.repository.connection, task_id),
        )
        return ledger or {}, issue

    async def load(self):
        try:
            _, raw, profile = self._profile()
        except (OSError, StoreError, ValidationError, ValueError) as error:
            ledger, _ = await self._read_settings_ledger()
            return {"status": "success", "data": self._view(issue=self._error(error), ledger=ledger)}
        ledger, issue = await self._read_settings_ledger()
        return {"status": "success", "data": self._view(raw, profile, ledger=ledger, ledger_issue=issue)}

    async def save(self):
        try:
            from astrbot.api.web import request
        except ImportError:
            from quart import request

            data = await request.get_json(silent=True)
        else:
            data = await request.json()
        result = self._update_profile(data)
        if isinstance(result, dict):
            return result
        ledger, issue = await self._read_settings_ledger()
        return self._updated_view(result, ledger=ledger, ledger_issue=issue)

    def update(self, data):
        result = self._update_profile(data)
        return result if isinstance(result, dict) else self._updated_view(result)

    def _updated_view(self, updated, *, ledger=None, ledger_issue=None):
        content, profile, changed, hot_reload = updated
        result = self._view(content, profile, changed=changed, ledger=ledger, ledger_issue=ledger_issue)
        result["hot_reload"] = hot_reload
        return {"status": "success", "data": result}

    @staticmethod
    def _apply_qq_m4_groups(document, previous, selections):
        if not isinstance(selections, list):
            raise StoreError("INVALID_SETTINGS")
        accounts = {
            (item.platform_instance, item.self_account): item
            for item in previous.resolved_accounts()
            if item.adapter in {"qq_official", "aiocqhttp"}
        }
        changes = {}
        for selection in selections:
            if not isinstance(selection, dict) or set(selection) != {
                "platform_instance", "self_account", "m4_groups"
            }:
                raise StoreError("INVALID_SETTINGS")
            key = (selection["platform_instance"], selection["self_account"])
            groups = selection["m4_groups"]
            if (
                not all(isinstance(value, str) for value in key)
                or key in changes
                or not isinstance(groups, list)
                or any(not isinstance(group, str) for group in groups)
                or len(set(groups)) != len(groups)
            ):
                raise StoreError("INVALID_SETTINGS")
            account = accounts.get(key)
            if account is None or not set(groups).issubset(account.groups):
                raise StoreError("M4_ACCOUNT_GROUPS_INVALID")
            changes[key] = groups

        for field in ("accounts", "additional_qq_accounts"):
            for account in document.get(field, ()):
                key = (account["platform_instance"], account["self_account"])
                if key in changes:
                    account["m4_groups"] = changes.pop(key)
        if previous.owned_scope is not None:
            anchor = ScopeKey.parse(previous.owned_scope)
            key = (anchor.platform_instance, anchor.bot_account)
            if key in changes:
                document["m4_groups"] = changes[key]

    def _update_profile(self, data):
        field = None
        detail = None
        try:
            path, raw, previous = self._profile()
            if previous.version != "mvp0-plugin-qq-v1":
                raise StoreError("PROFILE_READ_ONLY")
            if not isinstance(data, dict) or set(data) - {
                "revision",
                "models",
                "qq_m4_groups",
                *FIELDS,
            }:
                raise StoreError("INVALID_SETTINGS")
            if data.get("revision") != hashlib.sha256(raw).hexdigest():
                raise StoreError("PROFILE_CHANGED")
            model_changes = data.get("models", {})
            if not isinstance(model_changes, dict) or set(model_changes) - set(ROLES):
                raise StoreError("INVALID_SETTINGS")
            document = json.loads(raw)
            had_legacy_keys = False
            for legacy_key in ("group_view_sampling_enabled", "group_view_frequency_pct"):
                if legacy_key in document:
                    document.pop(legacy_key, None)
                    had_legacy_keys = True
            available = connections(self._active(), previous)
            host = host_options(configured_models(self._config())) if model_changes else {}
            previous_bindings = bindings(previous)
            for role, choice in model_changes.items():
                field = role
                old = previous_bindings[role]
                if choice is None and role != "text":
                    if old and old["connection_path"]:
                        document.setdefault("legacy_models", {})[role] = old
                    document[role] = None
                    continue
                if not isinstance(choice, dict) or set(choice) != {"source", "model"}:
                    raise StoreError("INVALID_MODEL_SELECTION")
                identity, model = choice["source"], choice["model"]
                if not isinstance(identity, str) or not isinstance(model, str) or not model.strip():
                    raise StoreError("INVALID_MODEL_SELECTION")
                if identity.startswith("astrbot:"):
                    entry = host.get(identity)
                    host_role = "text" if role == "expression" else role
                    if (
                        entry is None
                        or host_role not in entry["roles"]
                        or model != entry["model"]
                    ):
                        raise StoreError("ASTRBOT_MODEL_UNAVAILABLE")
                    if old and old["connection_path"]:
                        document.setdefault("legacy_models", {})[role] = old
                    connection = {"provider_id": entry["provider"], "model": entry["model"]}
                    if role != "expression":
                        connection.update(connection_path=None, use_astrbot=True)
                else:
                    if role == "expression" or identity not in available:
                        raise StoreError("INVALID_MODEL_SELECTION")
                    connection = {**available[identity], "model": model.strip()}
                    connection.pop("use_astrbot", None)
                    try:
                        inspect_binding(connection, override=True, role=role)
                    except ValueError as error:
                        raise StoreError("MVP0_CONNECTION_INVALID") from error
                if role == "text":
                    if document.get("use_astrbot"):
                        document.pop("use_astrbot")
                    document.update(connection)
                else:
                    document[role] = connection
            field = None
            detail = None
            if "scene_prompts" in data:
                scene_patch = data["scene_prompts"]
                if not isinstance(scene_patch, dict):
                    field = "scene_prompts"
                    raise StoreError("INVALID_SETTINGS")
                merged = dict(document.get("scene_prompts") or {})
                for scene, value in scene_patch.items():
                    if scene not in SCENE_KEYS:
                        field, detail = "scene_prompts", str(scene)
                        raise StoreError("SCENE_PROMPT_UNKNOWN_SCENE")
                    if value is None:
                        merged.pop(scene, None)
                        continue
                    err_code, err_detail = validate_scene_template(scene, value)
                    if err_code is not None:
                        field = f"scene_prompts.{scene}"
                        detail = err_detail
                        raise StoreError(err_code)
                    merged[scene] = value
                remaining_errors = validate_scene_prompts(merged)
                if remaining_errors:
                    bad_scene, err_code, err_detail = remaining_errors[0]
                    field = (
                        f"scene_prompts.{bad_scene}"
                        if bad_scene in SCENE_KEYS
                        else "scene_prompts"
                    )
                    detail = err_detail
                    raise StoreError(err_code)
                if merged:
                    document["scene_prompts"] = merged
                else:
                    document.pop("scene_prompts", None)
            document.update(
                {
                    key: data[key]
                    for key in FIELDS
                    if key != "scene_prompts" and key in data
                }
            )
            if "autonomous_interest_help_scope" in document:
                val = document["autonomous_interest_help_scope"]
                if isinstance(val, str):
                    stripped = val.strip()
                    document["autonomous_interest_help_scope"] = stripped or None
            if (
                data.get("memory_enabled") is False
                and "memory_maintenance_limit" not in data
            ):
                document["memory_maintenance_limit"] = 0
            if data.get("media_full_review_enabled") is False:
                for key in (
                    "media_full_review_on_share",
                    "media_chapter_entities_enabled",
                    "media_segment_parallel_tracks_enabled",
                ):
                    if key not in data and document.get(key):
                        document[key] = False
            if (
                data.get("media_full_review_enabled") is False
                and "media_review_route_mode" not in data
                and document.get("media_review_route_mode", "legacy") != "legacy"
            ):
                document["media_review_route_mode"] = "legacy"
            if data.get("memory_enabled") is False:
                for key in (
                    "memory_extraction_v2_enabled",
                    "memory_recall_relax_enabled",
                    "rolling_summary_enabled",
                    "autonomous_interest_v1_enabled",
                    *MEMORY_V2_FIELDS,
                ):
                    if key not in data and document.get(key):
                        document[key] = False
                if (
                    "autonomous_interest_help_scope" not in data
                    and document.get("autonomous_interest_help_scope") is not None
                ):
                    document["autonomous_interest_help_scope"] = None
            if (
                "embedding" in model_changes
                and model_changes["embedding"] is None
                and "memory_vector_enabled" not in data
                and document.get("memory_vector_enabled")
            ):
                document["memory_vector_enabled"] = False
            if "qq_m4_groups" in data:
                field = "qq_m4_groups"
                if "m4_groups" in data or data.get("m4_enabled") is False:
                    raise StoreError("INVALID_SETTINGS")
                self._apply_qq_m4_groups(document, previous, data["qq_m4_groups"])
            if data.get("m4_enabled") is False and "m4_groups" not in data:
                document["m4_groups"] = []
            if data.get("m4_enabled") is False:
                if "m4_batch_enabled" not in data and document.get("m4_batch_enabled"):
                    document["m4_batch_enabled"] = False
                if "m4_wait_enabled" not in data and document.get("m4_wait_enabled"):
                    document["m4_wait_enabled"] = False
                if (
                    "proactive_circuit_breaker_enabled" not in data
                    and document.get("proactive_circuit_breaker_enabled")
                ):
                    document["proactive_circuit_breaker_enabled"] = False
            if (
                data.get("qq_emoji_enabled") is False
                and "qq_semantic_emoji_enabled" not in data
                and document.get("qq_semantic_emoji_enabled")
            ):
                document["qq_semantic_emoji_enabled"] = False
            if (
                data.get("m4_batch_enabled") is False
                and "m4_wait_enabled" not in data
                and document.get("m4_wait_enabled")
            ):
                document["m4_wait_enabled"] = False
            if (
                data.get("multi_segment_delivery_enabled") is False
                and "casual_bubble_split_enabled" not in data
                and document.get("casual_bubble_split_enabled")
            ):
                document["casual_bubble_split_enabled"] = False
            if (
                data.get("m5_enabled") is False
                and "reminder_confirm_card_enabled" not in data
                and document.get("reminder_confirm_card_enabled")
            ):
                document["reminder_confirm_card_enabled"] = False
            if (
                data.get("group_expression_enabled") is False
                and "group_expression_auto_candidates_enabled" not in data
                and document.get("group_expression_auto_candidates_enabled")
            ):
                document["group_expression_auto_candidates_enabled"] = False
            content = (
                json.dumps(document, ensure_ascii=False, indent=2) + "\n"
            ).encode()
            profile = MVP0Profile.model_validate_json(content)
            for key in TOOLS:
                tool = getattr(profile, key)
                if tool and tool != getattr(previous, key) and not executable(tool):
                    field = key
                    raise StoreError("TOOL_UNAVAILABLE")
            changed = profile != previous
            if not changed and not had_legacy_keys:
                content = raw
            change_plan = (
                classify_profile_changes(
                    previous, profile, models_changed=bool(model_changes)
                )
                if changed
                else {"hot_fields": [], "cold_fields": [], "can_hot_apply": False}
            )
            if changed or had_legacy_keys:
                self._replace(path, raw, content)
            hot_applied = False
            if (
                changed
                and change_plan["can_hot_apply"]
                and self._active() is not None
                and self.plugin.runtime is not None
            ):
                self.plugin.runtime.apply_hot_profile(
                    profile, changed_fields=tuple(change_plan["hot_fields"])
                )
                hot_applied = True
            return content, profile, changed and not hot_applied, {"applied": hot_applied, **change_plan}
        except (OSError, StoreError, ValidationError, ValueError) as error:
            return self._error(error, field, detail)

    @staticmethod
    def _replace(path, previous, content):
        with NamedTemporaryFile(
            dir=path.parent, prefix=".yingying-settings-", delete=False
        ) as buffer:
            temporary = Path(buffer.name)
        try:
            temporary.write_bytes(content)
            shutil.copymode(path, temporary)
            if path.read_bytes() != previous:
                raise StoreError("PROFILE_CHANGED")
            os.replace(temporary, path)
        finally:
            temporary.unlink(missing_ok=True)
