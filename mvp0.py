"""Validate the single-scope, tool-free initial release profile."""

import json
from pathlib import Path
from typing import Literal

from pydantic import Field, StrictBool, StrictInt, StrictStr, model_validator

from .contracts import ScopeKey, StrictContract


class QQAccount(StrictContract):
    platform_instance: StrictStr
    self_account: StrictStr
    allow_private: StrictBool = True
    groups: tuple[StrictStr, ...] = ()
    m4_groups: tuple[StrictStr, ...] = ()


class RegisteredAccount(StrictContract):
    """Unified peer account configuration across QQ Official, NapCat, WeChat, and Feishu."""

    platform_instance: StrictStr = Field(min_length=1, max_length=256, pattern=r"\S")
    adapter: StrictStr = Field(min_length=1, max_length=64, pattern=r"^[a-zA-Z0-9_.-]+$")
    self_account: StrictStr = Field(min_length=1, max_length=256, pattern=r"\S")
    enabled: StrictBool = True
    allow_private: StrictBool = True
    groups: tuple[StrictStr, ...] = Field(default=(), max_length=128)
    m4_groups: tuple[StrictStr, ...] = Field(default=(), max_length=128)
    active_send: StrictBool = False

    @model_validator(mode="after")
    def validate_registered(self):
        if (
            len(set(self.groups)) != len(self.groups)
            or len(set(self.m4_groups)) != len(self.m4_groups)
            or any(not group.strip() or len(group) > 256 for group in self.groups)
            or any(group not in self.groups for group in self.m4_groups)
            or (
                self.adapter == "qq_official"
                and self.self_account in {"qq_official", "unknown_selfid"}
            )
            or (
                self.adapter not in {"qq_official", "aiocqhttp"}
                and (
                    (self.m4_groups and not self.active_send)
                    or (self.adapter == "weixin_oc" and (self.groups or self.active_send))
                )
            )
        ):
            raise ValueError("REGISTERED_ACCOUNT_INVALID")
        return self


class AdminIdentity(StrictContract):
    """Domain-qualified administrator identity scoped by platform instance and bot account."""

    platform_instance: StrictStr = Field(min_length=1, max_length=256, pattern=r"\S")
    bot_account: StrictStr = Field(min_length=1, max_length=256, pattern=r"\S")
    external_user_id: StrictStr = Field(min_length=1, max_length=256, pattern=r"\S")


class ChannelAccount(StrictContract):
    """An explicitly allowed AstrBot account and its conversation targets."""

    platform_instance: StrictStr = Field(min_length=1, max_length=256, pattern=r"\S")
    adapter: StrictStr = Field(min_length=1, max_length=64, pattern=r"^[a-zA-Z0-9_.-]+$")
    self_account: StrictStr = Field(min_length=1, max_length=256, pattern=r"\S")
    allow_private: StrictBool = False
    groups: tuple[StrictStr, ...] = Field(default=(), max_length=128)
    m4_groups: tuple[StrictStr, ...] = Field(default=(), max_length=128)
    active_send: StrictBool = False

    @model_validator(mode="after")
    def validate_channels(self):
        if (
            self.adapter in {"aiocqhttp", "qq_official"}
            or len(set(self.groups)) != len(self.groups)
            or len(set(self.m4_groups)) != len(self.m4_groups)
            or any(not group.strip() or len(group) > 256 for group in self.groups)
            or any(group not in self.groups for group in self.m4_groups)
            or (self.m4_groups and not self.active_send)
            or (self.adapter == "weixin_oc" and (self.groups or self.active_send))
        ):
            raise ValueError("CHANNEL_ACCOUNT_INVALID")
        return self


class VisionConnection(StrictContract):
    provider_id: StrictStr = Field(min_length=1)
    model: StrictStr = Field(min_length=1)
    connection_path: StrictStr | None = None
    use_astrbot: StrictBool = False


class ExpressionConnection(StrictContract):
    """Select an enabled AstrBot text provider and its configured model."""

    provider_id: StrictStr = Field(min_length=1, max_length=256, pattern=r"\S")
    model: StrictStr = Field(min_length=1, max_length=256, pattern=r"\S")


class BilibiliVisit(StrictContract):
    cookie_path: StrictStr
    expected_uid: StrictStr = Field(pattern=r"^[1-9][0-9]{0,23}$")
    bvid: StrictStr | None = Field(default=None, pattern=r"^BV[0-9A-Za-z]{10}$")
    read_only: StrictBool = False


class MVP0Profile(StrictContract):
    """Keep release capabilities fixed instead of exposing unverified toggles."""

    version: Literal[
        "mvp0-v1",
        "mvp0-plugin-v1",
        "mvp0-plugin-m2-v1",
        "mvp0-plugin-m3-v1",
        "mvp0-plugin-qq-v1",
    ] = "mvp0-v1"
    owned_scope: StrictStr | None = None
    qq_group_allowlist: tuple[StrictStr, ...] = Field(default=(), max_length=128)
    additional_qq_accounts: tuple[QQAccount, ...] = ()
    channel_accounts: tuple[ChannelAccount, ...] = Field(default=(), max_length=32)
    accounts: tuple[RegisteredAccount, ...] = Field(default=(), max_length=64)
    admin_identities: tuple[AdminIdentity, ...] = Field(default=(), max_length=64)
    admin_person_ids: tuple[StrictStr, ...] = Field(default=(), max_length=32)
    m4_enabled: StrictBool = False
    m4_groups: tuple[StrictStr, ...] = Field(default=(), max_length=128)
    m5_enabled: StrictBool = False
    m6_enabled: StrictBool = False
    m6_cookie_path: StrictStr | None = None
    m6_expected_uid: StrictStr | None = Field(default=None, pattern=r"^[0-9]{1,24}$")
    n5_bilibili: BilibiliVisit | None = None
    database_path: StrictStr
    provider_id: StrictStr = Field(min_length=1)
    model: StrictStr = Field(min_length=1)
    persona_path: StrictStr
    persona_sha256: StrictStr = Field(pattern=r"^[0-9a-f]{64}$")
    deletion_manifest_path: StrictStr
    cutover_manifest_path: StrictStr
    framework_manifest_path: StrictStr | None = None
    connection_path: StrictStr | None = None
    use_astrbot: StrictBool = False
    expression: ExpressionConnection | None = None
    vision: VisionConnection | None = None
    asr: VisionConnection | None = None
    audio: VisionConnection | None = None
    video: VisionConnection | None = None
    embedding: VisionConnection | None = None
    legacy_models: dict[
        Literal["text", "vision", "asr", "audio", "video", "embedding"], VisionConnection
    ] = Field(default_factory=dict)
    ffmpeg_path: StrictStr | None = None
    ffprobe_path: StrictStr | None = None
    daily_limit: StrictInt = Field(gt=0, le=100000)
    token_limits_disabled: StrictBool = False
    max_http_attempts: StrictInt = Field(default=5, ge=1, le=1000)
    max_send_attempts: StrictInt = Field(default=6, ge=1, le=1000)
    history_rounds: StrictInt = Field(default=4, ge=0, le=4)
    event_capacity: StrictInt = Field(default=128, ge=1, le=128)
    isolation: Literal["dedicated_instance", "existing_instance"] = "dedicated_instance"
    memory_enabled: StrictBool = False
    memory_maintenance_limit: StrictInt = Field(default=0, ge=0, le=100000)
    maintenance_recovery_once: StrictStr | None = Field(
        default=None, min_length=1, max_length=128
    )
    persona_source: Literal["file", "manager"] = "file"
    persona_source_id: StrictStr | None = Field(
        default=None, min_length=1, max_length=128
    )
    persona_snapshot_fallback: StrictBool = False
    kb_enabled: StrictBool = False
    native_kb_names: tuple[StrictStr, ...] = ()
    kb_id: StrictStr | None = Field(default=None, min_length=1, max_length=128)
    kb_domain: StrictStr | None = Field(default=None, min_length=1, max_length=128)
    kb_viewpoint: StrictStr | None = Field(default=None, min_length=1, max_length=128)
    kb_manifest_path: StrictStr | None = None
    kb_manifest_sha256: StrictStr | None = Field(
        default=None, pattern=r"^[0-9a-f]{64}$"
    )
    kb_helper_sha256: StrictStr | None = Field(default=None, pattern=r"^[0-9a-f]{64}$")
    scene_prompts_enabled: StrictBool = False
    scene_prompts: dict[StrictStr, StrictStr] = Field(default_factory=dict)
    m4_batch_enabled: StrictBool = False
    m4_wait_enabled: StrictBool = False
    m4_batch_window_ms: StrictInt = Field(default=1500, ge=250, le=10000)
    m4_batch_max_messages: StrictInt = Field(default=12, ge=1, le=50)
    m4_wait_max_ms: StrictInt = Field(default=90000, ge=5000, le=240000)
    m4_background_pending_limit: StrictInt = Field(default=8, ge=1, le=64)
    memory_extraction_v2_enabled: StrictBool = False
    memory_recall_relax_enabled: StrictBool = False
    memory_recall_window_days: StrictInt = Field(default=30, ge=1, le=365)
    rolling_summary_enabled: StrictBool = False
    rolling_summary_trigger_messages: StrictInt = Field(default=16, ge=6, le=100)
    rolling_summary_keep_recent: StrictInt = Field(default=6, ge=2, le=20)
    rolling_summary_ttl_hours: StrictInt = Field(default=24, ge=1, le=168)
    qq_quote_enabled: StrictBool = False
    qq_quote_mode: Literal["conditional", "always_directed"] = "conditional"
    multi_segment_delivery_enabled: StrictBool = False
    casual_bubble_split_enabled: StrictBool = False
    casual_bubble_max_segments: StrictInt = Field(default=2, ge=1, le=2)
    typing_simulation_enabled: StrictBool = False
    typing_delay_max_ms: StrictInt = Field(default=1500, ge=100, le=5000)
    qq_emoji_enabled: StrictBool = False
    qq_emoji_allowed_scopes: tuple[StrictStr, ...] = Field(default=(), max_length=128)
    qq_voice_enabled: StrictBool = False
    audience_isolation_enabled: StrictBool = False
    link_preread_enabled: StrictBool = False
    link_preread_allowed_scopes: tuple[StrictStr, ...] = Field(default=(), max_length=128)
    link_preread_daily_limit: StrictInt = Field(default=5, ge=0, le=100)
    autonomous_share_mode: Literal["legacy", "off", "gated"] = "legacy"
    autonomous_share_allowed_scopes: tuple[StrictStr, ...] = Field(default=(), max_length=128)
    share_quiet_hours_start: StrictInt = Field(default=23, ge=0, le=23)
    share_quiet_hours_end: StrictInt = Field(default=8, ge=0, le=23)
    share_followup_window_ms: StrictInt = Field(default=1800000, ge=60000, le=86400000)
    group_expression_enabled: StrictBool = False
    group_expression_max_phrases: StrictInt = Field(default=3, ge=0, le=5)
    reminder_confirm_card_enabled: StrictBool = False
    reminder_draft_ttl_ms: StrictInt = Field(default=600000, ge=60000, le=3600000)
    memory_management_view_enabled: StrictBool = False
    autonomous_interest_v1_enabled: StrictBool = False
    autonomous_interest_help_scope: StrictStr | None = None
    media_full_review_enabled: StrictBool = False
    media_full_review_on_share: StrictBool = False
    media_review_route_mode: Literal["legacy", "adaptive"] = "legacy"
    media_chapter_entities_enabled: StrictBool = False
    media_segment_parallel_tracks_enabled: StrictBool = False
    memory_vector_enabled: StrictBool = False
    memory_humanization_enabled: StrictBool = False
    person_card_enabled: StrictBool = False
    self_experience_enabled: StrictBool = False
    memory_drain_enabled: StrictBool = False
    group_mood_enabled: StrictBool = False
    joke_boundary_enabled: StrictBool = False
    reply_temperature_enabled: StrictBool = False
    private_burst_merge_enabled: StrictBool = False
    group_expression_auto_candidates_enabled: StrictBool = False
    expression_fallback_to_main_enabled: StrictBool = False
    expression_fast_path_enabled: StrictBool = False
    qq_semantic_emoji_enabled: StrictBool = False
    proactive_circuit_breaker_enabled: StrictBool = False
    host_capabilities_enabled: StrictBool = False

    @classmethod
    def model_validate_json(cls, json_data, **kwargs):
        """Silently drop removed pre-07 sampling keys while keeping strict JSON mode."""
        try:
            parsed = (
                json.loads(json_data)
                if isinstance(json_data, (str, bytes, bytearray))
                else None
            )
        except Exception:
            parsed = None
        if isinstance(parsed, dict) and (
            "group_view_sampling_enabled" in parsed
            or "group_view_frequency_pct" in parsed
        ):
            parsed.pop("group_view_sampling_enabled", None)
            parsed.pop("group_view_frequency_pct", None)
            json_data = json.dumps(parsed, ensure_ascii=False)
        return super().model_validate_json(json_data, **kwargs)

    @classmethod
    def model_validate(cls, obj, **kwargs):
        """Silently drop removed pre-07 sampling keys from dict payloads."""
        if isinstance(obj, dict) and (
            "group_view_sampling_enabled" in obj
            or "group_view_frequency_pct" in obj
        ):
            obj = {
                k: v
                for k, v in obj.items()
                if k not in ("group_view_sampling_enabled", "group_view_frequency_pct")
            }
        return super().model_validate(obj, **kwargs)

    @model_validator(mode="after")
    def validate_paths_and_scope(self):
        """Require explicit group ownership and absolute release artifact paths.

        Returns:
            This validated release profile.
        """
        if self.expression is not None and self.version != "mvp0-plugin-qq-v1":
            raise ValueError("INVALID_EXPRESSION_CONNECTION")
        for connection in (self.vision, self.asr, self.audio, self.video, self.embedding):
            if connection and (
                self.version != "mvp0-plugin-qq-v1"
                or (connection.use_astrbot and connection.connection_path is not None)
                or (
                    not connection.use_astrbot
                    and (
                        not connection.connection_path
                        or not Path(connection.connection_path).is_absolute()
                    )
                )
            ):
                raise ValueError("INVALID_MEDIA_CONNECTION")
        if self.legacy_models and (
            self.version != "mvp0-plugin-qq-v1"
            or any(
                binding.use_astrbot
                or not binding.connection_path
                or not Path(binding.connection_path).is_absolute()
                for binding in self.legacy_models.values()
            )
        ):
            raise ValueError("INVALID_LEGACY_MODEL_CONNECTION")
        if self.ffmpeg_path is not None or self.ffprobe_path is not None:
            if self.version != "mvp0-plugin-qq-v1" or not all(
                path and Path(path).is_absolute()
                for path in (self.ffmpeg_path, self.ffprobe_path)
            ):
                raise ValueError("INVALID_FFMPEG_PATHS")
        if self.version != "mvp0-plugin-qq-v1":
            if not self.owned_scope or ScopeKey.parse(self.owned_scope).conversation_type != "group":
                raise ValueError("MVP0_GROUP_REQUIRED")
            if self.accounts or self.admin_identities or self.admin_person_ids:
                raise ValueError("ACCOUNT_CONFIG_QQ_ONLY")
        elif self.owned_scope is not None:
            if ScopeKey.parse(self.owned_scope).conversation_type != "group":
                raise ValueError("MVP0_GROUP_REQUIRED")
        if self.additional_qq_accounts:
            identities = []
            if self.owned_scope is not None:
                anchor = ScopeKey.parse(self.owned_scope)
                identities.append((anchor.platform_instance, anchor.bot_account))
            for account in self.additional_qq_accounts:
                if (
                    not account.platform_instance
                    or not account.self_account
                    or any(g not in account.groups for g in account.m4_groups)
                ):
                    raise ValueError("QQ_ACCOUNT_INVALID")
                identities.append((account.platform_instance, account.self_account))
            if self.version != "mvp0-plugin-qq-v1" or len(identities) != len(
                set(identities)
            ):
                raise ValueError("QQ_ACCOUNT_INVALID")
        if self.channel_accounts:
            instances = (
                {ScopeKey.parse(self.owned_scope).platform_instance}
                if self.owned_scope is not None and not self.accounts
                else set()
            )
            if not self.accounts:
                instances.update(a.platform_instance for a in self.additional_qq_accounts)
            for account in self.channel_accounts:
                if (
                    self.version != "mvp0-plugin-qq-v1"
                    or account.platform_instance in instances
                    or (account.m4_groups and not self.m4_enabled)
                ):
                    raise ValueError("CHANNEL_ACCOUNT_INVALID")
                instances.add(account.platform_instance)
        if self.version == "mvp0-plugin-qq-v1":
            if len({(a.platform_instance, a.self_account) for a in self.accounts}) != len(self.accounts):
                raise ValueError("REGISTERED_ACCOUNT_INVALID")
            all_accounts = self.resolved_accounts(include_disabled=True)
            if not self.resolved_accounts(include_disabled=False):
                raise ValueError("ACCOUNT_REQUIRED")
            seen_keys = [(a.platform_instance, a.self_account) for a in all_accounts]
            if len(seen_keys) != len(set(seen_keys)):
                raise ValueError("REGISTERED_ACCOUNT_INVALID")
            instance_counts: dict[str, int] = {}
            for acc in all_accounts:
                instance_counts[acc.platform_instance] = instance_counts.get(acc.platform_instance, 0) + 1
            for acc in all_accounts:
                if acc.adapter not in {"qq_official", "aiocqhttp"} and instance_counts[acc.platform_instance] > 1:
                    raise ValueError("CHANNEL_ACCOUNT_INVALID")
            admin_keys = [
                (item.platform_instance, item.bot_account, item.external_user_id)
                for item in self.admin_identities
            ]
            if len(admin_keys) != len(set(admin_keys)):
                raise ValueError("ADMIN_IDENTITY_INVALID")
            if len(set(self.admin_person_ids)) != len(self.admin_person_ids) or any(
                not pid.strip() or len(pid) > 256 for pid in self.admin_person_ids
            ):
                raise ValueError("ADMIN_PERSON_INVALID")
        if self.token_limits_disabled and self.version != "mvp0-plugin-qq-v1":
            raise ValueError("UNLIMITED_TOKENS_QQ_ONLY")
        if self.qq_group_allowlist:
            if (
                self.version != "mvp0-plugin-qq-v1"
                or len(set(self.qq_group_allowlist)) != len(self.qq_group_allowlist)
                or any(
                    not group.strip() or len(group) > 256
                    for group in self.qq_group_allowlist
                )
            ):
                raise ValueError("QQ_GROUP_ALLOWLIST_INVALID")
        if self.m5_enabled and self.version != "mvp0-plugin-qq-v1":
            raise ValueError("M5_PROFILE_REQUIRED")
        if self.m6_enabled:
            if (
                self.version != "mvp0-plugin-qq-v1"
                or not self.m6_cookie_path
                or not Path(self.m6_cookie_path).is_absolute()
                or not self.m6_expected_uid
            ):
                raise ValueError("M6_BINDING_REQUIRED")
        elif self.m6_cookie_path is not None or self.m6_expected_uid is not None:
            raise ValueError("M6_DISABLED")
        if self.n5_bilibili and (
            self.version != "mvp0-plugin-qq-v1"
            or not self.memory_enabled
            or not Path(self.n5_bilibili.cookie_path).is_absolute()
        ):
            raise ValueError("N5_BINDING_REQUIRED")
        if self.m4_enabled:
            if self.version != "mvp0-plugin-qq-v1":
                raise ValueError("M4_GROUPS_REQUIRED")
            if self.m4_groups:
                if len(set(self.m4_groups)) != len(self.m4_groups):
                    raise ValueError("M4_GROUPS_REQUIRED")
                if self.owned_scope is not None:
                    legacy_groups = self.qq_group_allowlist or (
                        ScopeKey.parse(self.owned_scope).conversation_id,
                    )
                    if any(group not in legacy_groups for group in self.m4_groups):
                        raise ValueError("M4_GROUPS_REQUIRED")
            if not any(acc.m4_groups for acc in self.resolved_accounts(include_disabled=False)):
                raise ValueError("M4_GROUPS_REQUIRED")
        elif self.m4_groups or any(acc.m4_groups for acc in self.accounts):
            raise ValueError("M4_DISABLED")
        if self.version != "mvp0-plugin-qq-v1" and (
            self.max_http_attempts > 5 or self.max_send_attempts > 6
        ):
            raise ValueError("MVP0_PROBE_LIMIT")
        if (self.scene_prompts_enabled or self.scene_prompts) and (
            self.version != "mvp0-plugin-qq-v1"
        ):
            raise ValueError("SCENE_PROMPTS_QQ_ONLY")
        if self.m4_batch_enabled and (
            self.version != "mvp0-plugin-qq-v1" or not self.m4_enabled
        ):
            raise ValueError("M4_BATCH_REQUIRES_M4")
        if self.m4_wait_enabled and not self.m4_batch_enabled:
            raise ValueError("M4_WAIT_REQUIRES_BATCH")
        if self.memory_extraction_v2_enabled and (
            self.version != "mvp0-plugin-qq-v1" or not self.memory_enabled
        ):
            raise ValueError("MEMORY_V2_REQUIRES_MEMORY")
        if self.memory_recall_relax_enabled and (
            self.version != "mvp0-plugin-qq-v1" or not self.memory_enabled
        ):
            raise ValueError("MEMORY_RECALL_RELAX_REQUIRES_MEMORY")
        if self.rolling_summary_enabled and (
            self.version != "mvp0-plugin-qq-v1" or not self.memory_enabled
        ):
            raise ValueError("ROLLING_SUMMARY_REQUIRES_MEMORY")
        if self.rolling_summary_keep_recent >= self.rolling_summary_trigger_messages:
            raise ValueError("ROLLING_SUMMARY_KEEP_RECENT_INVALID")
        memory_v2_toggles = (
            self.memory_vector_enabled
            or self.memory_humanization_enabled
            or self.person_card_enabled
            or self.self_experience_enabled
            or self.memory_drain_enabled
        )
        if (memory_v2_toggles or self.embedding is not None) and self.version != "mvp0-plugin-qq-v1":
            raise ValueError("MVP0_MEMORY_V2_VERSION_DENIED")
        if memory_v2_toggles and not self.memory_enabled:
            raise ValueError("MVP0_MEMORY_V2_REQUIRES_MEMORY")
        if self.memory_vector_enabled and self.embedding is None:
            raise ValueError("MVP0_EMBEDDING_REQUIRED")
        social_affect_toggles = (
            self.group_mood_enabled
            or self.joke_boundary_enabled
            or self.reply_temperature_enabled
            or self.private_burst_merge_enabled
            or self.group_expression_auto_candidates_enabled
        )
        if social_affect_toggles and self.version != "mvp0-plugin-qq-v1":
            raise ValueError("MVP0_SOCIAL_AFFECT_QQ_ONLY")
        if self.group_expression_auto_candidates_enabled and not self.group_expression_enabled:
            raise ValueError("GROUP_EXPR_CANDIDATES_REQUIRES_ENABLED")
        w5_active = (
            self.expression_fallback_to_main_enabled
            or self.expression_fast_path_enabled
            or self.qq_semantic_emoji_enabled
            or self.proactive_circuit_breaker_enabled
        )
        if w5_active and self.version != "mvp0-plugin-qq-v1":
            raise ValueError("W5_OPTIMIZATION_QQ_ONLY")
        if self.proactive_circuit_breaker_enabled and not self.m4_enabled:
            raise ValueError("PROACTIVE_BREAKER_REQUIRES_M4")
        if self.qq_semantic_emoji_enabled and not self.qq_emoji_enabled:
            raise ValueError("QQ_SEMANTIC_EMOJI_REQUIRES_EMOJI")
        if self.host_capabilities_enabled and self.version != "mvp0-plugin-qq-v1":
            raise ValueError("HOST_CAPABILITIES_QQ_ONLY")
        batch4_active = (
            self.qq_quote_enabled
            or self.qq_quote_mode != "conditional"
            or self.multi_segment_delivery_enabled
            or self.casual_bubble_split_enabled
            or self.casual_bubble_max_segments != 2
            or self.typing_simulation_enabled
            or self.typing_delay_max_ms != 1500
            or self.qq_emoji_enabled
            or bool(self.qq_emoji_allowed_scopes)
            or self.qq_voice_enabled
        )
        if batch4_active and self.version != "mvp0-plugin-qq-v1":
            raise ValueError("QQ_EXPRESSION_QQ_ONLY")
        if self.casual_bubble_split_enabled and not self.multi_segment_delivery_enabled:
            raise ValueError("CASUAL_BUBBLE_REQUIRES_MULTI_SEGMENT")
        if self.qq_emoji_allowed_scopes and (
            len(set(self.qq_emoji_allowed_scopes)) != len(self.qq_emoji_allowed_scopes)
            or any(not s.strip() or len(s) > 256 for s in self.qq_emoji_allowed_scopes)
        ):
            raise ValueError("QQ_EMOJI_SCOPES_INVALID")
        batch5_active = (
            self.audience_isolation_enabled
            or self.link_preread_enabled
            or bool(self.link_preread_allowed_scopes)
            or self.link_preread_daily_limit != 5
            or self.autonomous_share_mode != "legacy"
            or bool(self.autonomous_share_allowed_scopes)
            or self.share_quiet_hours_start != 23
            or self.share_quiet_hours_end != 8
            or self.share_followup_window_ms != 1800000
        )
        if batch5_active and self.version != "mvp0-plugin-qq-v1":
            raise ValueError("AUTONOMOUS_SHARING_QQ_ONLY")
        if self.link_preread_allowed_scopes and (
            len(set(self.link_preread_allowed_scopes))
            != len(self.link_preread_allowed_scopes)
            or any(
                not s.strip() or len(s) > 256 for s in self.link_preread_allowed_scopes
            )
        ):
            raise ValueError("LINK_PREREAD_SCOPES_INVALID")
        if self.autonomous_share_allowed_scopes and (
            len(set(self.autonomous_share_allowed_scopes))
            != len(self.autonomous_share_allowed_scopes)
            or any(
                not s.strip() or len(s) > 256
                for s in self.autonomous_share_allowed_scopes
            )
        ):
            raise ValueError("AUTONOMOUS_SHARE_SCOPES_INVALID")
        batch6_active = (
            self.group_expression_enabled
            or self.group_expression_max_phrases != 3
            or self.reminder_confirm_card_enabled
            or self.reminder_draft_ttl_ms != 600000
            or self.memory_management_view_enabled
        )
        if batch6_active and self.version != "mvp0-plugin-qq-v1":
            raise ValueError("PERSONALIZATION_ADMIN_QQ_ONLY")
        if self.reminder_confirm_card_enabled and not self.m5_enabled:
            raise ValueError("REMINDER_CARD_REQUIRES_M5")
        if self.autonomous_interest_v1_enabled and (
            self.version != "mvp0-plugin-qq-v1" or not self.memory_enabled
        ):
            raise ValueError("AUTONOMOUS_INTEREST_REQUIRES_MEMORY")
        if self.autonomous_interest_help_scope is not None:
            if self.version != "mvp0-plugin-qq-v1" or not self.memory_enabled:
                raise ValueError("AUTONOMOUS_INTEREST_REQUIRES_MEMORY")
            try:
                help_scope = ScopeKey.parse(self.autonomous_interest_help_scope)
            except ValueError as error:
                raise ValueError("AUTONOMOUS_INTEREST_HELP_SCOPE_INVALID") from error
            if (
                help_scope.conversation_type != "private"
                or not self.allows_scope(self.autonomous_interest_help_scope)
            ):
                raise ValueError("AUTONOMOUS_INTEREST_HELP_SCOPE_INVALID")
        if (
            self.media_full_review_enabled
            or self.media_full_review_on_share
            or self.media_review_route_mode != "legacy"
            or self.media_chapter_entities_enabled
            or self.media_segment_parallel_tracks_enabled
        ) and self.version != "mvp0-plugin-qq-v1":
            raise ValueError("MEDIA_FULL_REVIEW_QQ_ONLY")
        if self.media_full_review_on_share and not self.media_full_review_enabled:
            raise ValueError("MEDIA_FULL_REVIEW_SHARE_REQUIRES_ENABLED")
        if self.media_review_route_mode != "legacy" and not self.media_full_review_enabled:
            raise ValueError("MEDIA_REVIEW_ROUTE_REQUIRES_ENABLED")
        if (
            self.media_chapter_entities_enabled
            or self.media_segment_parallel_tracks_enabled
        ) and not self.media_full_review_enabled:
            raise ValueError("MEDIA_W4_REQUIRES_FULL_REVIEW")
        for value in (
            self.database_path,
            self.persona_path,
            self.deletion_manifest_path,
            self.cutover_manifest_path,
        ):
            if not Path(value).is_absolute():
                raise ValueError("MVP0_ABSOLUTE_PATH_REQUIRED")
        if self.memory_enabled:
            if (
                self.version
                not in ("mvp0-plugin-m2-v1", "mvp0-plugin-m3-v1", "mvp0-plugin-qq-v1")
                or not 0 < self.memory_maintenance_limit <= self.daily_limit
            ):
                raise ValueError("M2_MEMORY_BUDGET_REQUIRED")
        elif self.memory_maintenance_limit != 0:
            raise ValueError("M2_MEMORY_DISABLED")
        if self.maintenance_recovery_once is not None and (
            not self.memory_enabled or self.version != "mvp0-plugin-qq-v1"
        ):
            raise ValueError("MAINTENANCE_RECOVERY_PROFILE_REQUIRED")
        if self.persona_source == "manager":
            if (
                self.version not in ("mvp0-plugin-m3-v1", "mvp0-plugin-qq-v1")
                or self.persona_source_id is None
            ):
                raise ValueError("M3_PERSONA_SOURCE_REQUIRED")
        elif self.persona_source_id is not None or self.persona_snapshot_fallback:
            raise ValueError("M3_PERSONA_SOURCE_INVALID")
        kb_fields = (
            self.kb_id,
            self.kb_domain,
            self.kb_viewpoint,
            self.kb_manifest_path,
            self.kb_manifest_sha256,
            self.kb_helper_sha256,
        )
        if self.native_kb_names:
            if (
                not self.kb_enabled
                or self.version
                not in (
                    "mvp0-plugin-v1",
                    "mvp0-plugin-m2-v1",
                    "mvp0-plugin-m3-v1",
                    "mvp0-plugin-qq-v1",
                )
                or any(not name.strip() for name in self.native_kb_names)
                or len(set(self.native_kb_names)) != len(self.native_kb_names)
                or any(value is not None for value in kb_fields)
            ):
                raise ValueError("NATIVE_KB_CONFIG_INVALID")
        elif self.kb_enabled:
            if (
                self.version not in ("mvp0-plugin-m3-v1", "mvp0-plugin-qq-v1")
                or any(value is None for value in kb_fields)
                or not Path(self.kb_manifest_path).is_absolute()
            ):
                raise ValueError("M3_KB_BINDING_REQUIRED")
        elif any(value is not None for value in kb_fields):
            raise ValueError("M3_KB_DISABLED")
        if self.use_astrbot:
            if (
                self.version != "mvp0-plugin-qq-v1"
                or self.connection_path is not None
                or self.framework_manifest_path is not None
            ):
                raise ValueError("MVP0_PLUGIN_PROFILE_REQUIRED")
        elif self.version in (
            "mvp0-plugin-v1",
            "mvp0-plugin-m2-v1",
            "mvp0-plugin-m3-v1",
            "mvp0-plugin-qq-v1",
        ):
            if self.framework_manifest_path is not None or not self.connection_path:
                raise ValueError("MVP0_PLUGIN_PROFILE_REQUIRED")
            if not Path(self.connection_path).is_absolute():
                raise ValueError("MVP0_ABSOLUTE_PATH_REQUIRED")
        elif (
            not self.framework_manifest_path
            or not Path(self.framework_manifest_path).is_absolute()
        ):
            raise ValueError("MVP0_FRAMEWORK_MANIFEST_REQUIRED")
        return self

    def resolved_accounts(self, *, include_disabled: bool = False) -> tuple[RegisteredAccount, ...]:
        """Return peer runtime account records converted from legacy or peer profile fields."""
        if self.version != "mvp0-plugin-qq-v1":
            if self.owned_scope is None:
                return ()
            anchor = ScopeKey.parse(self.owned_scope)
            return (
                RegisteredAccount(
                    platform_instance=anchor.platform_instance,
                    adapter="qq_official",
                    self_account=anchor.bot_account,
                    enabled=True,
                    allow_private=True,
                    groups=(anchor.conversation_id,),
                    m4_groups=(),
                    active_send=False,
                ),
            )
        legacy_converted: list[RegisteredAccount] = []
        if self.owned_scope is not None:
            anchor = ScopeKey.parse(self.owned_scope)
            legacy_converted.append(
                RegisteredAccount(
                    platform_instance=anchor.platform_instance,
                    adapter="qq_official",
                    self_account=anchor.bot_account,
                    enabled=True,
                    allow_private=True,
                    groups=self.qq_group_allowlist or (anchor.conversation_id,),
                    m4_groups=self.m4_groups,
                    active_send=False,
                )
            )
        for account in self.additional_qq_accounts:
            legacy_converted.append(
                RegisteredAccount(
                    platform_instance=account.platform_instance,
                    adapter="aiocqhttp",
                    self_account=account.self_account,
                    enabled=True,
                    allow_private=account.allow_private,
                    groups=account.groups,
                    m4_groups=account.m4_groups,
                    active_send=True,
                )
            )
        for account in self.channel_accounts:
            legacy_converted.append(
                RegisteredAccount(
                    platform_instance=account.platform_instance,
                    adapter=account.adapter,
                    self_account=account.self_account,
                    enabled=True,
                    allow_private=account.allow_private,
                    groups=account.groups,
                    m4_groups=account.m4_groups,
                    active_send=account.active_send,
                )
            )
        if self.accounts:
            merged: list[RegisteredAccount] = list(self.accounts)
            seen = {(a.platform_instance, a.self_account) for a in merged}
            for item in legacy_converted:
                key = (item.platform_instance, item.self_account)
                if key not in seen:
                    merged.append(item)
                    seen.add(key)
        else:
            merged = legacy_converted
        if include_disabled:
            return tuple(merged)
        return tuple(item for item in merged if item.enabled)

    def default_scope(self) -> str | None:
        """Return a valid default group scope without requiring legacy `owned_scope`."""
        if self.version != "mvp0-plugin-qq-v1":
            return self.owned_scope
        if self.owned_scope is not None and self.allows_scope(self.owned_scope):
            return self.owned_scope
        for account in self.resolved_accounts(include_disabled=False):
            if account.groups:
                return str(
                    ScopeKey(
                        account.platform_instance,
                        account.self_account,
                        "group",
                        account.groups[0],
                    )
                )
        return None

    def channel_account(self, scope: ScopeKey) -> ChannelAccount | None:
        return next(
            (account for account in self.channel_accounts
             if (account.platform_instance, account.self_account)
             == (scope.platform_instance, scope.bot_account)),
            None,
        )

    def registered_account(self, scope: ScopeKey) -> RegisteredAccount | None:
        return next(
            (
                account
                for account in self.resolved_accounts(include_disabled=False)
                if (account.platform_instance, account.self_account)
                == (scope.platform_instance, scope.bot_account)
            ),
            None,
        )

    def allows_scope(self, value: str) -> bool:
        if self.version != "mvp0-plugin-qq-v1":
            return self.owned_scope is not None and value == self.owned_scope
        try:
            current = ScopeKey.parse(value)
        except ValueError:
            return False
        account = self.registered_account(current)
        if account is None:
            return False
        if current.conversation_type == "private":
            return account.allow_private
        return current.conversation_type == "group" and current.conversation_id in account.groups

    def allows_proactive(self, value: str) -> bool:
        if not self.m4_enabled or not self.allows_scope(value):
            return False
        scope = ScopeKey.parse(value)
        account = self.registered_account(scope)
        if account is None:
            return False
        return scope.conversation_type == "group" and scope.conversation_id in account.m4_groups

    def allows_interest_help(self, value: str) -> bool:
        if (
            self.version != "mvp0-plugin-qq-v1"
            or not self.memory_enabled
            or not self.autonomous_interest_v1_enabled
            or self.autonomous_interest_help_scope is None
            or value != self.autonomous_interest_help_scope
        ):
            return False
        try:
            scope = ScopeKey.parse(value)
        except ValueError:
            return False
        return scope.conversation_type == "private" and self.allows_scope(value)


HELP_TEXT = (
    "目前支持本群明确@我的文字对话，并保留有限的短期上下文。"
    "暂不支持提醒、定时任务、主动消息、联网读写、附件处理或长期记忆；"
    "我不能替你安排稍后执行的事情。"
)
