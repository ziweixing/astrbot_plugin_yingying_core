"""Assemble a single fenced runtime, with deletion replay before service access."""

import asyncio
import hashlib
import json
import logging
import re
import sqlite3
from collections.abc import Callable
from datetime import datetime
from pathlib import Path
from uuid import NAMESPACE_URL, uuid4, uuid5

from .audience_sharing import (
    extract_bilibili_links,
    normalize_share_url,
)
from .autonomous_interest import (
    has_interest_stage_b_tables,
    has_interest_stage_c_tables,
    help_request_was_asked_in_reply,
    is_autonomous_interest_enabled,
)
from .channel_handoff import ChannelHandoff
from .handoff_coordinator import HandoffCoordinator
from .commitments import Commitments
from .context import Context, ContextRequest
from .db_health import (
    DEFAULT_CHECK_TIMEOUT_SECONDS,
    DEFAULT_PERIODIC_INTERVAL_MS,
    DbIntegrityChecker,
    run_runtime_health_check,
)
from .conversation_actions import (
    DECISION_HEADER, OBSERVE_BILIBILI_TOOL, decision_guidance, expression_request,
)
from .contracts import (
    Actor,
    EvidenceRef,
    InputEvent,
    ModelParameters,
    ModelRequest,
    ScopeKey,
)
from .delivery import (
    Delivery,
    Receipt,
    SpeechRequest,
    classify_proactive_rejection,
    strip_local_submission_marker,
)
from .group_expression import GroupExpressions
from .group_observation import (
    DUPLICATE_REPLY_COALESCE_WINDOW_MS,
    classify_group_direct_address,
    cancels_wait,
    evaluate_inferred_continuation,
    format_wait_reeval_context,
    has_link,
    matches_wait_material,
    normalize_reply_text,
    resolve_real_reply_to_bot,
    should_consume_wait_on_direct,
)
from .ingress import Ingress
from .log_buffer import RingLogBuffer
from .ownership import (
    OwnershipHandle,
    acquire_ownership,
    build_ownership_status,
    probe_owner,
    release_ownership,
    supervise_worker_loop,
    validate_ownership,
)
from .images import (
    IMAGE_TOOL,
    OVERVIEW,
    Images,
    capture_message_images,
    inspection_args,
)
from .media_review_jobs import (
    MediaReviewManager,
    has_media_review_tables,
    is_media_full_review_enabled,
    is_media_full_review_on_share_enabled,
)
from .media_review_synthesis import (
    MEDIA_REVIEW_TOOL,
    format_review_status_text,
)
from .media_timeline import TimeRangeMs
from .m4 import (
    M4_INSTRUCTION,
    M4_PREVIOUS_INSTRUCTION,
    M4_REEVAL_INSTRUCTION,
    M4_SYSTEM_INSTRUCTIONS,
    M4_WAIT_INSTRUCTION,
)
from .scene_prompts import (
    SCENE_PROMPT_HEADER,
    ScenePromptRegistry,
    select_scene,
)
from .qq_expression import (
    DEFAULT_EMOJI_COOLDOWN_WINDOW,
    apply_addressee_fallback,
    build_capacity_limitation_notice,
    build_work_attachment_summary,
    compute_typing_delay_ms,
    detect_voice_request,
    plan_quote,
    resolve_adapter_capabilities,
    select_curated_emoji,
    select_semantic_emoji,
    split_casual_bubbles,
    split_long_segments,
)
from .memory.consolidation import ConsolidationPlanner, PreparedConsolidation
from .memory.evidence import Evidence
from .memory.payloads import Payloads
from .mind import Mind
from .model_gateway import DECISION_PROFILE, ModelGateway
from .scheduler import Scheduler
from .store import Repository, StoreError
from .temporal_media import (
    MEDIA_TOOL,
    TemporalMedia,
    automatic_args,
    capture_message_media,
    inspection_args as media_inspection_args,
    observation_key,
)

from .conversation_coordinator import (
    HISTORY_DELIVERY_GUIDANCE,
    ConversationCoordinator,
    _SEND_WORK_TOOL,
    _WORK_TEXT_REQUEST,
    _matches_expected_system,
)
from .maintenance_coordinator import MaintenanceCoordinator
from .media_context_coordinator import MediaContextCoordinator, _SHARE_URL
from .person_verification import PersonVerificationCoordinator


class _BroadcastWakeup:
    """Fan out wake signals so interactive and background pumps never swallow each other's events."""

    def __init__(self) -> None:
        self._all = asyncio.Event()
        self._interactive = asyncio.Event()
        self._background = asyncio.Event()

    def set(self) -> None:
        self._all.set()
        self._interactive.set()
        self._background.set()

    def clear(self) -> None:
        self._all.clear()

    def is_set(self) -> bool:
        return self._all.is_set()

    async def wait(self) -> bool:
        return await self._all.wait()

    def wake_interactive(self) -> None:
        self._interactive.set()
        self._all.set()

    def clear_interactive(self) -> None:
        self._interactive.clear()

    async def wait_interactive(self) -> bool:
        return await self._interactive.wait()

    def wake_background(self) -> None:
        self._background.set()
        self._all.set()

    def clear_background(self) -> None:
        self._background.clear()

    async def wait_background(self) -> bool:
        return await self._background.wait()


class Runtime:
    """Assemble services; conversation execution is supplied by the native adapter.

    Args:
        path: Explicit unified database, supplied only after deployment authorization.
        clock: Injected UTC clock.
        model_adapter: Explicit provider registry adapter.
        conversation_runner: Native conversation callback; tests use a mock provider runner.
        transport: Explicit platform adapter; no default external sender exists.
        persona_text: Trusted persona snapshot, never generated by this runtime.
        provider_id: Explicit provider ID.
        model: Actual requested model ID.
        daily_limit: Explicit local token admission limit; None leaves buckets absent.
        maintenance_limit: Explicit consolidation daily sublimit; None or zero disables.
        segment_size: Validated platform text limit.
        lease_ms: Runtime ownership TTL.
    """

    def __init__(
        self,
        path: Path,
        clock: Callable[[], int],
        *,
        model_adapter,
        conversation_runner,
        transport,
        persona_text: str,
        persona_version: str = "runtime-bound",
        persona_source_id: str = "unspecified",
        provider_id: str,
        model: str,
        daily_limit: int | None = None,
        maintenance_limit: int | None = None,
        segment_size: int = 1000,
        lease_ms: int = 30000,
        notification_config=None,
        notification_verifier=None,
        release_profile=None,
        event_registry=None,
    ):
        if release_profile is not None:
            from .mvp0 import MVP0Profile

            release_profile = MVP0Profile.model_validate(release_profile)
            if (
                Path(path).resolve() != Path(release_profile.database_path).resolve()
                or daily_limit != release_profile.daily_limit
                or maintenance_limit != release_profile.memory_maintenance_limit
                or provider_id != release_profile.provider_id
                or model != release_profile.model
                or notification_config is not None
                or event_registry is None
                or segment_size != 4096
                or (
                    release_profile.version
                    in (
                        "mvp0-plugin-v1",
                        "mvp0-plugin-m2-v1",
                        "mvp0-plugin-m3-v1",
                        "mvp0-plugin-qq-v1",
                    )
                    and getattr(model_adapter, "memory_enabled", False)
                    != release_profile.memory_enabled
                )
                or getattr(model_adapter, "unlimited_tokens", False)
                != release_profile.token_limits_disabled
            ):
                raise StoreError("MVP0_BINDING_MISMATCH")
        self.release_profile, self.event_registry = release_profile, event_registry
        self.token_limits_disabled = bool(
            release_profile and release_profile.token_limits_disabled
        )
        self.boot_id = str(uuid4())
        self.m6 = None
        self.n5 = None
        self.share_visits = None
        self.persons = None
        self.host_capabilities = None
        self.release_speeches = set()
        if maintenance_limit is not None and (
            type(maintenance_limit) is not int
            or maintenance_limit < 0
            or type(daily_limit) is not int
            or maintenance_limit > daily_limit
        ):
            raise StoreError("INVALID_MAINTENANCE_LIMIT")
        self.maintenance_limit = maintenance_limit
        self.repository = Repository(path)
        self.clock, self.lease_ms = clock, lease_ms
        self.owner = str(uuid4())
        self.state = "created"
        self.ownership: OwnershipHandle | None = None
        self.generation: int = 0
        self.ownership_holder: dict | None = None
        self.read_only_reason: str | None = None
        self.recovery_stage: str = "created"
        self.loop_status: dict[str, dict] = {}
        self.db_health_checker = DbIntegrityChecker()
        self.db_health_interval_ms = DEFAULT_PERIODIC_INTERVAL_MS
        self.db_health_timeout_seconds = DEFAULT_CHECK_TIMEOUT_SECONDS
        self._db_health_next_at: int | None = None
        self._db_health_task: asyncio.Task | None = None
        self.scheduler = Scheduler(self.repository, clock)
        self.payloads = Payloads(self.repository, clock)
        self.ingress = Ingress(self.repository, clock, payloads=self.payloads)
        self.evidence = Evidence(self.repository, clock)
        self.images = Images(self)
        self.media = TemporalMedia(self)
        self.media_reviews = MediaReviewManager(self)
        self.context = Context(self.repository, clock)
        self.mind = Mind(self.repository, clock)
        from .knowledge import Knowledge

        self.knowledge = Knowledge(self.repository, clock)
        from .policy import Policy

        self.policy = Policy(
            self.repository, clock, token_limits_disabled=self.token_limits_disabled
        )
        from .tasks import Tasks

        self.tasks = Tasks(self.repository, clock, self.policy)
        from .execution import ReadExecution

        self.execution = ReadExecution(
            self.repository, clock, self.scheduler, self.policy, self.ingress
        )
        self.commitments = Commitments(self.repository, clock, self.payloads)
        self.consolidation = ConsolidationPlanner(self.repository, clock)
        from .rolling_summary import PreparedRollingSummary, RollingSummaryService

        self._PreparedRollingSummary = PreparedRollingSummary
        self.rolling_summary = RollingSummaryService(
            self.repository, clock, self.payloads
        )
        # Local-only authority; no chat command or platform event can obtain it.
        self.maintenance_recovery_capability = object()
        from .memory.audience import Audience

        self.memory_audience_capability = object()
        self.memory_audience = Audience(
            self.repository, administrator_capability=self.memory_audience_capability
        )
        self.gateway = ModelGateway(
            self.repository,
            clock,
            max_pending_tokens=None
            if self.token_limits_disabled
            else (daily_limit if daily_limit is not None else 0),
            adapter=model_adapter,
        )
        self.delivery = Delivery(
            self.repository,
            clock,
            self.scheduler,
            self.ingress,
            self.payloads,
            segment_size=segment_size,
        )
        self.delivery.set_proactive_breaker_enabled(
            bool(
                release_profile is not None
                and release_profile.version == "mvp0-plugin-qq-v1"
                and release_profile.m4_enabled
                and release_profile.proactive_circuit_breaker_enabled
            )
        )
        self.channel_handoff = (
            ChannelHandoff(
                self.repository, self.clock,
                lambda scope: self.release_profile.allows_scope(scope) and self.transport.can_send_observed(scope),
                group_allowed=lambda scope: self.release_profile.allows_proactive(scope),
                scope_allowed=lambda scope: self.release_profile.allows_scope(scope),
                relationship_check=self._check_handoff_relationship,
                segment_size=segment_size,
            )
            if release_profile is not None and release_profile.version == "mvp0-plugin-qq-v1"
            and callable(getattr(transport, "can_send_observed", None))
            else None
        )
        self.handoff_coordinator = HandoffCoordinator(self)
        from .reminders import Reminders
        from .reminder_cards import ReminderCards

        self.reminders = Reminders(self.repository, clock, self.delivery)
        self.group_expressions = GroupExpressions(self.repository, lambda: self.clock())
        self.reminder_cards = ReminderCards(
            self.repository,
            lambda: self.clock(),
            self.reminders,
            ttl_ms_getter=lambda: (
                self.release_profile.reminder_draft_ttl_ms
                if self.release_profile is not None
                else 600_000
            ),
            payload_reader=self.payloads.read,
        )
        from .notifications import Notifications

        self.notifications = Notifications(
            self.repository,
            clock,
            self.delivery,
            config=notification_config,
            verifier=notification_verifier,
        )
        self.delivery.notifications = self.notifications
        self.runner, self.transport = conversation_runner, transport
        self.persona_text, self.provider_id, self.model, self.daily_limit = (
            persona_text,
            provider_id,
            model,
            daily_limit,
        )
        self.persona_version, self.persona_source_id = (
            persona_version,
            persona_source_id,
        )
        self.persona_loader = None
        self.active, self.background = {}, None
        self.fixed_kb = None
        self.native_kb = None
        self.web_reading = None
        self.turn_message_views = {}
        self.turn_entry_kinds = {}
        self.turn_continuations = {}
        self.sending = set()
        self.maintaining = set()
        self.executing = set()
        self.wakeup = _BroadcastWakeup()
        from .life import Life

        self.life = Life(self)
        from .social import Social

        self.social = Social(self)
        self.scene_prompts = ScenePromptRegistry(
            overrides=release_profile.scene_prompts
            if release_profile is not None
            else None,
            clock=clock,
        )
        self._transport_recovery_lock = asyncio.Lock()
        self._transport_retry_at = 0
        self._transport_episode_started_at = None
        self.media_context_coordinator = MediaContextCoordinator(self)
        self.maintenance_coordinator = MaintenanceCoordinator(self)
        self.conversation_coordinator = ConversationCoordinator(self)
        self.verification_coordinator = PersonVerificationCoordinator(self)
        self._query_embed_cache: dict[tuple[str, str], tuple[str, tuple[float, ...]]] = {}
        self.log_buffer = RingLogBuffer()
        self.repository.ready_gate = self.require_ready

    async def _embed_texts(
        self, texts: list[str] | tuple[str, ...]
    ) -> tuple[str, list[list[float]]] | None:
        """Best-effort text embedding using adapter.embed(); never raises to callers."""
        adapter = getattr(self.gateway, "adapter", None)
        embed_fn = getattr(adapter, "embed", None)
        if embed_fn is None or not texts:
            return None
        try:
            return await embed_fn(list(texts))
        except Exception:
            return None

    async def _embed_query_cached(self, text: str) -> tuple[str, tuple[float, ...]] | None:
        """Best-effort single-query embedding with bounded in-memory cache."""
        clean = (text or "").strip()[:256]
        if not clean:
            return None
        adapter = getattr(self.gateway, "adapter", None)
        binding = getattr(adapter, "embedding_binding", None)
        model_key = f"{binding.provider_id}:{binding.model}" if binding else "default"
        cache_key = (model_key, clean)
        cached = self._query_embed_cache.get(cache_key)
        if cached is not None:
            return cached
        res = await self._embed_texts([clean])
        if res is None or not res[1]:
            return None
        model_version, vectors = res
        vec = tuple(float(v) for v in vectors[0])
        if len(self._query_embed_cache) >= 64:
            self._query_embed_cache.clear()
        self._query_embed_cache[cache_key] = (model_version, vec)
        return model_version, vec

    def _record_scene_prompt_error(self, error):
        """Append a locatable template validation or fallback error to yy_audit."""
        try:
            with self.repository.transaction() as conn:
                conn.execute(
                    "INSERT INTO yy_audit VALUES(?,?,?,?,?,?,?,?,?,?)",
                    (
                        str(uuid4()),
                        self.owner,
                        "scene_prompt",
                        error.scene,
                        None,
                        error.fallback_version,
                        error.code,
                        "runtime",
                        error.occurred_at,
                        f"{error.detail[:120]}|rejected={error.rejected_digest}",
                    ),
                )
        except sqlite3.Error:
            pass

    @staticmethod
    def _has_table(conn, name: str) -> bool:
        return bool(
            conn.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (name,)
            ).fetchone()
        )

    def _strict_audience_active(self) -> bool:
        profile = self.release_profile
        return bool(
            profile is not None
            and profile.version == "mvp0-plugin-qq-v1"
            and profile.audience_isolation_enabled
        )

    def _release_anchor_event(self, scope: str, evidence_id: str) -> None:
        if self.event_registry is None:
            return
        row = self.repository.connection.execute(
            "SELECT external_id FROM yy_evidence WHERE id=? AND scope=?",
            (evidence_id, scope),
        ).fetchone()
        if row is not None and row[0]:
            self.event_registry.events.pop((scope, row[0]), None)

    def _release_speech_event(self, speech_id: str, scope: str) -> None:
        if self.event_registry is None:
            return
        row = self.repository.connection.execute(
            "SELECT r.source_id FROM yy_speeches s "
            "JOIN yy_jobs j ON j.scope=s.scope AND j.dedup_key=s.cause_id "
            "JOIN yy_m3x_routes r ON r.evidence_id=j.payload_ref "
            "WHERE s.id=? AND s.scope=?",
            (speech_id, scope),
        ).fetchone()
        if row is not None and row[0]:
            self.event_registry.events.pop((scope, row[0]), None)

    def _batch4_expression_active(self) -> bool:
        profile = self.release_profile
        return bool(
            profile is not None
            and profile.version == "mvp0-plugin-qq-v1"
            and (
                profile.qq_quote_enabled
                or profile.multi_segment_delivery_enabled
                or profile.casual_bubble_split_enabled
                or profile.qq_emoji_enabled
                or profile.qq_voice_enabled
            )
        )

    def _recent_scope_emoji_ids(
        self, scope: str, *, limit: int = DEFAULT_EMOJI_COOLDOWN_WINDOW
    ) -> tuple[str, ...]:
        if not self._has_table(self.repository.connection, "yy_speech_expression"):
            return ()
        rows = self.repository.connection.execute(
            "SELECT media_ref FROM yy_speech_expression "
            "WHERE scope=? AND media_kind='emoji' AND media_ref IS NOT NULL "
            "AND media_state IN ('planned','submitted','fallback_text') "
            "ORDER BY created_at DESC, speech_id DESC LIMIT ?",
            (scope, int(limit)),
        ).fetchall()
        return tuple(str(row["media_ref"]) for row in rows if row["media_ref"])

    def _plan_speech_expression(
        self,
        *,
        job,
        source,
        purpose: str,
        user_text: str,
        spoken_text: str,
        raw_result_chars: int,
        work_send: dict,
        has_social_candidate: bool,
        decision_emotion: str = "",
        decision_intent: str = "",
        model_segments: tuple[str, ...] | None = None,
        skip_regex_bubble_split: bool = False,
    ) -> dict:
        profile = self.release_profile
        binding = getattr(self.transport, "binding", None)
        caps = resolve_adapter_capabilities(binding, job["scope"])
        adapter_name = caps.get("adapter_name", "unknown")
        has_work = bool(work_send.get("body"))
        content = spoken_text
        full_work_text = spoken_text
        if has_work:
            body = work_send["body"]
            spoken = spoken_text.strip()
            full_work_text = spoken + "\n" + body if spoken and spoken != body else body
            if len(full_work_text) <= 8192:
                content = full_work_text
            else:
                keep = 8192 - len(body)
                content = (
                    spoken[: keep - 1].rstrip() + "\n" + body
                    if keep > 0 and spoken
                    else body[:8192]
                )

        max_seg = min(
            self.delivery.segment_size, int(caps.get("max_text_chars", 4096))
        )
        segments = [content]
        split_mode = "single"
        delivery_mode = "text"
        media_kind = "none"
        media_state = "none"
        media_ref = None
        media_fallback_reason = None
        file_name = None
        attachment_text = None
        use_explicit_segments = False

        if profile.multi_segment_delivery_enabled:
            effective_total = full_work_text if has_work else spoken_text
            if len(effective_total) > max_seg:
                if caps.get("multi_segment_direct") and len(effective_total) <= 8192:
                    segments = split_long_segments(effective_total, segment_size=max_seg)
                    split_mode = "long_multi" if len(segments) > 1 else "single"
                    content = effective_total
                    use_explicit_segments = True
                elif caps.get("file_attachment"):
                    work_title = work_send.get("title") if has_work else None
                    file_name = f"{work_title or 'reply'}.txt"
                    attachment_text = effective_total
                    content = build_work_attachment_summary(
                        title=work_title, original_chars=len(effective_total)
                    )
                    segments = [content]
                    split_mode = "file_attachment"
                    delivery_mode = "file_attachment"
                    media_kind = "file"
                    media_state = "planned"
                    use_explicit_segments = True
                else:
                    limit_chars = (
                        8192 if caps.get("multi_segment_direct") else max_seg
                    )
                    content = build_capacity_limitation_notice(
                        original_chars=len(effective_total), max_chars=limit_chars
                    )
                    segments = [content]
                    split_mode = "capacity_limited"
                    delivery_mode = "capacity_limited"
                    use_explicit_segments = True
        elif raw_result_chars > 4096:
            raise StoreError("MVP0_RESPONSE_TOO_LARGE")

        scene_key = select_scene(
            conversation_type=ScopeKey.parse(job["scope"]).conversation_type,
            purpose=purpose,
            text=user_text,
            has_social_candidate=has_social_candidate,
        )
        if (
            profile.casual_bubble_split_enabled
            and profile.multi_segment_delivery_enabled
            and split_mode == "single"
            and delivery_mode == "text"
            and caps.get("multi_segment_direct")
        ):
            if (
                model_segments
                and len(model_segments) > 1
                and not has_work
                and scene_key != "long_answer"
                and purpose in ("direct", "proactive")
            ):
                cap = min(max(int(profile.casual_bubble_max_segments), 1), 2)
                if len(model_segments) <= cap:
                    segments = list(model_segments)
                    split_mode = "casual_dual"
                    use_explicit_segments = True
            elif not skip_regex_bubble_split and model_segments is None:
                segments, split_mode = split_casual_bubbles(
                    content,
                    max_segments=profile.casual_bubble_max_segments,
                    scene_key=scene_key,
                    has_work=has_work,
                    purpose=purpose,
                )
                if len(segments) > 1:
                    use_explicit_segments = True

        if (
            profile.qq_voice_enabled
            and purpose == "direct"
            and not has_work
            and split_mode not in ("file_attachment", "capacity_limited")
        ):
            voice_mode = detect_voice_request(user_text)
            if voice_mode is not None:
                if len(segments) > 1:
                    segments = [content]
                    split_mode = "single"
                    use_explicit_segments = False
                media_kind = "voice"
                delivery_mode = voice_mode
                has_synth = getattr(self.transport, "voice_synthesizer", None) is not None
                if not caps.get("voice_record"):
                    media_state = "fallback_text"
                    media_fallback_reason = "VOICE_CAPABILITY_UNAVAILABLE"
                    delivery_mode = "text"
                elif not has_synth:
                    media_state = "fallback_text"
                    media_fallback_reason = "VOICE_SYNTHESIZER_UNAVAILABLE"
                    delivery_mode = "text"
                else:
                    media_state = "planned"

        if (
            profile.qq_emoji_enabled
            and job["scope"] in profile.qq_emoji_allowed_scopes
            and purpose in ("direct", "proactive")
            and not has_work
            and scene_key != "long_answer"
            and media_kind == "none"
            and split_mode != "capacity_limited"
        ):
            catalog = getattr(self.transport, "emoji_catalog", None)
            if profile.qq_semantic_emoji_enabled:
                recent_ids = self._recent_scope_emoji_ids(job["scope"])
                chosen = select_semantic_emoji(
                    content,
                    user_text,
                    decision_emotion=decision_emotion,
                    decision_intent=decision_intent,
                    recent_emoji_ids=recent_ids,
                    catalog=catalog,
                )
            else:
                chosen = select_curated_emoji(content, user_text, catalog=catalog)
            if chosen is not None:
                media_kind = "emoji"
                media_ref = chosen["id"]
                if not caps.get("emoji_image"):
                    media_state = "fallback_text"
                    media_fallback_reason = "ADAPTER_EMOJI_UNAVAILABLE"
                else:
                    media_state = "planned"
                    delivery_mode = "text_with_emoji"

        if profile.qq_quote_enabled and split_mode != "capacity_limited":
            quote_plan = plan_quote(
                self.repository.connection,
                scope=job["scope"],
                source_evidence_id=source["id"],
                source_external_id=source["external_id"],
                purpose=purpose,
                quote_mode=profile.qq_quote_mode,
                capabilities=caps,
            )
            if quote_plan["quote_state"] == "fallback_no_capability":
                segments[0] = apply_addressee_fallback(
                    segments[0], quote_plan["quote_addressee"]
                )
                content = "".join(segments) if len(segments) == 1 else content
        else:
            quote_plan = {
                "quote_state": "none",
                "quote_target_id": None,
                "quote_evidence_id": None,
                "quote_addressee": None,
            }

        return {
            "content": content,
            "segments": tuple(segments) if use_explicit_segments else None,
            "segment_count": len(segments),
            "adapter": adapter_name,
            "split_mode": split_mode,
            "delivery_mode": delivery_mode,
            "media_kind": media_kind,
            "media_state": media_state,
            "media_ref": media_ref,
            "media_fallback_reason": media_fallback_reason,
            "file_name": file_name,
            "attachment_text": attachment_text,
            **quote_plan,
        }

    def _save_speech_expression(self, speech_id: str, scope: str, plan: dict) -> None:
        if not self._has_table(self.repository.connection, "yy_speech_expression"):
            return
        now = self.clock()
        with self.repository.transaction() as conn:
            conn.execute(
                "INSERT INTO yy_speech_expression("
                "speech_id,scope,adapter,quote_target_id,quote_evidence_id,"
                "quote_state,quote_addressee,split_mode,segment_count,"
                "delivery_mode,media_kind,media_state,media_ref,media_fallback_reason,"
                "typing_delay_ms,file_name,attachment_text,created_at,updated_at"
                ") VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,0,?,?,?,?) "
                "ON CONFLICT(speech_id) DO NOTHING",
                (
                    speech_id,
                    scope,
                    plan["adapter"],
                    plan["quote_target_id"],
                    plan["quote_evidence_id"],
                    plan["quote_state"],
                    plan["quote_addressee"],
                    plan["split_mode"],
                    plan["segment_count"],
                    plan["delivery_mode"],
                    plan["media_kind"],
                    plan["media_state"],
                    plan["media_ref"],
                    plan["media_fallback_reason"],
                    plan["file_name"],
                    plan["attachment_text"],
                    now,
                    now,
                ),
            )
            if plan["split_mode"] == "capacity_limited":
                conn.execute(
                    "INSERT INTO yy_audit VALUES(?,?,?,?,?,?,?,?,?,?)",
                    (
                        str(uuid4()),
                        "delivery-capacity:" + speech_id,
                        "speech",
                        speech_id,
                        None,
                        "queued",
                        "DELIVERY_CAPACITY_LIMITED",
                        "runtime",
                        now,
                        str(plan["adapter"]),
                    ),
                )

    def _wait_channel_available(self, scope: str, channel, route) -> bool:
        from .adapters.qq_official_inbound import FixtureTransport
        from .adapters.qq_event_transport import QQEventTransport

        if (
            channel is None
            or route is None
            or route["scope"] != channel["scope"]
            or route["binding_revision"] != channel["binding_revision"]
            or route["deadline"] is None
            or route["deadline"] <= self.clock()
        ):
            return False
        if not (self.release_profile and self.release_profile.allows_proactive(scope)):
            return False
        if channel["mode"] == "fixture":
            return type(self.transport) is FixtureTransport
        if type(self.transport) is not QQEventTransport or self.event_registry is None:
            return False
        enabled = self.repository.connection.execute(
            "SELECT enabled FROM yy_m3x_native_scopes WHERE scope=?", (scope,)
        ).fetchone()
        if not (enabled and enabled[0]):
            return False
        binding = getattr(self.transport, "binding", None)
        if binding is not None and hasattr(binding, "for_scope"):
            from .adapters.qq_accounts import OneBotIngress

            if isinstance(binding.for_scope(scope), OneBotIngress):
                return self.event_registry.get(scope, route["source_id"]) is not None
        return callable(getattr(getattr(binding, "context", None), "send_message", None))

    def _mark_batch(self, batch_row, *, state: str, reason: str) -> None:
        if batch_row is None:
            return
        with self.repository.transaction() as conn:
            conn.execute(
                "UPDATE yy_group_batches SET state=?,reason_code=?,updated_at=? WHERE id=? AND state IN ('pending','admitted','waiting')",
                (state, reason, self.clock(), batch_row["id"]),
            )

    def _finish_wait_early(self, wait_row, job, *, wait_state: str, reason: str) -> None:
        now = self.clock()
        with self.repository.transaction() as conn:
            conn.execute(
                "UPDATE yy_group_waits SET state=?,reason_code=?,revision=revision+1,updated_at=? WHERE id=? AND state IN ('waiting','reevaluating')",
                (wait_state, reason, now, wait_row["id"]),
            )
        self.scheduler.end(job, state="cancelled", reason=reason)
        self._release_anchor_event(job["scope"], wait_row["anchor_evidence_id"])
        if self.event_registry is not None:
            self.event_registry.release_terminal(job, self.repository)

    def _consume_group_wait_material(
        self, *, scope, actor, text, result, m3x_route, images, media, bilibili_shares
    ) -> bool:
        now = self.clock()
        with self.repository.transaction() as conn:
            wait = conn.execute(
                "SELECT w.*,e.external_id FROM yy_group_waits w "
                "JOIN yy_evidence e ON e.id=w.anchor_evidence_id AND e.scope=w.scope "
                "JOIN yy_jobs j ON j.id=w.reeval_job_id AND j.state='pending' "
                "WHERE w.scope=? AND w.state='waiting' AND w.reevaluated=0 "
                "AND w.deadline_at>? AND e.status='active' AND e.revision=w.anchor_revision "
                "ORDER BY w.created_at DESC LIMIT 1",
                (scope, now),
            ).fetchone()
            if wait is None:
                return False
            cancelled = cancels_wait(wait=wait, actor_id=actor.key, text=text)
            if not cancelled and matches_wait_material(
                expected_kind=wait["expected_kind"],
                target_actor_id=wait["target_actor_id"],
                actor_id=actor.key,
                text=text,
                has_images=bool(images),
                has_media=bool(media),
                has_links=has_link(text, bilibili_shares),
                reply_to_external_id=m3x_route.get("reply_to") if m3x_route else None,
                anchor_external_id=wait["external_id"],
                topic_hint=wait["topic_hint"],
            ):
                conn.execute(
                    "UPDATE yy_group_waits SET state='reevaluating',reevaluated=1,trigger_evidence_id=?,"
                    "reason_code='WAIT_MATERIAL_ARRIVED',revision=revision+1,updated_at=? WHERE id=?",
                    (result.evidence_id, now, wait["id"]),
                )
                conn.execute(
                    "UPDATE yy_jobs SET due_at=?,revision=revision+1,updated_at=? WHERE id=?",
                    (now, now, wait["reeval_job_id"]),
                )
                conn.execute(
                    "UPDATE yy_jobs SET state='cancelled',reason_code='WAIT_TRIGGER_MERGED',revision=revision+1,"
                    "updated_at=? WHERE id=? AND state='pending'",
                    (now, result.job_id),
                )
                conn.execute(
                    "UPDATE yy_group_turn_inputs SET wait_job_id=? WHERE job_id=?",
                    (wait["reeval_job_id"], result.job_id),
                )
                return True
            if cancelled:
                conn.execute(
                    "UPDATE yy_group_waits SET state='topic_changed',reason_code='WAIT_TOPIC_CHANGED',"
                    "revision=revision+1,updated_at=? WHERE id=?",
                    (now, wait["id"]),
                )
                conn.execute(
                    "UPDATE yy_jobs SET state='cancelled',reason_code='WAIT_TOPIC_CHANGED',revision=revision+1,"
                    "updated_at=? WHERE id=?",
                    (now, wait["reeval_job_id"]),
                )
                self._release_anchor_event(scope, wait["anchor_evidence_id"])
            return False

    def _accept_group_observation(self, *, scope: str, external_id: str, result) -> None:
        now = self.clock()
        max_messages = self.release_profile.m4_batch_max_messages
        due_at = now if max_messages == 1 else now + self.release_profile.m4_batch_window_ms
        replaced_anchor = None
        skipped = False
        with self.repository.transaction() as conn:
            ingest_seq = conn.execute(
                "SELECT ingest_seq FROM yy_evidence WHERE id=?", (result.evidence_id,)
            ).fetchone()[0]
            batch = conn.execute(
                "SELECT b.*,j.due_at,e.external_id FROM yy_group_batches b "
                "JOIN yy_jobs j ON j.id=b.job_id JOIN yy_evidence e ON e.id=b.anchor_evidence_id "
                "WHERE b.scope=? AND b.state='pending' AND j.state='pending' AND j.attempts=0 "
                "AND j.due_at>? AND b.message_count<? AND b.watermark_end_seq<? "
                "ORDER BY b.watermark_end_seq DESC LIMIT 1",
                (scope, now, max_messages, ingest_seq),
            ).fetchone()
            batch_id = batch["id"] if batch is not None else str(uuid4())
            if batch is not None:
                replaced_anchor = batch["external_id"]
                new_count = batch["message_count"] + 1
                due_at = now if new_count == max_messages else batch["due_at"]
                conn.execute(
                    "UPDATE yy_jobs SET state='cancelled',reason_code='BATCH_COALESCED',"
                    "revision=revision+1,updated_at=? WHERE id=?",
                    (now, batch["job_id"]),
                )
                conn.execute(
                    "UPDATE yy_group_batches SET watermark_end_seq=?,message_count=?,anchor_evidence_id=?,"
                    "job_id=?,reason_code='BATCH_COALESCED',updated_at=? WHERE id=?",
                    (ingest_seq, new_count, result.evidence_id, result.job_id, now, batch["id"]),
                )
            else:
                pending_count = conn.execute(
                    "SELECT COUNT(*) FROM yy_jobs WHERE kind='proactive' AND state IN ('pending','claimed') "
                    "AND (expires_at IS NULL OR expires_at>?)",
                    (now,),
                ).fetchone()[0]
                skipped = pending_count >= self.release_profile.m4_background_pending_limit
                conn.execute(
                    "INSERT INTO yy_group_batches VALUES(?,?,?,?,?,?,?,?,?,?,?)",
                    (
                        batch_id, scope, ingest_seq, ingest_seq, 1, result.evidence_id, result.job_id,
                        "skipped" if skipped else "pending",
                        "BATCH_SKIPPED_LOAD" if skipped else "BATCH_PENDING", now, now,
                    ),
                )
            conn.execute(
                "UPDATE yy_group_turn_inputs SET batch_id=? WHERE job_id=?",
                (batch_id, result.job_id),
            )
            if skipped:
                conn.execute(
                    "UPDATE yy_jobs SET state='cancelled',reason_code='BATCH_SKIPPED_LOAD',"
                    "revision=revision+1,updated_at=? WHERE id=? AND state='pending'",
                    (now, result.job_id),
                )
            else:
                conn.execute(
                    "UPDATE yy_jobs SET kind='proactive',priority=50,due_at=?,revision=revision+1,"
                    "updated_at=? WHERE id=? AND state='pending'",
                    (due_at, now, result.job_id),
                )
        if self.event_registry is not None:
            if replaced_anchor is not None:
                self.event_registry.events.pop((scope, replaced_anchor), None)
            if skipped:
                self.event_registry.events.pop((scope, external_id), None)
        if not skipped and self.release_profile.memory_enabled:
            self.social._reconcile()
            self.social.attach(result.job_id)

    def _transport_audit(self, reason, generation, hard):
        if self._transport_episode_started_at is None:
            self._transport_episode_started_at = self.clock()
        with self.repository.transaction() as conn:
            conn.execute(
                "INSERT INTO yy_audit VALUES(?,?,?,?,?,?,?,?,?,?)",
                (
                    str(uuid4()),
                    self.owner,
                    "transport_gate",
                    self.release_profile.owned_scope,
                    None,
                    "hard" if hard else "blocked",
                    reason,
                    "runtime",
                    self.clock(),
                    str(generation),
                ),
            )

    def _load_transport_gate(self):
        if not hasattr(self.transport, "mark_failure"):
            return
        row = self.repository.connection.execute(
            "SELECT to_state,reason_code,payload_digest FROM yy_audit WHERE entity_kind='transport_gate' AND entity_id=? ORDER BY rowid DESC LIMIT 1",
            (self.release_profile.owned_scope,),
        ).fetchone()
        if row:
            self.transport.failure_generation = int(row["payload_digest"])
            self.transport.blocked = row["to_state"] != "ready"
            self.transport.hard_blocked = row["to_state"] == "hard"
            self.transport.failure_reason = row["reason_code"]
            if self.transport.blocked:
                self._transport_episode_started_at = self.repository.connection.execute(
                    "SELECT min(at) FROM yy_audit WHERE entity_kind='transport_gate' AND entity_id=? AND rowid>COALESCE((SELECT max(rowid) FROM yy_audit WHERE entity_kind='transport_gate' AND entity_id=? AND to_state='ready'),0)",
                    (
                        self.release_profile.owned_scope,
                        self.release_profile.owned_scope,
                    ),
                ).fetchone()[0]
        self.transport.failure_recorder = self._transport_audit

    async def recheck_transport(self, *, administrator=False):
        """Fenced read-only recheck; hard failures require trusted management."""
        self.require_ready()
        transport = self.transport
        if not getattr(transport, "blocked", False):
            return True
        if transport.hard_blocked and not administrator:
            return False
        if (
            self.clock() < self._transport_retry_at
            or self._transport_recovery_lock.locked()
        ):
            return False
        async with self._transport_recovery_lock:
            self.require_ready()
            generation = transport.failure_generation
            binding = str(transport.scope)
            if binding != self.release_profile.owned_scope:
                transport.mark_failure("ROUTE_UNVERIFIED", hard=True)
                return False
            try:
                platform, client = transport._binding()
            except Exception:
                transport.mark_failure("ROUTE_UNVERIFIED", hard=True)
                return False
            if platform is None:
                transport.mark_failure("ROUTE_UNVERIFIED", hard=True)
                return False
            self._transport_retry_at = self.clock() + 30000
            try:
                await asyncio.wait_for(
                    transport.verify_account(latch_failure=False, client=client),
                    timeout=10,
                )
            except (StoreError, TimeoutError) as error:
                self.require_ready()
                code = (
                    error.code
                    if isinstance(error, StoreError)
                    else "ACCOUNT_UNAVAILABLE"
                )
                transport.mark_failure(
                    code,
                    hard=code in {"ACCOUNT_CHANGED", "MVP0_ADAPTER_UNVERIFIED"},
                )
                return False
            self.require_ready()
            try:
                current_platform, current_client = transport._binding()
            except Exception:
                transport.mark_failure("ROUTE_UNVERIFIED", hard=True)
                return False
            if current_platform is not platform or current_client is not client:
                transport.mark_failure("ROUTE_UNVERIFIED", hard=True)
                return False
            if (
                self.transport is not transport
                or str(transport.scope) != binding
                or self.release_profile.owned_scope != binding
                or transport.failure_generation != generation
            ):
                return False
            with self.repository.transaction() as conn:
                old_jobs = conn.execute(
                    "SELECT j.id FROM yy_jobs j JOIN yy_evidence e ON e.id=j.payload_ref AND e.scope=j.scope WHERE j.scope=? AND j.kind='ingress' AND j.state='pending' AND e.kind='message' AND j.created_at<?",
                    (binding, self._transport_episode_started_at or 0),
                ).fetchall()
                for old_job in old_jobs:
                    conn.execute(
                        "UPDATE yy_jobs SET state='cancelled',reason_code='PRE_FAULT_INPUT_SUPPRESSED',revision=revision+1,updated_at=? WHERE id=? AND state='pending'",
                        (self.clock(), old_job[0]),
                    )
                    conn.execute(
                        "INSERT INTO yy_audit VALUES(?,?,?,?,?,?,?,?,?,?)",
                        (
                            str(uuid4()),
                            old_job[0],
                            "job",
                            old_job[0],
                            "pending",
                            "cancelled",
                            "PRE_FAULT_INPUT_SUPPRESSED",
                            "runtime",
                            self.clock(),
                            "",
                        ),
                    )
                conn.execute(
                    "INSERT INTO yy_audit VALUES(?,?,?,?,?,?,?,?,?,?)",
                    (
                        str(uuid4()),
                        self.owner,
                        "transport_gate",
                        binding,
                        "hard" if transport.hard_blocked else "blocked",
                        "ready",
                        "ACCOUNT_REVERIFIED",
                        "administrator" if administrator else "runtime",
                        self.clock(),
                        str(generation),
                    ),
                )
            transport.blocked = transport.hard_blocked = False
            transport.failure_reason = None
            self._transport_episode_started_at = None
            return True

    def quiesce_for_handoff(self) -> None:
        """Synchronously stop accepting new work and sending before successor takes over."""
        self.state = "superseded"
        self.recovery_stage = "superseded"
        self.db_health_checker.cancel(self.repository.path)
        if self._db_health_task is not None and not self._db_health_task.done():
            self._db_health_task.cancel()
        if self.event_registry is not None:
            self.event_registry.events.clear()
        self.wakeup.set()

    def ownership_status(self) -> dict:
        """Return safe read-only summary of instance lock, generation, and worker loop health."""
        return build_ownership_status(self)

    def require_writer(self) -> None:
        """Reject writes from closed, unowned, or superseded generations."""
        if self.state == "superseded":
            raise StoreError("STALE_EXECUTOR")
        if self.state == "read_only":
            raise StoreError("RESOURCE_BUSY")
        if self.state not in {"starting", "ready", "stopping"} or self.ownership is None:
            raise StoreError("RUNTIME_NOT_READY")
        validate_ownership(self.ownership)

    def require_ready(self) -> None:
        """Close retrieval, model and send access until recovery is complete."""
        if self.state == "superseded":
            raise StoreError("STALE_EXECUTOR")
        if self.state != "ready":
            raise StoreError("RUNTIME_NOT_READY")
        self.require_writer()

    def apply_hot_profile(self, new_profile, *, changed_fields: tuple[str, ...] = ()) -> dict:
        """Atomically swap runtime-tunable policy fields without restarting or canceling active jobs."""
        if self.state != "ready" or self.release_profile is None:
            raise StoreError("RUNTIME_NOT_READY")
        if self.repository.corrupt:
            raise StoreError("DB_CORRUPT_READ_ONLY")
        from .mvp0 import MVP0Profile
        from .settings_view import HOT_CONFIG_FIELDS

        diffs = [
            name
            for name in MVP0Profile.model_fields
            if name != "legacy_models"
            and getattr(self.release_profile, name) != getattr(new_profile, name)
        ]
        cold = [name for name in diffs if name not in HOT_CONFIG_FIELDS]
        if cold:
            raise StoreError("COLD_CONFIG_REQUIRES_RELOAD")

        effective_changed = tuple(changed_fields or diffs)
        self.release_profile = new_profile
        self.scene_prompts = ScenePromptRegistry(
            overrides=new_profile.scene_prompts if new_profile.scene_prompts_enabled else {},
            clock=self.clock,
        )
        self.scene_prompts.attach_audit_sink(self._record_scene_prompt_error)
        self.delivery.set_proactive_breaker_enabled(
            bool(
                new_profile.version == "mvp0-plugin-qq-v1"
                and new_profile.m4_enabled
                and new_profile.proactive_circuit_breaker_enabled
            )
        )
        now = self.clock()
        detail = ",".join(effective_changed)[:120]
        with self.repository.transaction() as conn:
            conn.execute(
                "INSERT INTO yy_audit VALUES(?,?,?,?,?,?,?,?,?,?)",
                (
                    str(uuid4()),
                    f"hot-config:{now}",
                    "runtime",
                    "hot_config",
                    "ready",
                    "ready",
                    "HOT_CONFIG_APPLIED",
                    "administrator",
                    now,
                    detail,
                ),
            )
        self.log_buffer.record(
            "INFO",
            f"Hot config applied ({len(effective_changed)} field(s)): {detail}",
            source="settings",
            code="HOT_CONFIG_APPLIED",
            timestamp_ms=now,
        )
        self.wakeup.set()
        return {"applied": True, "hot_fields": list(effective_changed)}

    async def run_db_health_check(
        self,
        *,
        trigger: str = "manual",
        timeout_seconds: float | None = None,
        quick_check_fn=None,
    ) -> dict:
        """Run isolated read-only integrity check and apply result only if runtime state matches."""
        return await run_runtime_health_check(
            self,
            trigger=trigger,
            timeout_seconds=timeout_seconds,
            quick_check_fn=quick_check_fn,
        )

    async def _run_periodic_db_health(self) -> None:
        try:
            await self.run_db_health_check(trigger="periodic")
        except asyncio.CancelledError:
            raise
        except Exception as error:
            self.log_buffer.record(
                "WARN",
                f"Periodic DB health check failed: {type(error).__name__}",
                source="store",
                code="DB_CHECK_UNAVAILABLE",
                timestamp_ms=self.clock(),
            )

    async def start(
        self,
        *,
        deletion_manifest: tuple[dict, ...] | None,
        legacy_writers_stopped: bool,
        background: bool = False,
        take_over: bool = False,
        read_only_on_busy: bool = False,
    ) -> None:
        """Acquire exclusive DB ownership, migrate, replay deletion and recover before opening.

        Args:
            deletion_manifest: Required trusted restore manifest, even when empty.
            legacy_writers_stopped: Explicit verified cutover precondition.
            background: Start lifecycle-owned isolated worker loops, never an extra dialogue runner.
            take_over: Quiet and replace an older generation inside the same host process.
            read_only_on_busy: Enter read-only diagnostic mode instead of raising RESOURCE_BUSY.

        Raises:
            StoreError: Writer exclusivity or restore evidence is unavailable.
        """
        if (
            self.state != "created"
            or deletion_manifest is None
            or not legacy_writers_stopped
        ):
            raise StoreError("STARTUP_PRECONDITION_FAILED")
        self.state = "starting"
        self.recovery_stage = "ownership"
        try:
            try:
                handle = acquire_ownership(
                    self.repository.path,
                    self.owner,
                    now_ms=self.clock(),
                    quiesce_cb=self.quiesce_for_handoff,
                    take_over=take_over,
                )
            except StoreError as error:
                if error.code == "RESOURCE_BUSY" and read_only_on_busy:
                    holder = probe_owner(self.repository.path)
                    self.ownership_holder = holder
                    self.read_only_reason = "OWNER_LOCK_HELD"
                    self.state = "read_only"
                    self.recovery_stage = "read_only"
                    self.repository.mark_read_only("OWNER_LOCK_HELD")
                    self.repository.writer_gate = lambda: (_ for _ in ()).throw(
                        StoreError("RESOURCE_BUSY")
                    )
                    self.log_buffer.record(
                        "WARN",
                        f"Ledger held by another process (pid={holder.get('pid')}); started in read-only mode",
                        source="store",
                        code="OWNER_LOCK_HELD",
                        timestamp_ms=self.clock(),
                    )
                    logging.getLogger("astrbot").warning(
                        "Yingying started in read-only diagnostic mode: OWNER_LOCK_HELD (pid=%s)",
                        holder.get("pid"),
                    )
                    return
                raise

            self.ownership = handle
            self.generation = handle.generation
            self.recovery_stage = "health_check"
            health = await self.run_db_health_check(trigger="startup")
            if health["status"] == "corrupt":
                self.state = "corrupt"
                self.recovery_stage = "corrupt"
                raise StoreError("DB_CORRUPT_READ_ONLY")

            self.recovery_stage = "migrating"

            def admit_migration(conn):
                validate_ownership(self.ownership)
                if (
                    conn.execute(
                        "SELECT 1 FROM sqlite_master WHERE name='yy_leases'"
                    ).fetchone()
                    and conn.execute(
                        "SELECT 1 FROM yy_leases WHERE resource_key='runtime:yingying' AND holder_id!=? AND expires_at>?",
                        (self.owner, self.clock()),
                    ).fetchone()
                ):
                    raise StoreError("RESOURCE_BUSY")

            self.repository.migrate(now_ms=self.clock(), admission=admit_migration)
            self.repository.writer_gate = self.require_writer
            self.recovery_stage = "recovering"
            self.scene_prompts.attach_audit_sink(self._record_scene_prompt_error)
            if self.release_profile is not None and self.release_profile.version in (
                "mvp0-plugin-v1",
                "mvp0-plugin-m2-v1",
                "mvp0-plugin-m3-v1",
            ):
                self._load_transport_gate()
            await self.evidence.replay_deletions(deletion_manifest)
            with self.repository.transaction() as conn:
                self.delivery.attention.recover(conn)
                conn.execute(
                    "DELETE FROM yy_leases WHERE resource_key='runtime:yingying'"
                )
                conn.execute(
                    "UPDATE yy_leases SET expires_at=0 WHERE resource_key!='runtime:yingying'"
                )
            self.delivery.recover(abandoned=True)
            from .platform_visit import MessageShareQueue

            (self.share_visits or MessageShareQueue(self, None)).cancel_legacy_replies()
            self.social.cancel_legacy_shares()
            with self.repository.transaction() as conn:
                conn.execute("DELETE FROM yy_conversation_video_waits")
            self.tasks.recover(abandoned=True)
            self.life.recover()
            self.media_reviews.recover()
            self.gateway.recover_invocations(abandoned=True)
            if self.release_profile is None:
                self.commitments.recover()
            if self.release_profile is None or self.release_profile.memory_enabled:
                self._recover_maintenance_receipts()
            with self.repository.transaction() as conn:
                if (
                    self.release_profile is not None
                    and self.release_profile.version
                    in ("mvp0-plugin-v1", "mvp0-plugin-m2-v1", "mvp0-plugin-m3-v1")
                ):
                    rows = conn.execute(
                        "SELECT j.id FROM yy_jobs j JOIN yy_evidence e ON e.id=j.payload_ref AND e.scope=j.scope "
                        "WHERE j.scope=? AND j.kind='ingress' AND e.kind='message' AND j.state='pending' "
                        "AND j.expires_at IS NULL AND j.attempts=0 AND j.fence=0 "
                        "AND NOT EXISTS (SELECT 1 FROM yy_run_requests r WHERE r.job_id=j.id) "
                        "AND NOT EXISTS (SELECT 1 FROM yy_model_calls c WHERE c.root_task_id=j.id) "
                        "AND NOT EXISTS (SELECT 1 FROM yy_speeches s WHERE s.scope=j.scope AND s.cause_id=j.dedup_key)",
                        (self.release_profile.owned_scope,),
                    ).fetchall()
                    for row in rows:
                        conn.execute(
                            "UPDATE yy_jobs SET state='cancelled',reason_code='LEGACY_INPUT_NO_EXPIRY',revision=revision+1,updated_at=? WHERE id=? AND state='pending'",
                            (self.clock(), row[0]),
                        )
                        conn.execute(
                            "INSERT INTO yy_audit VALUES(?,?,?,?,?,?,?,?,?,?)",
                            (
                                str(uuid4()),
                                row[0],
                                "job",
                                row[0],
                                "pending",
                                "cancelled",
                                "LEGACY_INPUT_NO_EXPIRY",
                                "runtime",
                                self.clock(),
                                "",
                            ),
                        )
                    uncertain_rows = conn.execute(
                        "SELECT j.id,j.state FROM yy_jobs j JOIN yy_evidence e ON e.id=j.payload_ref AND e.scope=j.scope "
                        "WHERE j.scope=? AND j.kind='ingress' AND e.kind='message' AND j.state IN ('pending','claimed') AND j.expires_at IS NULL",
                        (self.release_profile.owned_scope,),
                    ).fetchall()
                    for row in uncertain_rows:
                        conn.execute(
                            "UPDATE yy_jobs SET state='failed',reason_code='LEGACY_INPUT_ATTENTION_REQUIRED',revision=revision+1,updated_at=? WHERE id=? AND state IN ('pending','claimed')",
                            (self.clock(), row["id"]),
                        )
                        conn.execute(
                            "INSERT INTO yy_audit VALUES(?,?,?,?,?,?,?,?,?,?)",
                            (
                                str(uuid4()),
                                row["id"],
                                "job",
                                row["id"],
                                row["state"],
                                "failed",
                                "LEGACY_INPUT_ATTENTION_REQUIRED",
                                "runtime",
                                self.clock(),
                                "",
                            ),
                        )
                conn.execute(
                    "UPDATE yy_jobs SET state='pending',lease_owner=NULL,lease_until=NULL,revision=revision+1,updated_at=? WHERE state='claimed'",
                    (self.clock(),),
                )
                now_start = self.clock()
                batch_on = bool(
                    self.release_profile is not None
                    and self.release_profile.version == "mvp0-plugin-qq-v1"
                    and self.release_profile.m4_enabled
                    and self.release_profile.m4_batch_enabled
                )
                wait_on = bool(batch_on and self.release_profile.m4_wait_enabled)
                if not batch_on and self._has_table(conn, "yy_group_batches"):
                    conn.execute(
                        "UPDATE yy_group_batches SET state='cancelled',reason_code='BATCH_DISABLED',updated_at=? WHERE state IN ('pending','admitted')",
                        (now_start,),
                    )
                if self._has_table(conn, "yy_group_waits"):
                    if not wait_on:
                        disabled_waits = conn.execute(
                            "SELECT id,reeval_job_id FROM yy_group_waits WHERE state IN ('waiting','reevaluating')"
                        ).fetchall()
                        if disabled_waits:
                            conn.execute(
                                "UPDATE yy_group_waits SET state='cancelled',reason_code='WAIT_DISABLED',revision=revision+1,updated_at=? "
                                "WHERE state IN ('waiting','reevaluating')",
                                (now_start,),
                            )
                            for wrow in disabled_waits:
                                if wrow["reeval_job_id"]:
                                    conn.execute(
                                        "UPDATE yy_jobs SET state='cancelled',reason_code='WAIT_DISABLED',revision=revision+1,updated_at=? WHERE id=? AND state IN ('pending','claimed')",
                                        (now_start, wrow["reeval_job_id"]),
                                    )
                    else:
                        active_waits = conn.execute(
                            "SELECT w.*, e.status AS anchor_status, e.revision AS anchor_rev_now, "
                            "c.scope AS ch_scope, c.platform_type, c.platform_instance, c.application_id, c.binding_revision, c.mode, "
                            "r.scope AS rt_scope, r.binding_revision AS rt_rev, r.deadline AS rt_deadline, r.source_id "
                            "FROM yy_group_waits w "
                            "LEFT JOIN yy_evidence e ON e.id=w.anchor_evidence_id "
                            "LEFT JOIN yy_m3x_scopes c ON c.scope=w.scope "
                            "LEFT JOIN yy_m3x_routes r ON r.evidence_id=w.anchor_evidence_id "
                            "WHERE w.state IN ('waiting','reevaluating')"
                        ).fetchall()
                        for wrow in active_waits:
                            if (
                                wrow["anchor_status"] != "active"
                                or wrow["anchor_rev_now"] != wrow["anchor_revision"]
                            ):
                                wstate, wreject = "source_invalidated", "SOURCE_DELETED"
                            elif wrow["ch_scope"] is not None:
                                channel_row = {
                                    "scope": wrow["ch_scope"],
                                    "binding_revision": wrow["binding_revision"],
                                    "mode": wrow["mode"],
                                }
                                route_row = (
                                    {
                                        "scope": wrow["rt_scope"],
                                        "binding_revision": wrow["rt_rev"],
                                        "deadline": wrow["rt_deadline"],
                                        "source_id": wrow["source_id"],
                                    }
                                    if wrow["rt_scope"] is not None
                                    else None
                                )
                                if not self._wait_channel_available(
                                    wrow["scope"], channel_row, route_row
                                ):
                                    wstate, wreject = (
                                        "window_expired",
                                        "PASSIVE_WINDOW_EXPIRED",
                                    )
                                else:
                                    continue
                            else:
                                continue
                            conn.execute(
                                "UPDATE yy_group_waits SET state=?,reason_code=?,revision=revision+1,updated_at=? WHERE id=?",
                                (wstate, wreject, now_start, wrow["id"]),
                            )
                            if wrow["reeval_job_id"]:
                                conn.execute(
                                    "UPDATE yy_jobs SET state='cancelled',reason_code=?,revision=revision+1,updated_at=? WHERE id=? AND state IN ('pending','claimed')",
                                    (wreject, now_start, wrow["reeval_job_id"]),
                                )
                rolling_on = bool(
                    self.release_profile is not None
                    and self.release_profile.version == "mvp0-plugin-qq-v1"
                    and self.release_profile.memory_enabled
                    and self.release_profile.rolling_summary_enabled
                )
                if not rolling_on:
                    conn.execute(
                        "UPDATE yy_jobs SET state='cancelled',reason_code='ROLLING_SUMMARY_DISABLED',revision=revision+1,updated_at=? "
                        "WHERE kind='rolling_summary' AND state IN ('pending','claimed')",
                        (now_start,),
                    )
                elif self._has_table(conn, "yy_rolling_summaries"):
                    conn.execute(
                        "UPDATE yy_rolling_summaries SET status='stale',reason_code='ROLLING_SUMMARY_EXPIRED',revision=revision+1,updated_at=? "
                        "WHERE status='active' AND expires_at<=?",
                        (now_start, now_start),
                    )
                if self.release_profile is not None:
                    if self.release_profile.version == "mvp0-v1":
                        # Native events cannot be reconstructed after a restart.
                        conn.execute(
                            "UPDATE yy_jobs SET state='cancelled',reason_code='MVP0_NATIVE_EVENT_LOST',revision=revision+1,updated_at=? WHERE kind='ingress' AND state='pending'",
                            (self.clock(),),
                        )
            if self.daily_limit is not None:
                day = (
                    datetime.fromtimestamp(self.clock() / 1000, self.gateway.timezone)
                    .date()
                    .isoformat()
                )
                for category in ("total", "purpose:chat"):
                    self.gateway.configure_bucket(
                        period=day,
                        category=category,
                        limit=None if self.token_limits_disabled else self.daily_limit,
                    )
            self.handoff_coordinator.recover_missing_jobs()
            self.recovery_stage = "ready"
            self.state = "ready"
            if self.m6 is not None:
                self.m6.start()
            if self.n5 is not None:
                self.n5.schedule()
            if background:
                self.background = asyncio.create_task(self._serve())
        except BaseException:
            if self.ownership is not None:
                release_ownership(self.ownership)
                self.ownership = None
            if not self.repository.corrupt and self.state != "superseded":
                self.state = "failed"
            raise

    async def _serve(self) -> None:
        """Own isolated interactive/background/execution worker loops without a 30s global heartbeat."""
        custom_pump = (
            "_pump" in self.__dict__ or type(self)._pump is not Runtime._pump
        )
        tasks = []
        if custom_pump:
            tasks.extend(
                [
                    asyncio.create_task(self._pump()),
                    asyncio.create_task(self._pump()),
                ]
            )
        else:
            tasks.extend(
                [
                    asyncio.create_task(
                        supervise_worker_loop(self, "interactive", self._interactive_pump)
                    ),
                    asyncio.create_task(
                        supervise_worker_loop(self, "background", self._background_pump)
                    ),
                ]
            )
        if self.release_profile is None or (
            self.release_profile.m6_enabled and self.m6 is not None
        ):
            tasks.append(
                asyncio.create_task(
                    supervise_worker_loop(self, "execution", self._execution_pump)
                )
            )
        try:
            await asyncio.gather(*tasks)
        except Exception as error:
            if not self.repository.corrupt and self.state == "ready":
                self.state = "failed"
            logging.getLogger("astrbot").error(
                "Yingying background stopped: %s",
                error.code if isinstance(error, StoreError) else type(error).__name__,
            )
        finally:
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)

    async def _interactive_pump(self) -> None:
        """Dedicated fast-path pump for directed conversations, outbound delivery, and due reminders."""
        while self.state == "ready":
            self.wakeup.clear_interactive()
            scan_started_at = self.clock()
            try:
                work = await asyncio.create_task(self.run_next(kinds=("ingress",)))
                sent = await self.send_next()
                if self.release_profile is None:
                    self.commitments.check_due()
                    work = bool(self.notifications.materialize()) or work
                elif self.release_profile.m5_enabled:
                    work = bool(self.tick_reminders()) or work
            except asyncio.CancelledError:
                if asyncio.current_task().cancelling():
                    raise
                continue
            except (StoreError, sqlite3.Error):
                self.require_ready()
                work, sent = False, None
            if work or sent:
                continue
            next_observation = self.repository.connection.execute(
                "SELECT min(due_at) FROM yy_jobs WHERE kind='ingress' AND state='pending' AND due_at>?",
                (scan_started_at,),
            ).fetchone()[0]
            if self.release_profile and self.release_profile.m5_enabled:
                next_reminder = self.repository.connection.execute(
                    "SELECT min(due_at) FROM yy_reminders WHERE state='scheduled' AND due_at>?",
                    (scan_started_at,),
                ).fetchone()[0]
                if next_reminder is not None:
                    next_observation = (
                        min(next_observation, next_reminder)
                        if next_observation
                        else next_reminder
                    )
            timeout = (
                min(5, max(0.001, (next_observation - self.clock()) / 1000))
                if next_observation
                else 5
            )
            try:
                await asyncio.wait_for(self.wakeup.wait_interactive(), timeout=timeout)
            except TimeoutError:
                pass

    async def _background_pump(self) -> None:
        """Dedicated background pump for proactive turns, visits, memory consolidation, life, and media reviews."""
        while self.state == "ready":
            self.wakeup.clear_background()
            scan_started_at = self.clock()
            try:
                work = False
                if self.release_profile is None or self.release_profile.m4_enabled:
                    work = await asyncio.create_task(self.run_next(kinds=("proactive",)))
                if not work:
                    work = await self.handoff_coordinator.run_next()
                if not work and self.n5 is not None:
                    work = await asyncio.create_task(self.n5.run_next())
                if not work and self.share_visits is not None:
                    work = await asyncio.create_task(self.share_visits.run_next())
                if not work and self.maintenance_limit:
                    self.schedule_maintenance()
                    work = await asyncio.create_task(self.run_maintenance_next())
                if (
                    not work
                    and self.release_profile
                    and self.release_profile.version == "mvp0-plugin-qq-v1"
                    and self.release_profile.memory_enabled
                    and self.release_profile.rolling_summary_enabled
                ):
                    work = await asyncio.create_task(self.run_rolling_summary_next())
                if (
                    not work
                    and self.release_profile
                    and self.release_profile.memory_enabled
                ):
                    work = self.life.consume_candidate()
                    if not work:
                        work = self.life.schedule_due()
                    if not work:
                        work = await asyncio.create_task(self.life.run_next())
                    if not work:
                        work = self.social.schedule()
                    if not work:
                        work = self.life.schedule_exploration()
                if not work and is_media_full_review_enabled(self):
                    work = await asyncio.create_task(self.media_reviews.run_next())
                if not work:
                    self.verification_coordinator.offer_next()
                    work = await self.verification_coordinator.run_next()
                if (
                    self._db_health_next_at is not None
                    and self.clock() >= self._db_health_next_at
                    and (self._db_health_task is None or self._db_health_task.done())
                ):
                    self._db_health_next_at = self.clock() + int(self.db_health_interval_ms)
                    self._db_health_task = asyncio.create_task(self._run_periodic_db_health())
            except asyncio.CancelledError:
                if asyncio.current_task().cancelling():
                    raise
                continue
            except (StoreError, sqlite3.Error):
                self.require_ready()
                work = False
            if work:
                self.wakeup.wake_interactive()
                continue
            # Include work that became due between the claim and the idle check.
            next_observation = self.repository.connection.execute(
                "SELECT min(due_at) FROM yy_jobs WHERE kind='proactive' AND state='pending' AND due_at>?",
                (scan_started_at,),
            ).fetchone()[0]
            if self.release_profile and self.release_profile.memory_enabled:
                next_share = self.repository.connection.execute(
                    "SELECT min(social_next_at) FROM yy_task_candidates "
                    "WHERE state='candidate' AND social_state='later' AND social_next_at>?",
                    (scan_started_at,),
                ).fetchone()[0]
                if next_share is not None:
                    next_observation = min(next_observation or next_share, next_share)
                next_review = self.repository.connection.execute(
                    "SELECT min(next_review_at) FROM yy_desires WHERE state='later' AND source_invalidated=0 AND next_review_at IS NOT NULL"
                ).fetchone()[0]
                if next_review is not None:
                    next_observation = (
                        min(next_observation, next_review)
                        if next_observation
                        else next_review
                    )
            if (
                is_media_full_review_enabled(self)
                and has_media_review_tables(self.repository.connection)
            ):
                next_media_step = self.repository.connection.execute(
                    "SELECT min(due_at) FROM yy_jobs WHERE kind='media_review_step' AND state='pending' AND due_at>?",
                    (scan_started_at,),
                ).fetchone()[0]
                if next_media_step is not None:
                    next_observation = (
                        min(next_observation, next_media_step)
                        if next_observation
                        else next_media_step
                    )
            if (
                self._db_health_next_at is not None
                and self._db_health_next_at > self.clock()
            ):
                next_observation = (
                    min(next_observation, self._db_health_next_at)
                    if next_observation
                    else self._db_health_next_at
                )
            timeout = (
                min(5, max(0.001, (next_observation - self.clock()) / 1000))
                if next_observation
                else 5
            )
            try:
                await asyncio.wait_for(self.wakeup.wait_background(), timeout=timeout)
            except TimeoutError:
                pass

    async def _pump(self) -> None:
        """Wake on input or local deadlines; invoke models only for actual work."""
        while self.state == "ready":
            self.wakeup.clear()
            try:
                work = await asyncio.create_task(self.run_next())
                sent = await self.send_next()
                if not work and sent is None and self.n5 is not None:
                    work = await asyncio.create_task(self.n5.run_next())
                if not work and sent is None and self.share_visits is not None:
                    work = await asyncio.create_task(self.share_visits.run_next())
                if self.release_profile is None:
                    self.commitments.check_due()
                    work = bool(self.notifications.materialize()) or work
                elif self.release_profile.m5_enabled:
                    work = bool(self.tick_reminders()) or work
                if not work and sent is None and self.maintenance_limit:
                    self.schedule_maintenance()
                    work = await asyncio.create_task(self.run_maintenance_next())
                if (
                    not work
                    and sent is None
                    and self.release_profile
                    and self.release_profile.version == "mvp0-plugin-qq-v1"
                    and self.release_profile.memory_enabled
                    and self.release_profile.rolling_summary_enabled
                ):
                    work = await asyncio.create_task(self.run_rolling_summary_next())
                if (
                    not work
                    and sent is None
                    and self.release_profile
                    and self.release_profile.memory_enabled
                ):
                    work = self.life.consume_candidate()
                    if not work:
                        work = self.life.schedule_due()
                    if not work:
                        work = await asyncio.create_task(self.life.run_next())
                    if not work:
                        work = self.social.schedule()
                    if not work:
                        work = self.life.schedule_exploration()
                if (
                    not work
                    and sent is None
                    and is_media_full_review_enabled(self)
                ):
                    work = await asyncio.create_task(self.media_reviews.run_next())
                if not work and sent is None:
                    self.verification_coordinator.offer_next()
                    work = await self.verification_coordinator.run_next()
            except asyncio.CancelledError:
                if asyncio.current_task().cancelling():
                    raise
                continue
            except (StoreError, sqlite3.Error):
                self.require_ready()
                work, sent = False, None
            if work or sent:
                continue
            next_observation = self.repository.connection.execute(
                "SELECT min(due_at) FROM yy_jobs WHERE kind='proactive' AND state='pending' AND due_at>?",
                (self.clock(),),
            ).fetchone()[0]
            if self.release_profile and self.release_profile.memory_enabled:
                next_share = self.repository.connection.execute(
                    "SELECT min(social_next_at) FROM yy_task_candidates "
                    "WHERE state='candidate' AND social_state='later' AND social_next_at>?",
                    (self.clock(),),
                ).fetchone()[0]
                if next_share is not None:
                    next_observation = min(next_observation or next_share, next_share)
                next_review = self.repository.connection.execute(
                    "SELECT min(next_review_at) FROM yy_desires WHERE state='later' AND source_invalidated=0 AND next_review_at IS NOT NULL"
                ).fetchone()[0]
                if next_review is not None:
                    next_observation = (
                        min(next_observation, next_review)
                        if next_observation
                        else next_review
                    )
            if (
                is_media_full_review_enabled(self)
                and has_media_review_tables(self.repository.connection)
            ):
                next_media_step = self.repository.connection.execute(
                    "SELECT min(due_at) FROM yy_jobs WHERE kind='media_review_step' AND state='pending' AND due_at>?",
                    (self.clock(),),
                ).fetchone()[0]
                if next_media_step is not None:
                    next_observation = (
                        min(next_observation, next_media_step)
                        if next_observation
                        else next_media_step
                    )
            if (
                self._db_health_next_at is not None
                and self._db_health_next_at > self.clock()
            ):
                next_observation = (
                    min(next_observation, self._db_health_next_at)
                    if next_observation
                    else self._db_health_next_at
                )
            timeout = (
                min(5, max(0.001, (next_observation - self.clock()) / 1000))
                if next_observation
                else 5
            )
            try:
                await asyncio.wait_for(self.wakeup.wait(), timeout=timeout)
            except TimeoutError:
                pass

    async def accept(
        self,
        *,
        scope: str,
        actor: Actor,
        external_id: str,
        text: str,
        directed: bool,
        m3x_route: dict | None = None,
        images: tuple = (),
        media: tuple = (),
        bilibili_shares: tuple = (),
    ) -> dict:
        """Archive trusted adapter input and cancel preemptible generation.

        Args:
            scope: Complete adapter-resolved audience.
            actor: Trusted author, never a nickname-derived identity.
            external_id: Stable platform or adapter delivery identity.
            text: Raw message body.
            directed: Trusted direct-request signal; native binding sets this explicitly.

        Returns:
            Durable evidence and ingress job references.
        """
        self.require_ready()
        scope_binding = self.repository.connection.execute(
            "SELECT * FROM yy_m3x_scopes WHERE scope=?", (scope,)
        ).fetchone()
        account = None
        if scope_binding:
            from .person import AccountKey

            if self.persons is None:
                raise StoreError("M3X_SCOPE_UNAVAILABLE")
            if not isinstance(m3x_route, dict) or not isinstance(
                m3x_route.get("account"), AccountKey
            ):
                raise StoreError("M3X_ROUTE_REQUIRED")
            key = m3x_route["account"]
            parsed_scope = ScopeKey.parse(scope)
            if (
                key.platform_type != scope_binding["platform_type"]
                or key.platform_instance != scope_binding["platform_instance"]
                or key.application_id != scope_binding["application_id"]
                or key.external_id != actor.account_id
                or actor.platform_instance != key.platform_instance
                or actor.kind != "member"
                or (
                    key.platform_type == "qq_official"
                    and (
                        (
                            parsed_scope.conversation_type == "group"
                            and (
                                key.subject_type != "group_member_openid"
                                or key.subject_scope != parsed_scope.conversation_id
                            )
                        )
                        or (
                            parsed_scope.conversation_type == "private"
                            and (
                                key.subject_type != "user_openid"
                                or key.subject_scope != ""
                                or key.external_id != parsed_scope.conversation_id
                            )
                        )
                        or parsed_scope.conversation_type not in {"group", "private"}
                    )
                )
                or m3x_route.get("binding_revision")
                != scope_binding["binding_revision"]
                or m3x_route.get("source_id") != external_id
                or m3x_route.get("target") != parsed_scope.conversation_id
            ):
                raise StoreError("UNTRUSTED_IDENTITY")
            deadline = m3x_route.get("deadline")
            if deadline is not None and (type(deadline) is not int or deadline <= 0):
                raise StoreError("INVALID_INPUT")
            account = self.persons.ensure_account(key)
        elif m3x_route is not None:
            raise StoreError("M3X_SCOPE_UNBOUND")
        parsed_scope = ScopeKey.parse(scope)
        if (
            self.release_profile
            and self.release_profile.version == "mvp0-plugin-qq-v1"
            and not scope_binding
        ):
            raise StoreError("M3X_SCOPE_UNBOUND")
        direct_entry_kind = (
            str(m3x_route["entry_kind"])
            if isinstance(m3x_route, dict) and m3x_route.get("entry_kind")
            else ("direct_at" if directed else "ordinary")
        )
        if (
            not directed
            and actor.kind == "member"
            and parsed_scope.conversation_type == "group"
            and isinstance(m3x_route, dict)
            and (
                self.release_profile is None
                or self.release_profile.allows_scope(scope)
            )
        ):
            direct_cls = classify_group_direct_address(
                self.repository.connection,
                scope,
                text=text,
                reply_to=m3x_route.get("reply_to"),
                reply_to_self=bool(m3x_route.get("reply_to_self")),
                actor_kind=actor.kind,
                actor_id=actor.account_id,
                already_directed=False,
                allows_proactive=bool(
                    self.release_profile is None
                    or self.release_profile.allows_proactive(scope)
                ),
                mentions_other_only=bool(m3x_route.get("mentions_other_only", False)),
            )
            direct_entry_kind = str(direct_cls["entry_kind"])
            if direct_cls["directed"]:
                directed = True
        if self.release_profile is not None and (
            not self.release_profile.allows_scope(scope)
            or (not directed and not self.release_profile.allows_proactive(scope))
            or actor.kind != "member"
        ):
            raise StoreError("MVP0_INPUT_DISABLED")
        for share in bilibili_shares:
            if (
                not isinstance(share, dict)
                or set(share) != {"url", "title"}
                or not isinstance(share["url"], str)
                or not isinstance(share["title"], str)
                or not _SHARE_URL.match(share["url"])
                or len(share["url"]) > 512
                or len(share["title"]) > 256
            ):
                raise StoreError("INVALID_INPUT")
        if images:
            images = await capture_message_images(images)
            self.require_ready()
        if media:
            media = await capture_message_media(media)
            self.require_ready()
        ref = str(uuid5(NAMESPACE_URL, "input-payload:" + scope + ":" + external_id))
        self.payloads.stage(scope=scope, text=text, reference=ref)
        event = InputEvent(
            command_id=str(
                uuid5(NAMESPACE_URL, "input-command:" + scope + ":" + external_id)
            ),
            scope=scope,
            actor=actor,
            kind="message",
            occurred_at=self.clock(),
            payload_ref=ref,
            digest=hashlib.sha256(text.encode()).hexdigest(),
            external_message_id=external_id,
        )
        # Platform redeliveries use a stable archival timestamp as well as ID.
        previous = self.repository.connection.execute(
            "SELECT occurred_at FROM yy_evidence WHERE scope=? AND kind='message' AND external_id=?",
            (scope, external_id),
        ).fetchone()
        if previous:
            event = event.model_copy(update={"occurred_at": previous[0]})
        try:
            result = await self.ingress.accept(
                event,
                directed=directed,
                message_ttl_ms=300000 if self.release_profile is not None else None,
                group_entry_kind=(direct_entry_kind if parsed_scope.conversation_type == "group" else None),
                images=images,
                media=media,
            )
        finally:
            self.payloads.discard(ref)
        if bilibili_shares and previous is None and not result.duplicate:
            with self.repository.transaction() as conn:
                conn.execute(
                    "INSERT OR IGNORE INTO yy_message_bilibili_cards "
                    "SELECT id,revision,? FROM yy_evidence WHERE id=? AND status='active'",
                    (json.dumps(bilibili_shares, ensure_ascii=False), result.evidence_id),
                )
        if account is not None:
            with self.repository.transaction() as conn:
                conn.execute(
                    "INSERT INTO yy_m3x_routes VALUES(?,?,?,?,?,?,'passive',?,?) ON CONFLICT(evidence_id) DO NOTHING",
                    (
                        result.evidence_id,
                        scope,
                        account["id"],
                        scope_binding["binding_revision"],
                        external_id,
                        m3x_route["target"],
                        m3x_route["deadline"],
                        1,
                    ),
                )
                conn.execute(
                    "INSERT INTO yy_message_observations(evidence_id,platform,adapter,display_name,reply_to,reply_to_self,onebot_friend) VALUES(?,?,?,?,?,?,?) ON CONFLICT(evidence_id) DO NOTHING",
                    (
                        result.evidence_id,
                        m3x_route.get("platform", key.platform_type),
                        m3x_route.get("adapter"),
                        m3x_route.get("display_name"),
                        m3x_route.get("reply_to"),
                        int(m3x_route.get("reply_to_self", False)),
                        int(m3x_route.get("onebot_friend", False)),
                    ),
                )
                route = conn.execute(
                    "SELECT * FROM yy_m3x_routes WHERE evidence_id=?",
                    (result.evidence_id,),
                ).fetchone()
                if (
                    route["scope"],
                    route["account_id"],
                    route["source_id"],
                    route["target"],
                    route["binding_revision"],
                ) != (
                    scope,
                    account["id"],
                    external_id,
                    m3x_route["target"],
                    scope_binding["binding_revision"],
                ) or (
                    previous is None
                    and not result.duplicate
                    and route["deadline"] != m3x_route["deadline"]
                ):
                    raise StoreError("IDEMPOTENCY_CONFLICT")
                from .adapters.host_channels import matches_session

                origin = m3x_route.get("session_origin")
                if (
                    not result.duplicate
                    and matches_session(origin, parsed_scope.platform_instance, parsed_scope.conversation_type == "group")
                ):
                    conn.execute(
                        "INSERT INTO yy_channel_sessions VALUES(?,?,?,?,?) "
                        "ON CONFLICT(scope) DO UPDATE SET session_origin=excluded.session_origin,"
                        " evidence_id=excluded.evidence_id,account_id=excluded.account_id,observed_at=excluded.observed_at "
                        "WHERE excluded.observed_at >= yy_channel_sessions.observed_at",
                        (scope, origin, result.evidence_id, account["id"], event.occurred_at),
                    )
            observer = getattr(self.persons, "observe_account", None)
            if observer is not None:
                observer(evidence_id=result.evidence_id)
                if (
                    self.persons is not None
                    and self.persons.links_enabled
                    and self.person_admin_capability is not None
                    and self._has_table(
                        self.repository.connection, "yy_person_link_candidates"
                    )
                    and self.repository.connection.execute(
                        "SELECT 1 FROM yy_person_link_candidates WHERE status='pending' LIMIT 1"
                    ).fetchone()
                    is not None
                ):
                    self.wakeup.wake_background()
        self.turn_entry_kinds[result.evidence_id] = direct_entry_kind
        if len(self.turn_entry_kinds) > 512:
            self.turn_entry_kinds.pop(next(iter(self.turn_entry_kinds)))
        if isinstance(m3x_route, dict) and isinstance(
            m3x_route.get("message_view"), dict
        ):
            self.turn_message_views[result.evidence_id] = m3x_route["message_view"]
            if len(self.turn_message_views) > 512:
                self.turn_message_views.pop(next(iter(self.turn_message_views)))
        if (
            self.release_profile
            and self.release_profile.m4_enabled
            and directed
            and previous is None
            and not result.duplicate
        ):
            release_wait_anchor: tuple[str, str] | None = None
            with self.repository.transaction() as conn:
                if (
                    self.release_profile.m4_batch_enabled
                    and self.release_profile.m4_wait_enabled
                    and self._has_table(conn, "yy_group_waits")
                ):
                    active_wait = conn.execute(
                        "SELECT * FROM yy_group_waits WHERE scope=? AND state='waiting' ORDER BY created_at DESC LIMIT 1",
                        (scope,),
                    ).fetchone()
                    if active_wait is not None:
                        anchor_ext = conn.execute(
                            "SELECT external_id FROM yy_evidence WHERE id=?",
                            (active_wait["anchor_evidence_id"],),
                        ).fetchone()
                        if should_consume_wait_on_direct(
                            wait=dict(active_wait),
                            actor_id=actor.key,
                            text=text,
                            has_images=bool(images),
                            has_media=bool(media),
                            has_links=has_link(text, bilibili_shares),
                            reply_to_external_id=m3x_route.get("reply_to")
                            if m3x_route
                            else None,
                            anchor_external_id=anchor_ext[0] if anchor_ext else None,
                        ):
                            conn.execute(
                                "UPDATE yy_group_waits SET state='consumed_direct',reason_code='WAIT_CONSUMED_BY_DIRECT',revision=revision+1,updated_at=? WHERE id=? AND state='waiting'",
                                (self.clock(), active_wait["id"]),
                            )
                            if active_wait["reeval_job_id"]:
                                conn.execute(
                                    "UPDATE yy_jobs SET state='cancelled',reason_code='WAIT_CONSUMED_BY_DIRECT',revision=revision+1,updated_at=? WHERE id=? AND state IN ('pending','claimed')",
                                    (self.clock(), active_wait["reeval_job_id"]),
                                )
                            if anchor_ext and anchor_ext[0]:
                                release_wait_anchor = (scope, anchor_ext[0])
            if release_wait_anchor is not None and self.event_registry is not None:
                self.event_registry.events.pop(release_wait_anchor, None)
        if (
            self.release_profile
            and self.release_profile.m4_enabled
            and not directed
            and previous is None
            and not result.duplicate
        ):
            in_group = parsed_scope.conversation_type == "group"
            merged_into_wait = (
                in_group
                and self.release_profile.m4_batch_enabled
                and self.release_profile.m4_wait_enabled
                and self._consume_group_wait_material(
                    scope=scope, actor=actor, text=text, result=result, m3x_route=m3x_route,
                    images=images, media=media, bilibili_shares=bilibili_shares,
                )
            )
            cont_eval: dict = {}
            if in_group and not merged_into_wait:
                cont_eval = evaluate_inferred_continuation(
                    self.repository.connection,
                    self.payloads,
                    scope=scope,
                    evidence_id=result.evidence_id,
                    now_ms=self.clock(),
                )
            if merged_into_wait:
                if self.event_registry is not None:
                    self.event_registry.events.pop((scope, external_id), None)
            elif cont_eval.get("matched"):
                self.turn_entry_kinds[result.evidence_id] = "continuation"
                self.turn_continuations[result.evidence_id] = cont_eval
                if len(self.turn_continuations) > 512:
                    self.turn_continuations.pop(next(iter(self.turn_continuations)))
                with self.repository.transaction() as conn:
                    conn.execute(
                        "UPDATE yy_jobs SET kind='proactive',priority=40,due_at=?,dedup_key=?,revision=revision+1,updated_at=? "
                        "WHERE id=? AND state='pending'",
                        (
                            self.clock(),
                            f"continuation:{result.evidence_id}",
                            self.clock(),
                            result.job_id,
                        ),
                    )
                    conn.execute(
                        "UPDATE yy_group_turn_inputs SET entry_kind='continuation' WHERE job_id=?",
                        (result.job_id,),
                    )
                if self.release_profile.memory_enabled:
                    self.social._reconcile()
                    self.social.attach(result.job_id)
            elif self.release_profile.m4_batch_enabled:
                self._accept_group_observation(scope=scope, external_id=external_id, result=result)
            else:
                with self.repository.transaction() as conn:
                    if not in_group:
                        conn.execute(
                            "UPDATE yy_jobs SET state='cancelled',reason_code='NEWER_OBSERVATION',revision=revision+1,updated_at=? "
                            "WHERE scope=? AND kind='proactive' AND state='pending' AND id!=? AND dedup_key NOT LIKE 'continuation:%'",
                            (self.clock(), scope, result.job_id),
                        )
                    conn.execute(
                        "UPDATE yy_jobs SET kind='proactive',priority=50,due_at=?,revision=revision+1,updated_at=? WHERE id=? AND state='pending'",
                        (self.clock() + 250, self.clock(), result.job_id),
                    )
                if self.release_profile.memory_enabled:
                    self.social._reconcile()
                    self.social.attach(result.job_id)
        if (
            self.release_profile
            and self.release_profile.memory_enabled
            and previous is None
            and not result.duplicate
        ):
            ev_seq_row = self.repository.connection.execute(
                "SELECT ingest_seq FROM yy_evidence WHERE id=?", (result.evidence_id,)
            ).fetchone()
            if ev_seq_row is not None:
                self.social.observe_reply(
                    scope, ingest_seq=ev_seq_row[0], now=self.clock()
                )
            self.life.observe(scope=scope, evidence_id=result.evidence_id, text=text)
        if (
            directed and self.release_profile and self.release_profile.memory_enabled
            and getattr(self.gateway.adapter, "expression_binding", None) is not None
            and previous is None and not result.duplicate
        ):
            self.social._reconcile()
            self.social.attach(result.job_id)
        if (
            self.release_profile
            and self.release_profile.version == "mvp0-plugin-qq-v1"
            and previous is None
            and not result.duplicate
        ):
            if self.release_profile.joke_boundary_enabled:
                from .social_affect import detect_joke_pushback, record_joke_boundary_signal

                if detect_joke_pushback(text):
                    record_joke_boundary_signal(
                        self.repository,
                        scope=scope,
                        subject_id=actor.key,
                        event_kind="pushback",
                        now_ms=self.clock(),
                    )
            if (
                self.release_profile.private_burst_merge_enabled
                and parsed_scope.conversation_type == "private"
                and directed
            ):
                self._coalesce_private_burst(
                    scope=scope,
                    anchor_job_id=result.job_id,
                    anchor_evidence_id=result.evidence_id,
                )
            elif (
                directed
                and parsed_scope.conversation_type == "group"
                and isinstance(m3x_route, dict)
                and m3x_route.get("reply_to")
            ):
                reply_match = resolve_real_reply_to_bot(
                    self.repository.connection,
                    scope,
                    reply_to=m3x_route.get("reply_to"),
                    reply_to_self=bool(m3x_route.get("reply_to_self")),
                    actor_kind=actor.kind,
                    actor_id=actor.account_id,
                )
                if reply_match["matched"]:
                    self._coalesce_duplicate_group_reply(
                        scope=scope,
                        actor=actor,
                        reply_to=str(m3x_route["reply_to"]),
                        text=text,
                        job_id=result.job_id,
                        evidence_id=result.evidence_id,
                    )
        self.wakeup.set()
        active = self.active.get(scope)
        if (
            previous is None
            and not result.duplicate
            and active
            and active[1] == "proactive"
            and (directed or parsed_scope.conversation_type != "group")
        ):
            active[0].cancel()
            await asyncio.gather(active[0], return_exceptions=True)
        return {
            **result.model_dump(),
            "duplicate": previous is not None or result.duplicate,
        }

    def _coalesce_duplicate_group_reply(
        self,
        *,
        scope: str,
        actor: Actor,
        reply_to: str,
        text: str,
        job_id: str,
        evidence_id: str,
    ) -> None:
        """Coalesce repeated identical short-window quotes of the same outbound message ID."""
        cur_norm = normalize_reply_text(text)
        if not cur_norm:
            return
        now = self.clock()
        release_keys: list[tuple[str, str]] = []
        with self.repository.transaction() as conn:
            if not self._has_table(conn, "yy_message_observations"):
                return
            prior_rows = conn.execute(
                "SELECT e.id AS evidence_id, e.external_id, e.payload_ref, e.occurred_at, "
                "j.id AS job_id, j.state AS job_state "
                "FROM yy_evidence e "
                "JOIN yy_message_observations o ON o.evidence_id=e.id "
                "JOIN yy_jobs j ON j.scope=e.scope AND j.payload_ref=e.id AND j.kind='ingress' "
                "WHERE e.scope=? AND e.actor_id=? AND e.kind='message' AND e.status='active' "
                "AND e.id!=? AND o.reply_to=? AND e.occurred_at>=? "
                "AND j.state IN ('pending','claimed','completed') "
                "ORDER BY e.ingest_seq DESC LIMIT 5",
                (
                    scope,
                    actor.key,
                    evidence_id,
                    reply_to,
                    now - DUPLICATE_REPLY_COALESCE_WINDOW_MS,
                ),
            ).fetchall()
            for row in prior_rows:
                try:
                    prior_text = self.payloads.read(row["payload_ref"], scope=scope)
                except Exception:
                    continue
                if normalize_reply_text(prior_text) != cur_norm:
                    continue
                if row["job_state"] == "pending":
                    conn.execute(
                        "UPDATE yy_jobs SET state='cancelled',reason_code='DUPLICATE_REPLY_COALESCED',"
                        "revision=revision+1,updated_at=? WHERE id=? AND state='pending'",
                        (now, row["job_id"]),
                    )
                    if row["external_id"]:
                        release_keys.append((scope, row["external_id"]))
                else:
                    conn.execute(
                        "UPDATE yy_jobs SET state='cancelled',reason_code='DUPLICATE_REPLY_COALESCED',"
                        "revision=revision+1,updated_at=? WHERE id=? AND state='pending'",
                        (now, job_id),
                    )
                    cur_ext = conn.execute(
                        "SELECT external_id FROM yy_evidence WHERE id=?", (evidence_id,)
                    ).fetchone()
                    if cur_ext and cur_ext[0]:
                        release_keys.append((scope, cur_ext[0]))
                    break
        if self.event_registry is not None:
            for item_key in release_keys:
                self.event_registry.events.pop(item_key, None)

    def _coalesce_private_burst(
        self, *, scope: str, anchor_job_id: str, anchor_evidence_id: str
    ) -> None:
        """Coalesce earlier pending direct ingress jobs in one private scope into the latest job."""
        now = self.clock()
        release_keys: list[tuple[str, str]] = []
        with self.repository.transaction() as conn:
            if not self._has_table(conn, "yy_private_burst_merges"):
                return
            pending = conn.execute(
                "SELECT j.id AS job_id, j.payload_ref AS evidence_id, e.external_id "
                "FROM yy_jobs j JOIN yy_evidence e ON e.id=j.payload_ref "
                "WHERE j.scope=? AND j.kind='ingress' AND j.state='pending' AND j.id!=? "
                "ORDER BY e.ingest_seq ASC",
                (scope, anchor_job_id),
            ).fetchall()
            if not pending:
                return
            merged_ids: list[str] = []
            seen: set[str] = set()
            for row in pending:
                prior_merge = conn.execute(
                    "SELECT merged_evidence_ids_json FROM yy_private_burst_merges WHERE anchor_job_id=?",
                    (row["job_id"],),
                ).fetchone()
                if prior_merge is not None:
                    try:
                        prior_list = json.loads(prior_merge["merged_evidence_ids_json"] or "[]")
                    except ValueError:
                        prior_list = []
                    for ev_id in prior_list:
                        if isinstance(ev_id, str) and ev_id not in seen:
                            seen.add(ev_id)
                            merged_ids.append(ev_id)
                    conn.execute(
                        "DELETE FROM yy_private_burst_merges WHERE anchor_job_id=?",
                        (row["job_id"],),
                    )
                ev_id = row["evidence_id"]
                if ev_id not in seen:
                    seen.add(ev_id)
                    merged_ids.append(ev_id)
                conn.execute(
                    "UPDATE yy_jobs SET state='cancelled',reason_code='PRIVATE_BURST_MERGED',"
                    "revision=revision+1,updated_at=? WHERE id=? AND state='pending'",
                    (now, row["job_id"]),
                )
                if row["external_id"]:
                    release_keys.append((scope, row["external_id"]))
            if anchor_evidence_id not in seen:
                merged_ids.append(anchor_evidence_id)
            conn.execute(
                "INSERT INTO yy_private_burst_merges VALUES(?,?,?,?,?,?,?,?) "
                "ON CONFLICT(anchor_job_id) DO UPDATE SET "
                "anchor_evidence_id=excluded.anchor_evidence_id,"
                "merged_evidence_ids_json=excluded.merged_evidence_ids_json,"
                "merged_count=excluded.merged_count,updated_at=excluded.updated_at",
                (
                    str(uuid4()),
                    scope,
                    anchor_job_id,
                    anchor_evidence_id,
                    json.dumps(merged_ids, ensure_ascii=False),
                    len(merged_ids),
                    now,
                    now,
                ),
            )
        if self.event_registry is not None:
            for item_key in release_keys:
                self.event_registry.events.pop(item_key, None)

    def install_m3x_scope(
        self,
        *,
        scope,
        platform_type,
        platform_instance,
        application_id,
        binding_revision,
        persons,
        fixture=False,
        native=False,
    ):
        """Install an explicitly configured fixture or native QQ binding."""
        from .adapters.qq_official_inbound import FixtureTransport
        from .adapters.qq_event_transport import QQEventTransport
        from .contracts import ScopeKey
        from .person import PersonService

        self.require_ready()
        parsed = ScopeKey.parse(scope)
        if (
            not isinstance(persons, PersonService)
            or persons.repository is not self.repository
            or parsed.platform_instance != platform_instance
            or parsed.bot_account != application_id
            or (
                self.release_profile is not None
                and not self.release_profile.allows_scope(scope)
            )
            or type(binding_revision) is not int
            or binding_revision < 1
            or not application_id
            or application_id in {"qq_official", "unknown_selfid"}
            or type(fixture) is not bool
            or type(native) is not bool
            or (fixture and native)
            or (fixture and type(self.transport) is not FixtureTransport)
            or (native and type(self.transport) is not QQEventTransport)
        ):
            raise StoreError("UNTRUSTED_IDENTITY")
        mode = "fixture" if fixture else "blocked"
        with self.repository.transaction() as conn:
            old = conn.execute(
                "SELECT * FROM yy_m3x_scopes WHERE scope=?", (scope,)
            ).fetchone()
            value = (
                scope,
                platform_type,
                platform_instance,
                application_id,
                binding_revision,
                mode,
            )
            if old and tuple(old) != value:
                raise StoreError("M3X_BINDING_CONFLICT")
            conn.execute(
                "INSERT INTO yy_m3x_scopes VALUES(?,?,?,?,?,?) ON CONFLICT(scope) DO NOTHING",
                value,
            )
            if native:
                conn.execute(
                    "INSERT INTO yy_m3x_native_scopes VALUES(?,1) ON CONFLICT(scope) DO UPDATE SET enabled=1",
                    (scope,),
                )
        self.persons = persons

    def account_statuses(self) -> list[dict]:
        """Return per-account availability without raising on offline sibling platforms."""
        binding = getattr(self.transport, "binding", None)
        status_fn = getattr(binding, "account_statuses", None)
        return status_fn() if callable(status_fn) else []

    def maybe_initiate_account_verification(
        self, *, candidate_id: str | None = None, now_ms: int | None = None
    ) -> dict:
        """Attempt one guarded private outreach for an unresolved same-nickname candidate."""
        from .person_verification import initiate_verification_outreach

        return initiate_verification_outreach(
            self, candidate_id=candidate_id, now_ms=now_ms
        )

    def _maybe_schedule_account_verification(self) -> bool:
        """Offer one eligible verification-decision job without auto-enqueueing outreach."""
        return self.verification_coordinator.offer_next()

    def _check_handoff_relationship(self, conn, first_account_id, second_account_id, person_id):
        if self.persons is None:
            raise StoreError("IDENTITY_STALE")
        self.persons.require_link_access(conn, first_account_id, second_account_id, person_id)

    def _m3x_channel_valid(self, channel, route, *, proactive=False, require_event=True):
        from .adapters.qq_official_inbound import FixtureTransport
        from .adapters.qq_event_transport import QQEventTransport

        if (
            channel is None
            or route is None
            or route["scope"] != channel["scope"]
            or route["binding_revision"] != channel["binding_revision"]
            or route["deadline"] is None
            or route["deadline"] <= self.clock()
        ):
            return False
        if channel["mode"] == "fixture":
            return type(self.transport) is FixtureTransport
        if type(self.transport) is not QQEventTransport or self.event_registry is None:
            return False
        enabled = self.repository.connection.execute(
            "SELECT enabled FROM yy_m3x_native_scopes WHERE scope=?",
            (channel["scope"],),
        ).fetchone()
        if proactive:
            return bool(
                enabled
                and enabled[0]
                and self.release_profile
                and self.release_profile.allows_proactive(channel["scope"])
                and callable(
                    getattr(self.transport.binding.context, "send_message", None)
                )
            )
        return bool(
            enabled
            and enabled[0]
            and (not require_event or self.event_registry.get(channel["scope"], route["source_id"]))
        )

    def revoke_m3x_scope(self, *, scope, expected_revision):
        """Fence a trusted channel binding without modifying submitted attempts."""
        self.require_ready()
        now = self.clock()
        with self.repository.transaction() as conn:
            current = conn.execute(
                "SELECT binding_revision FROM yy_m3x_scopes WHERE scope=?", (scope,)
            ).fetchone()
            if current is None or current[0] != expected_revision:
                raise StoreError("REVISION_CONFLICT")
            conn.execute(
                "UPDATE yy_m3x_scopes SET mode='blocked',binding_revision=binding_revision+1 WHERE scope=?",
                (scope,),
            )
            conn.execute(
                "UPDATE yy_m3x_native_scopes SET enabled=0 WHERE scope=?", (scope,)
            )
            conn.execute(
                "UPDATE yy_outbox SET state='dead',revision=revision+1,updated_at=? WHERE kind='speech' AND state='prepared' AND payload_ref IN (SELECT speech_id FROM yy_m3x_speech_identity WHERE scope=?)",
                (now, scope),
            )
            conn.execute(
                "UPDATE yy_speeches SET state='stale',revision=revision+1,updated_at=? WHERE state='queued' AND id IN (SELECT speech_id FROM yy_m3x_speech_identity WHERE scope=?) AND NOT EXISTS(SELECT 1 FROM yy_outbox o WHERE o.payload_ref=yy_speeches.id AND o.state='claimed')",
                (now, scope),
            )
            conn.execute(
                "UPDATE yy_speech_segments SET state='failed' WHERE state='queued' AND speech_id IN (SELECT id FROM yy_speeches WHERE state='submitted' AND id IN (SELECT speech_id FROM yy_m3x_speech_identity WHERE scope=?))",
                (scope,),
            )
            conn.execute(
                "UPDATE yy_speeches SET state='uncertain',revision=revision+1,updated_at=? WHERE state='submitted' AND id IN (SELECT speech_id FROM yy_m3x_speech_identity WHERE scope=?) AND EXISTS(SELECT 1 FROM yy_outbox o WHERE o.payload_ref=yy_speeches.id AND o.state='dead')",
                (now, scope),
            )

    def _send_attempt_count(self):
        if self.release_profile and self.release_profile.version == "mvp0-plugin-qq-v1":
            return self.repository.connection.execute(
                "SELECT count(*) FROM yy_delivery_attempts WHERE created_at>=?",
                (self.clock() - 86400000,),
            ).fetchone()[0]
        return self.repository.connection.execute(
            "SELECT count(*) FROM yy_delivery_attempts"
        ).fetchone()[0]

    def tick_reminders(self):
        """Materialize due user reminders without a model or native event."""
        self.require_ready()
        if not self.release_profile or not self.release_profile.m5_enabled:
            return 0
        pending = set(
            self.reminders.materialize(allowed_scope=self.release_profile.allows_scope)
        )
        new = pending - self.release_speeches
        self.release_speeches.update(pending)
        return len(new)

    def offer_proactive(self, *, scope: str, cause_id: str, evidence_id: str) -> dict:
        """Queue an opportunity, never send it merely because it exists.

        Args:
            scope: Trusted target audience.
            cause_id: Stable opportunity/completion cause.
            evidence_id: Scoped supporting evidence.

        Returns:
            Deduplicated local job reference.
        """
        self.require_ready()
        if self.release_profile is not None:
            raise StoreError("MVP0_CAPABILITY_DISABLED")
        existing = self.repository.connection.execute(
            "SELECT id,payload_ref FROM yy_jobs WHERE dedup_key=?",
            ("proactive:" + scope + ":" + cause_id,),
        ).fetchone()
        if existing:
            if existing["payload_ref"] != evidence_id:
                raise StoreError("IDEMPOTENCY_CONFLICT")
            return {"id": existing["id"], "duplicate": True}
        return self.scheduler.offer(
            command_id=str(uuid5(NAMESPACE_URL, "offer:" + scope + cause_id)),
            scope=scope,
            kind="proactive",
            dedup_key="proactive:" + scope + ":" + cause_id,
            payload_ref=evidence_id,
            priority=50,
            due_at=self.clock(),
            expires_at=self.clock() + 60000,
        )

    async def run_next(self, *, kinds: tuple[str, ...] | None = None) -> bool:
        return await self.conversation_coordinator.run_next(kinds=kinds)

    async def _image_context(self, request, rows, *, admission_check):
        return await self.media_context_coordinator._image_context(request, rows, admission_check=admission_check)

    async def _media_context(self, request, rows, source, *, admission_check, review_source=None):
        return await self.media_context_coordinator._media_context(request, rows, source, admission_check=admission_check, review_source=review_source)

    def _bilibili_shares_for_message(self, message):
        return self.media_context_coordinator._bilibili_shares_for_message(message)

    def _wait_for_selected_video(self, job, source, selected, deadline):
        return self.media_context_coordinator._wait_for_selected_video(job, source, selected, deadline)

    @staticmethod
    @staticmethod
    def _video_context_current(conn, scope, anchor):
        return MediaContextCoordinator._video_context_current(conn, scope, anchor)

    def _video_return_is_current(self, job, source):
        return self.media_context_coordinator._video_return_is_current(job, source)

    def _resume_bilibili_conversation(self, task_id, evidence_id):
        return self.media_context_coordinator._resume_bilibili_conversation(task_id, evidence_id)

    async def _run_conversation_rounds(self, *args, **kwargs):
        return await self.conversation_coordinator._run_conversation_rounds(*args, **kwargs)

    async def resolve_bilibili_review_segment(self, review_row, segment, *, admission_check):
        return await self.media_context_coordinator.resolve_bilibili_review_segment(review_row, segment, admission_check=admission_check)

    def _bilibili_review_keys(self, scope, source_row) -> set[str] | None:
        return self.media_context_coordinator._bilibili_review_keys(scope, source_row)

    def _filter_reviews_for_message(self, scope: str, reviews: list[dict], *, source_row):
        return self.media_context_coordinator._filter_reviews_for_message(scope, reviews, source_row=source_row)

    def _attach_media_reviews_tool(self, request, scope_reviews):
        return self.media_context_coordinator._attach_media_reviews_tool(request, scope_reviews)

    async def _handle_media_review_tool(self, *args, **kwargs):
        return await self.media_context_coordinator._handle_media_review_tool(*args, **kwargs)

    def current_persona(self):
        if self.persona_loader is not None:
            return self.persona_loader()
        from types import SimpleNamespace

        return SimpleNamespace(
            text=self.persona_text,
            version=self.persona_version,
            source_id=self.persona_source_id,
        )

    def _short_history(self, source, *, include_reflections=False, persona=None):
        return self.conversation_coordinator._short_history(source, include_reflections=include_reflections, persona=persona)

    async def send_next(self) -> dict | None:
        """Send one registered segment with a final fenced submission check.

        Returns:
            Receipt state, or None when no send can be made.
        """
        self.require_ready()
        if self.transport is None:
            raise StoreError("CAPABILITY_UNAVAILABLE")
        if (
            self.release_profile is not None
            and self.release_profile.version
            in ("mvp0-plugin-v1", "mvp0-plugin-m2-v1", "mvp0-plugin-m3-v1")
            and getattr(self.transport, "blocked", False)
        ):
            return None
        if (
            self.release_profile is not None
            and self._send_attempt_count() >= self.release_profile.max_send_attempts
        ):
            return None
        speech_ids = None
        if self.release_profile is not None:
            shares = self.repository.connection.execute(
                "SELECT n.speech_id FROM yy_social_shares n JOIN yy_outbox o ON o.payload_ref=n.speech_id "
                "WHERE o.state='prepared'",
            )
            help_speeches = (
                self.repository.connection.execute(
                    "SELECT h.speech_id FROM yy_interest_help_requests h JOIN yy_outbox o ON o.payload_ref=h.speech_id "
                    "WHERE h.speech_id IS NOT NULL AND o.state='prepared'"
                )
                if has_interest_stage_b_tables(self.repository.connection)
                else ()
            )
            verify_speeches = (
                self.repository.connection.execute(
                    "SELECT v.speech_id FROM yy_person_verification_outreach v JOIN yy_outbox o "
                    "ON o.payload_ref=v.speech_id AND o.kind='speech' "
                    "WHERE v.speech_id IS NOT NULL AND o.state='prepared'"
                )
                if self._has_table(
                    self.repository.connection, "yy_person_verification_outreach"
                )
                else ()
            )
            speech_ids = (
                self.release_speeches
                .union(row[0] for row in shares)
                .union(row[0] for row in help_speeches)
                .union(row[0] for row in verify_speeches)
            )
            if self.channel_handoff is not None:
                speech_ids.update(row[0] for row in self.repository.connection.execute(
                    "SELECT h.speech_id FROM yy_channel_handoffs h JOIN yy_outbox o "
                    "ON o.payload_ref=h.speech_id AND o.kind='speech' WHERE o.state='prepared'"
                ))
        candidate = self.delivery.next_scope(speech_ids=speech_ids)
        if candidate is None:
            if (
                self.release_profile is not None
                and self.release_profile.multi_segment_delivery_enabled
                and self.release_speeches
            ):
                for sid in list(self.release_speeches):
                    if not self.delivery.has_remaining_prepared_segments(sid):
                        self.release_speeches.discard(sid)
                        srow = self.repository.connection.execute(
                            "SELECT scope FROM yy_speeches WHERE id=?", (sid,)
                        ).fetchone()
                        if srow is not None:
                            self._release_speech_event(sid, srow[0])
            return None
        independent_share = self.repository.connection.execute(
            "SELECT 1 FROM yy_social_shares WHERE speech_id=?",
            (candidate["speech_id"],),
        ).fetchone()
        interest_help_candidate = (
            self.repository.connection.execute(
                "SELECT h.id FROM yy_interest_help_requests h JOIN yy_desires d ON d.id=h.desire_id "
                "WHERE h.speech_id=? AND d.source_invalidated=0",
                (candidate["speech_id"],),
            ).fetchone()
            if has_interest_stage_b_tables(self.repository.connection)
            else None
        )
        person_verify_candidate = (
            self.repository.connection.execute(
                "SELECT id FROM yy_person_verification_outreach WHERE speech_id=?",
                (candidate["speech_id"],),
            ).fetchone()
            if self._has_table(
                self.repository.connection, "yy_person_verification_outreach"
            )
            else None
        )
        candidate_handoff = self.channel_handoff and self.channel_handoff.target_kind(candidate["speech_id"])
        if (
            self.release_profile is not None
            and not candidate_handoff
            and not independent_share
            and not (
                person_verify_candidate is not None
                and candidate["purpose"] == "proactive"
                and self.release_profile.allows_scope(candidate["scope"])
            )
            and not (
                interest_help_candidate is not None
                and candidate["purpose"] == "proactive"
                and self.release_profile.allows_interest_help(candidate["scope"])
            )
            and (
                not self.release_profile.allows_scope(candidate["scope"])
                or (
                    candidate["purpose"] != "direct"
                    and not (
                        candidate["purpose"] == "proactive"
                        and self.release_profile.allows_proactive(candidate["scope"])
                    )
                    and not (
                        candidate["purpose"] == "service_notification"
                        and (
                            self.release_profile.m5_enabled
                            or self.release_profile.m6_enabled
                        )
                    )
                )
            )
        ):
            raise StoreError("MVP0_SEND_DISABLED")
        try:
            lease = self.scheduler.acquire(
                "conversation:" + candidate["scope"],
                "send:" + str(uuid4()),
                ttl_ms=30000,
                priority=10 if candidate["purpose"] == "direct" else 50,
            )
        except StoreError as error:
            if error.code == "RESOURCE_BUSY":
                return None
            raise
        self.sending.add(asyncio.current_task())
        claim = None
        try:
            claim = self.delivery.claim(
                self.owner,
                scope=candidate["scope"],
                speech_ids=speech_ids,
            )
            if claim is None:
                if (
                    self.release_profile is not None
                    and self.release_profile.multi_segment_delivery_enabled
                    and not self.delivery.has_remaining_prepared_segments(
                        candidate["speech_id"]
                    )
                ):
                    self.release_speeches.discard(candidate["speech_id"])
                    self._release_speech_event(
                        candidate["speech_id"], candidate["scope"]
                    )
                return None
            share = self.repository.connection.execute(
                "SELECT * FROM yy_social_shares WHERE speech_id=?",
                (claim["speech_id"],),
            ).fetchone()
            claim_help = (
                self.repository.connection.execute(
                    "SELECT * FROM yy_interest_help_requests WHERE speech_id=?",
                    (claim["speech_id"],),
                ).fetchone()
                if claim["purpose"] == "proactive"
                and has_interest_stage_b_tables(self.repository.connection)
                else None
            )
            claim_verify = (
                self.repository.connection.execute(
                    "SELECT * FROM yy_person_verification_outreach WHERE speech_id=?",
                    (claim["speech_id"],),
                ).fetchone()
                if claim["purpose"] == "proactive"
                and self._has_table(
                    self.repository.connection, "yy_person_verification_outreach"
                )
                else None
            )
            handoff = self.channel_handoff and self.channel_handoff.target_kind(claim["speech_id"])
            if handoff:
                claim["channel_handoff"] = handoff
            if share:
                claim["social_share"] = True
            elif claim_verify:
                claim["person_verification"] = True
                if (
                    self.release_profile is not None
                    and not self.release_profile.allows_scope(claim["scope"])
                ):
                    raise StoreError("MVP0_SEND_DISABLED")
            elif claim_help:
                claim["interest_help"] = True
                if (
                    self.release_profile is not None
                    and not self.release_profile.allows_interest_help(claim["scope"])
                ):
                    raise StoreError("MVP0_SEND_DISABLED")
            elif self.release_profile is not None and (
                not self.release_profile.allows_scope(claim["scope"])
                or (
                    claim["purpose"] == "proactive"
                    and not self.release_profile.allows_proactive(claim["scope"])
                )
                or (
                    claim["purpose"] == "service_notification"
                    and not (
                        self.release_profile.m5_enabled
                        or self.release_profile.m6_enabled
                    )
                )
            ):
                raise StoreError("MVP0_SEND_DISABLED")

            kb_blocked = False
            pre_submit_blocked = False

            def final_check():
                nonlocal kb_blocked, pre_submit_blocked
                self.scheduler.validate(lease)
                try:
                    self.delivery.validate_claim(claim)
                except StoreError as error:
                    if error.code in {"PREFERENCE_STALE", "SELF_EXPERIENCE_STALE"} or (
                        self.release_profile is not None
                        and self.release_profile.multi_segment_delivery_enabled
                    ):
                        pre_submit_blocked = True
                    raise
                if handoff:
                    try:
                        self.channel_handoff.validate_claim(claim)
                    except StoreError:
                        pre_submit_blocked = True
                        raise
                if (
                    has_interest_stage_c_tables(self.repository.connection)
                    and not is_autonomous_interest_enabled(self)
                    and self.repository.connection.execute(
                        "SELECT 1 FROM yy_speech_preferences WHERE speech_id=?",
                        (claim["speech_id"],),
                    ).fetchone()
                ):
                    pre_submit_blocked = True
                    raise StoreError("PREFERENCE_STALE")
                if share:
                    self.social.target(share["target_evidence_id"], claim["scope"])
                    self.life.works.validate_work_delivery(
                        self.repository.connection, claim["speech_id"], claim["scope"]
                    )
                    if (
                        self._send_attempt_count()
                        > self.release_profile.max_send_attempts
                    ):
                        raise StoreError("MVP0_PROBE_SEND_LIMIT")
                    return
                if claim_verify:
                    cand = self.repository.connection.execute(
                        "SELECT * FROM yy_person_link_candidates WHERE id=?",
                        (claim_verify["candidate_id"],),
                    ).fetchone()
                    if (
                        cand is None
                        or cand["status"] != "pending"
                        or int(cand["revision"]) != int(claim_verify["candidate_revision"])
                        or self.persons is None
                        or not self.persons._candidate_valid(
                            self.repository.connection, cand, self.clock()
                        )
                        or (
                            self.release_profile is not None
                            and not self.release_profile.allows_scope(claim["scope"])
                        )
                    ):
                        pre_submit_blocked = True
                        raise StoreError("PERSON_VERIFICATION_STALE")
                    if (
                        self.release_profile is not None
                        and self._send_attempt_count()
                        > self.release_profile.max_send_attempts
                    ):
                        raise StoreError("MVP0_PROBE_SEND_LIMIT")
                    return
                if claim_help:
                    live_help = self.repository.connection.execute(
                        "SELECT h.state,d.source_invalidated FROM yy_interest_help_requests h "
                        "JOIN yy_desires d ON d.id=h.desire_id WHERE h.id=?",
                        (claim_help["id"],),
                    ).fetchone()
                    if (
                        live_help is None
                        or live_help["source_invalidated"]
                        or live_help["state"] not in ("submitted", "delivered")
                        or (
                            self.release_profile is not None
                            and not self.release_profile.allows_interest_help(
                                claim["scope"]
                            )
                        )
                    ):
                        raise StoreError("INTEREST_HELP_STALE")
                    if (
                        self.release_profile is not None
                        and self._send_attempt_count()
                        > self.release_profile.max_send_attempts
                    ):
                        raise StoreError("MVP0_PROBE_SEND_LIMIT")
                    return
                dependency = self.repository.connection.execute(
                    "SELECT scope,token FROM yy_speech_kb_dependencies WHERE speech_id=?",
                    (claim["speech_id"],),
                ).fetchone()
                legacy = self.repository.connection.execute(
                    "SELECT r.request_json,r.status,EXISTS(SELECT 1 FROM yy_model_calls c WHERE c.root_task_id=j.id) AS modeled FROM yy_speeches s JOIN yy_jobs j ON j.scope=s.scope AND j.dedup_key=s.cause_id LEFT JOIN yy_run_requests r ON r.job_id=j.id WHERE s.id=?",
                    (claim["speech_id"],),
                ).fetchone()
                try:
                    identity = self.repository.connection.execute(
                        "SELECT * FROM yy_m3x_speech_identity WHERE speech_id=?",
                        (claim["speech_id"],),
                    ).fetchone()
                    channel = self.repository.connection.execute(
                        "SELECT * FROM yy_m3x_scopes WHERE scope=?", (claim["scope"],)
                    ).fetchone()
                    if (
                        self.release_profile is not None
                        and claim["purpose"] == "service_notification"
                        and not channel
                    ):
                        raise StoreError("M3X_CHANNEL_UNAVAILABLE")
                    if channel and claim["purpose"] == "service_notification":
                        if (
                            not self.release_profile
                            or not self.release_profile.allows_scope(claim["scope"])
                        ):
                            raise StoreError("MVP0_SEND_DISABLED")
                        native = self.repository.connection.execute(
                            "SELECT enabled FROM yy_m3x_native_scopes WHERE scope=?",
                            (claim["scope"],),
                        ).fetchone()
                        if not native or not native[0]:
                            raise StoreError("M3X_CHANNEL_UNAVAILABLE")
                        task_notice = self.repository.connection.execute(
                            "SELECT 1 FROM yy_user_task_delivery WHERE speech_id=? AND scope=?",
                            (claim["speech_id"], claim["scope"]),
                        ).fetchone()
                        if task_notice:
                            if not self.release_profile.m6_enabled or self.m6 is None:
                                raise StoreError("MVP0_SEND_DISABLED")
                            self.m6.validate_notice(claim["speech_id"], claim["scope"])
                        else:
                            if not self.release_profile.m5_enabled:
                                raise StoreError("MVP0_SEND_DISABLED")
                            self.reminders.validate_notice(
                                claim["speech_id"], claim["scope"]
                            )
                    elif handoff:
                        pass  # Validated against the observed target and original receipt above.
                    elif channel:
                        origin = self.repository.connection.execute(
                            "SELECT r.* FROM yy_speeches s JOIN yy_jobs j ON j.dedup_key=s.cause_id AND j.scope=s.scope JOIN yy_m3x_routes r ON r.evidence_id=j.payload_ref WHERE s.id=?",
                            (claim["speech_id"],),
                        ).fetchone()
                        if (
                            identity is None
                            or self.persons is None
                            or identity["scope"] != claim["scope"]
                            or origin is None
                            or origin["account_id"] != identity["account_id"]
                            or not self._m3x_channel_valid(
                                channel,
                                origin,
                                proactive=claim["purpose"] == "proactive",
                                require_event=self.channel_handoff is None,
                            )
                        ):
                            raise StoreError("M3X_CHANNEL_UNAVAILABLE")
                        self.persons.validate(
                            identity["account_id"],
                            identity["revision"],
                            identity["person_id"],
                        )
                    elif identity is not None:
                        raise StoreError("M3X_CHANNEL_UNAVAILABLE")
                    if claim["purpose"] == "direct" and self.m6 is not None:
                        self.m6.validate_query_result(
                            claim["speech_id"], claim["scope"]
                        )
                    if dependency:
                        if (
                            dependency["scope"] != claim["scope"]
                            or self.fixed_kb is None
                        ):
                            raise StoreError("KB_NOT_ACTIVE")
                        self.fixed_kb.validate_token(dependency["token"])
                    elif legacy:
                        if legacy["modeled"] and (
                            legacy["status"] != "active" or not legacy["request_json"]
                        ):
                            raise StoreError("KB_DEPENDENCY_MISSING")
                        if legacy["request_json"]:
                            old_request = ModelRequest.model_validate_json(
                                legacy["request_json"]
                            )
                            if old_request.packet.kb_revision.startswith("fixed:"):
                                raise StoreError("KB_DEPENDENCY_MISSING")
                    if self._strict_audience_active():
                        self.life.works.validate_work_delivery(
                            self.repository.connection,
                            claim["speech_id"],
                            claim["scope"],
                        )
                except Exception as error:
                    kb_blocked = True
                    raise StoreError("KB_SPEECH_REVOKED") from error
                if (
                    self.release_profile is not None
                    and self._send_attempt_count()
                    > self.release_profile.max_send_attempts
                ):
                    raise StoreError("MVP0_PROBE_SEND_LIMIT")

            try:
                final_check()
                response = await asyncio.wait_for(
                    self.transport.send(claim, final_check), timeout=20
                )
            except asyncio.CancelledError:
                if (
                    hasattr(self.transport, "mark_failure")
                    and not self.transport.blocked
                ):
                    self.transport.mark_failure("SEND_UNKNOWN")
                await self.delivery.record_receipt(
                    Receipt(
                        command_id="send-cancelled:" + claim["attempt_id"],
                        attempt_id=claim["attempt_id"],
                        scope=claim["scope"],
                        kind="unknown",
                        occurred_at=self.clock(),
                    )
                )
                raise
            except Exception as error:
                if kb_blocked or pre_submit_blocked or (
                    share
                    and isinstance(error, StoreError)
                    and error.code
                    in {
                        "SOCIAL_TARGET_UNAVAILABLE",
                        "SOCIAL_TARGET_REJECTED",
                        "SOCIAL_STALE",
                        "WORK_PUBLICATION_REVOKED",
                        "STALE_CONTEXT",
                        "STALE_EXECUTOR",
                        "MVP0_PROBE_SEND_LIMIT",
                    }
                ) or (
                    claim_help
                    and isinstance(error, StoreError)
                    and error.code
                    in {
                        "INTEREST_HELP_ACTIVE_UNAVAILABLE",
                        "INTEREST_HELP_REJECTED",
                        "INTEREST_HELP_STALE",
                        "STALE_CONTEXT",
                        "STALE_EXECUTOR",
                        "MVP0_PROBE_SEND_LIMIT",
                    }
                ) or (
                    claim_verify
                    and isinstance(error, StoreError)
                    and error.code
                    in {
                        "PERSON_VERIFICATION_STALE",
                        "MVP0_SEND_DISABLED",
                        "STALE_CONTEXT",
                        "STALE_EXECUTOR",
                        "MVP0_PROBE_SEND_LIMIT",
                    }
                ):
                    if share:
                        with self.repository.transaction() as conn:
                            conn.execute(
                                "INSERT INTO yy_audit VALUES(?,?,?,?,?,?,?,?,?,?)",
                                (
                                    str(uuid4()),
                                    "send-revoked:" + claim["attempt_id"],
                                    "speech",
                                    claim["speech_id"],
                                    "queued",
                                    "failed",
                                    error.code,
                                    "core",
                                    self.clock(),
                                    "",
                                ),
                            )
                    return await self.delivery.record_receipt(
                        Receipt(
                            command_id="send-revoked:" + claim["attempt_id"],
                            attempt_id=claim["attempt_id"],
                            scope=claim["scope"],
                            kind="not_applied",
                            occurred_at=self.clock(),
                        )
                    )
                if self.delivery.proactive_breaker_enabled and claim.get("purpose") == "proactive":
                    rej_reason = classify_proactive_rejection(error)
                    if rej_reason:
                        self.delivery.record_proactive_outcome(
                            claim["scope"], succeeded=False, reason=rej_reason
                        )
                response = None
            if (
                response is not True
                and not isinstance(response, Receipt)
                and hasattr(self.transport, "mark_failure")
                and not self.transport.blocked
            ):
                self.transport.mark_failure("SEND_UNKNOWN")
            if isinstance(response, Receipt):
                receipt = response
            else:
                # Context.send_message(True) proves at most submission, never delivery.
                receipt = Receipt(
                    command_id="send-result:" + claim["attempt_id"],
                    attempt_id=claim["attempt_id"],
                    scope=claim["scope"],
                    kind="submitted" if response is True else "unknown",
                    occurred_at=self.clock(),
                )
            outcome = await self.delivery.record_receipt(receipt)
            if receipt.kind == "not_applied" and not claim.get("person_verification"):
                self.handoff_coordinator.offer(claim)
            if outcome["state"] in ("submitted", "confirmed"):
                self.social.record_conversation_submission(claim["speech_id"], claim["scope"])
            if (
                self.release_profile is not None
                and self.release_profile.typing_simulation_enabled
                and outcome["state"] in ("submitted", "confirmed")
            ):
                next_seg = self.repository.connection.execute(
                    "SELECT o.segment_no, g.text FROM yy_outbox o "
                    "JOIN yy_speech_segments g ON g.speech_id=o.payload_ref AND g.segment_no=o.segment_no "
                    "WHERE o.kind='speech' AND o.payload_ref=? AND o.segment_no=? AND o.state='prepared'",
                    (claim["speech_id"], claim["segment_no"] + 1),
                ).fetchone()
                if next_seg is not None:
                    delay_ms = compute_typing_delay_ms(
                        next_seg["text"],
                        max_ms=self.release_profile.typing_delay_max_ms,
                    )
                    if delay_ms > 0:
                        self.delivery.schedule_next_segment_delay(
                            claim["speech_id"], next_seg["segment_no"], delay_ms
                        )
                        if self._has_table(
                            self.repository.connection, "yy_speech_expression"
                        ):
                            with self.repository.transaction() as conn:
                                conn.execute(
                                    "UPDATE yy_speech_expression SET typing_delay_ms=typing_delay_ms+?,updated_at=? WHERE speech_id=?",
                                    (delay_ms, self.clock(), claim["speech_id"]),
                                )
            if self.release_profile and self.release_profile.m5_enabled:
                self.reminders.sync()
            return outcome
        finally:
            self.sending.discard(asyncio.current_task())
            self.scheduler.release(lease)
            if self.release_profile is not None and claim:
                if (
                    not self.release_profile.multi_segment_delivery_enabled
                    or not self.delivery.has_remaining_prepared_segments(
                        claim["speech_id"]
                    )
                ):
                    self.release_speeches.discard(claim["speech_id"])
                    if self.release_profile.multi_segment_delivery_enabled:
                        self._release_speech_event(claim["speech_id"], claim["scope"])

    def schedule_maintenance(self) -> dict | None:
        return self.maintenance_coordinator.schedule_maintenance()

    def recover_failed_maintenance(self, *args, **kwargs) -> dict:
        return self.maintenance_coordinator.recover_failed_maintenance(*args, **kwargs)

    def _recover_maintenance_receipts(self) -> int:
        return self.maintenance_coordinator._recover_maintenance_receipts()

    async def run_maintenance_next(self) -> bool:
        return await self.maintenance_coordinator.run_maintenance_next()

    def _maybe_schedule_rolling_summary(self, scope: str, packet) -> None:
        return self.maintenance_coordinator._maybe_schedule_rolling_summary(scope, packet)

    def schedule_rolling_summary(self, scope: str) -> str | None:
        return self.maintenance_coordinator.schedule_rolling_summary(scope)

    async def run_rolling_summary_next(self) -> bool:
        return await self.maintenance_coordinator.run_rolling_summary_next()

    async def _execution_pump(self) -> None:
        """Run explicitly bound read work without occupying conversation pumps."""
        while self.state == "ready":
            try:
                await self.run_execution_next()
            except asyncio.CancelledError:
                raise
            except (StoreError, sqlite3.Error, ValueError, TimeoutError):
                self.require_ready()
            await asyncio.sleep(5)

    async def run_execution_next(self) -> bool:
        """Advance one due read task, keeping status queries alive after revocation.

        Returns:
            Whether explicitly bound work was processed. Unknown executors stay inert.
        """
        self.require_ready()
        if self.release_profile is not None and (
            not self.release_profile.m6_enabled or self.m6 is None
        ):
            return False
        if not self.execution.bindings:
            return False
        conn = self.repository.connection
        rows = conn.execute(
            "SELECT t.*,s.capability_id,c.next_poll_at FROM yy_tasks t JOIN yy_task_steps s ON s.task_id=t.id AND s.step_no=0 LEFT JOIN yy_task_controls c ON c.task_id=t.id WHERE t.state IN ('ready','running','uncertain','blocked_external','cancelling') ORDER BY CASE WHEN t.state='ready' THEN 1 ELSE 0 END,t.priority,t.deadline_at,t.id"
        ).fetchall()
        for task in rows:
            if self.release_profile is not None and (
                task["origin"] != "user_request"
                or task["capability_id"] != self.m6.capability
                or not self.release_profile.allows_scope(task["scope"])
            ):
                continue
            if task["capability_id"] not in self.execution.bindings:
                continue
            if self.release_profile is not None and task["state"] == "uncertain":
                # Local in-memory results cannot be recovered after a crash.
                continue
            if task["state"] == "ready":
                if (
                    task["next_poll_at"] is not None
                    and task["next_poll_at"] > self.clock()
                ):
                    continue
                if task["deadline_at"] <= self.clock():
                    self.tasks.recover()
                    if self.release_profile is not None:
                        self.m6.publish(task["id"])
                    return True
                try:
                    await self.submit_task(task["id"])
                    if self.release_profile is not None:
                        await self.poll_task(task["id"])
                        self.m6.publish(task["id"])
                except (StoreError, TimeoutError) as error:
                    with self.repository.transaction() as transaction:
                        transaction.execute(
                            "INSERT INTO yy_task_controls(task_id,next_poll_at) VALUES(?,?) ON CONFLICT(task_id) DO UPDATE SET next_poll_at=excluded.next_poll_at",
                            (task["id"], self.clock() + 30000),
                        )
                        if (
                            self.release_profile is not None
                            and isinstance(error, StoreError)
                            and error.code
                            in (
                                "ACCOUNT_UNVERIFIED",
                                "ACCOUNT_BINDING_CHANGED",
                                "BILIBILI_CREDENTIAL_UNAVAILABLE",
                            )
                        ):
                            transaction.execute(
                                "UPDATE yy_tasks SET state='failed',revision=revision+1,updated_at=? WHERE id=? AND state='uncertain'",
                                (self.clock(), task["id"]),
                            )
                    if self.release_profile is not None:
                        self.m6.publish(task["id"])
                    continue
                return True
            if not task["remote_run_id"]:
                continue
            if (
                task["next_poll_at"] is not None
                and task["next_poll_at"] > self.clock()
                and not (
                    task["deadline_at"] <= self.clock()
                    and task["cancel_requested_at"] is None
                )
            ):
                continue
            with self.repository.transaction() as transaction:
                transaction.execute(
                    "UPDATE yy_task_controls SET next_poll_at=? WHERE task_id=?",
                    (self.clock() + 30000, task["id"]),
                )
            if (
                task["deadline_at"] <= self.clock()
                and task["cancel_requested_at"] is None
            ):
                await self.cancel_task(task["id"])
                return True
            await self.poll_task(task["id"])
            return True
        return False

    async def cancel_task(self, task_id) -> dict:
        """Own cancellation requests; requested is distinct from acknowledged.

        Args:
            task_id: Exact persisted task.

        Returns:
            Verified control status without discarding unresolved execution.
        """
        self.require_ready()
        self.executing.add(asyncio.current_task())
        try:
            return await self.execution.cancel(task_id)
        finally:
            self.executing.discard(asyncio.current_task())

    async def submit_task(self, task_id) -> dict:
        """Own task submission under the runtime cancellation lifecycle.

        Args:
            task_id: Explicit persisted task with a host-bound read executor.

        Returns:
            Accepted run metadata, never a completed obligation.
        """
        self.require_ready()
        if self.release_profile is not None:
            task = self.repository.connection.execute(
                "SELECT t.origin,t.scope,s.capability_id FROM yy_tasks t JOIN yy_task_steps s ON s.task_id=t.id AND s.step_no=0 WHERE t.id=?",
                (task_id,),
            ).fetchone()
            if (
                not self.release_profile.m6_enabled
                or self.m6 is None
                or task is None
                or task["origin"] != "user_request"
                or task["capability_id"] != self.m6.capability
                or not self.release_profile.allows_scope(task["scope"])
            ):
                raise StoreError("MVP0_CAPABILITY_DISABLED")
        self.executing.add(asyncio.current_task())
        try:
            return await self.execution.submit(task_id)
        finally:
            self.executing.discard(asyncio.current_task())

    async def poll_task(self, task_id) -> dict:
        """Own one read-only reconciliation within runtime shutdown.

        Args:
            task_id: Accepted remote task, including one whose grant was revoked.

        Returns:
            Last atomically committed status and event cursor.
        """
        self.require_ready()
        self.executing.add(asyncio.current_task())
        try:
            return await self.execution.poll(task_id)
        finally:
            self.executing.discard(asyncio.current_task())

    async def close(self) -> None:
        """Cancel owned work, close access and retain every unresolved ledger row."""
        if self.state == "closed":
            return
        owned = (
            {task for task, _ in self.active.values()}
            | self.sending
            | self.maintaining
            | self.executing
        )
        if self.background:
            owned.add(self.background)
        if self._db_health_task is not None:
            owned.add(self._db_health_task)
        self.db_health_checker.cancel(self.repository.path)
        owned.discard(asyncio.current_task())
        for task in owned:
            if task is not asyncio.current_task():
                task.cancel()
        await asyncio.gather(*owned, return_exceptions=True)
        if self.event_registry is not None:
            self.event_registry.events.clear()
        self.state = "stopping"
        if self.background:
            self.background.cancel()
            await asyncio.gather(self.background, return_exceptions=True)
        if self.ownership is not None:
            release_ownership(self.ownership)
            self.ownership = None
        self.state = "closed"
        self.db_health_checker.cancel(self.repository.path)
        self.repository.close()
