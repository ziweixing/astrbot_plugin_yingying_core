"""Strict application contracts independent of AstrBot and model output."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Literal
from urllib.parse import quote, unquote

from pydantic import BaseModel, ConfigDict, Field, StrictInt, StrictStr, model_validator


@dataclass(frozen=True)
class ScopeKey:
    """Represent a trusted adapter's complete conversation identity.

    Args:
        platform_instance: Configured adapter instance, not a display name.
        bot_account: Actual receiving bot account.
        conversation_type: Adapter's conversation type.
        conversation_id: External ID kept as a string.
    """

    platform_instance: str
    bot_account: str
    conversation_type: str
    conversation_id: str

    def __post_init__(self):
        for part in (
            self.platform_instance,
            self.bot_account,
            self.conversation_type,
            self.conversation_id,
        ):
            if not isinstance(part, str) or not part.strip() or len(part) > 256:
                raise ValueError("INVALID_SCOPE")

    def __str__(self) -> str:
        return "/".join(
            quote(part, safe="")
            for part in (
                self.platform_instance,
                self.bot_account,
                self.conversation_type,
                self.conversation_id,
            )
        )

    @classmethod
    def parse(cls, value: str) -> ScopeKey:
        """Validate canonical four-part scope encoding.

        Args:
            value: Serialized adapter-supplied scope.

        Returns:
            Validated scope.

        Raises:
            ValueError: Scope is missing, internal, or noncanonical.
        """
        parts = value.split("/")
        if len(parts) != 4:
            raise ValueError("INVALID_SCOPE")
        result = cls(*(unquote(part) for part in parts))
        if str(result) != value:
            raise ValueError("NONCANONICAL_SCOPE")
        return result


class StrictContract(BaseModel):
    """Reject extra fields and disable assignment after validation."""

    model_config = ConfigDict(extra="forbid", frozen=True, strict=True)


class Actor(StrictContract):
    """Adapter-resolved author; nickname never participates in identity."""

    platform_instance: StrictStr = Field(min_length=1, max_length=256)
    account_id: StrictStr = Field(min_length=1, max_length=256)
    kind: Literal["member", "bot", "service", "unknown"]

    @property
    def key(self) -> str:
        return "/".join(
            quote(part, safe="")
            for part in (
                self.platform_instance,
                self.account_id,
            )
        )


class RecipientRef(StrictContract):
    """Identify a promise audience without inferring members from display names."""

    kind: Literal["person", "group"]
    id: StrictStr = Field(min_length=1, max_length=3072)
    scope: StrictStr = Field(min_length=1, max_length=3072)

    @model_validator(mode="after")
    def canonical_identity(self):
        """Validate audience encoding; repository registration authenticates identity.

        Returns:
            This canonical audience.
        """
        scope = ScopeKey.parse(self.scope)
        if self.kind == "group":
            if self.id != self.scope or scope.conversation_type != "group":
                raise ValueError("INVALID_GROUP_RECIPIENT")
        else:
            parts = self.id.split("/")
            if len(parts) != 2:
                raise ValueError("INVALID_PERSON_RECIPIENT")
            actor = Actor(
                platform_instance=unquote(parts[0]),
                account_id=unquote(parts[1]),
                kind="member",
            )
            if (
                actor.key != self.id
                or actor.platform_instance != scope.platform_instance
            ):
                raise ValueError("INVALID_PERSON_RECIPIENT")
        return self


class QuotedSource(StrictContract):
    """Keep the quoted author separate from the forwarding actor."""

    actor: Actor
    external_message_id: StrictStr | None = Field(default=None, max_length=512)
    payload_ref: StrictStr = Field(min_length=1, max_length=512)


class InputEvent(StrictContract):
    """Validated input constructed exclusively by a trusted adapter.

    Payloads are opaque references to protected evidence storage. This contract
    cannot authenticate an adapter by itself; runtime binding is still required.
    """

    command_id: StrictStr = Field(min_length=1, max_length=128)
    expected_revision: Literal[0] = 0
    scope: StrictStr = Field(max_length=3072)
    actor: Actor
    kind: Literal["message", "service_notification", "tool_result"]
    occurred_at: StrictInt = Field(ge=0)
    payload_ref: StrictStr = Field(min_length=1, max_length=512)
    digest: StrictStr = Field(pattern=r"^[0-9a-f]{64}$")
    external_message_id: StrictStr | None = Field(
        default=None, min_length=1, max_length=512
    )
    adapter_event_id: StrictStr | None = Field(
        default=None, min_length=1, max_length=512
    )
    quoted_sources: tuple[QuotedSource, ...] = Field(default=(), max_length=16)

    @model_validator(mode="after")
    def validate_identity(self) -> InputEvent:
        """Check scope ownership and availability of an adapter dedup key.

        Returns:
            This validated input.

        Raises:
            ValueError: Author instance or stable event identity is invalid.
        """
        scope = ScopeKey.parse(self.scope)
        if type(self.expected_revision) is not int:
            raise ValueError("INVALID_REVISION")
        if self.actor.platform_instance != scope.platform_instance:
            raise ValueError("ACTOR_INSTANCE_MISMATCH")
        if not self.external_message_id and not self.adapter_event_id:
            raise ValueError("STABLE_EVENT_ID_REQUIRED")
        return self


class IngestResult(StrictContract):
    evidence_id: StrictStr
    revision: StrictInt
    job_id: StrictStr
    duplicate: bool


class EvidenceRef(StrictContract):
    """Pin a source revision to prevent stale evidence entering a paid request."""

    id: StrictStr = Field(min_length=1, max_length=128)
    revision: StrictInt = Field(ge=1)


class SharedMemoryRef(StrictContract):
    """Pin an approved claim and the verified recipient binding."""

    claim_id: StrictStr
    claim_revision: StrictInt = Field(ge=1)
    audience_revision: StrictInt = Field(ge=1)
    target_evidence_id: StrictStr
    target_account_id: StrictStr
    target_account_revision: StrictInt = Field(ge=1)
    person_id: StrictStr | None


class ContextPacket(StrictContract):
    """Carry application-resolved identity and the complete authorized context."""

    scope: StrictStr = Field(min_length=1, max_length=3072)
    actor_id: StrictStr = Field(min_length=1, max_length=1024)
    persona_version: StrictStr = Field(min_length=1, max_length=256)
    state_revision: StrictInt = Field(ge=0)
    kb_revision: StrictStr = Field(min_length=1, max_length=256)
    evidence_refs: tuple[EvidenceRef, ...] = Field(default=(), max_length=256)
    shared_memory: tuple[SharedMemoryRef, ...] | None = Field(
        default=None, exclude_if=lambda value: value is None
    )
    reflection_refs: tuple[EvidenceRef, ...] | None = Field(
        default=None, exclude_if=lambda value: value is None
    )
    history_reflection_refs: tuple[EvidenceRef, ...] | None = Field(
        default=None, exclude_if=lambda value: value is None
    )
    preference_refs: tuple[EvidenceRef, ...] | None = Field(
        default=None, exclude_if=lambda value: value is None
    )
    self_experience_refs: tuple[EvidenceRef, ...] | None = Field(
        default=None, exclude_if=lambda value: value is None
    )
    observation_image_ids: tuple[StrictStr, ...] | None = Field(
        default=None, exclude_if=lambda value: value is None
    )
    retrieved_image_ids: tuple[StrictStr, ...] | None = Field(
        default=None, exclude_if=lambda value: value is None
    )
    observation_media_ids: tuple[StrictStr, ...] | None = Field(
        default=None, exclude_if=lambda value: value is None
    )
    prompt_scene: Literal["group", "private", "long_answer", "proactive_share"] | None = Field(
        default=None, exclude_if=lambda value: value is None
    )
    prompt_template_version: StrictStr | None = Field(
        default=None, max_length=128, exclude_if=lambda value: value is None
    )
    prompt_fallback_error: StrictStr | None = Field(
        default=None, max_length=128, exclude_if=lambda value: value is None
    )
    messages: tuple[dict, ...] = Field(min_length=1, max_length=256)
    tools: tuple[dict, ...] = Field(default=(), max_length=128)
    token_estimate: StrictInt = Field(ge=0)
    token_breakdown: dict[str, StrictInt] = Field(default_factory=dict)

    @model_validator(mode="after")
    def validate_scope(self) -> ContextPacket:
        """Reject malformed external scope and duplicate source references.

        Returns:
            Validated packet.

        Raises:
            ValueError: Scope or evidence identity is malformed.
        """
        if self.scope != "internal/yingying":
            ScopeKey.parse(self.scope)
        if len({ref.id for ref in self.evidence_refs}) != len(self.evidence_refs):
            raise ValueError("DUPLICATE_EVIDENCE")
        return self


class ModelParameters(StrictContract):
    """Explicit deployment-selected parameters, not model-generated overrides."""

    thinking: Literal["disabled", "enabled"] | None = None
    reasoning_effort: Literal["none", "low", "medium", "high"] | None = None
    temperature: float | None = Field(default=None, ge=0, le=2)
    top_p: float | None = Field(default=None, ge=0, le=1)


class ModelRequest(StrictContract):
    """Describe one logical call; provider and profile are always explicit."""

    command_id: StrictStr = Field(min_length=1, max_length=128)
    expected_revision: StrictInt = Field(default=0, ge=0, le=0)
    purpose: Literal["gate", "chat", "consolidate", "reflect", "explore", "deliberate"]
    profile: StrictStr = Field(min_length=1, max_length=128)
    provider_id: StrictStr = Field(min_length=1, max_length=256)
    model: StrictStr = Field(min_length=1, max_length=256)
    packet: ContextPacket
    output_cap: StrictInt | None = Field(gt=0)
    deadline: StrictInt = Field(ge=0)
    root_task: StrictStr = Field(min_length=1, max_length=128)
    parameters: ModelParameters = Field(default_factory=ModelParameters)
    streaming: bool = False


class ToolCall(StrictContract):
    """Return a tool proposal without executing any function."""

    id: StrictStr = Field(min_length=1, max_length=512)
    name: StrictStr = Field(min_length=1, max_length=256)
    arguments: dict
    extra_content: dict = Field(default_factory=dict)


class ModelResult(StrictContract):
    """Contain invocation output and usage across every actual attempt."""

    call_id: StrictStr
    content: StrictStr
    tool_calls: tuple[ToolCall, ...] = Field(default=(), max_length=16)
    usage: dict
    attempt_ids: tuple[StrictStr, ...]
