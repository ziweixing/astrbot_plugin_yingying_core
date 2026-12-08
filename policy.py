"""Intersect explicit grants, verified account bindings and installed capabilities."""

import hashlib
import json
from dataclasses import dataclass
from typing import Literal
from uuid import uuid4

from pydantic import Field, JsonValue, StrictInt, StrictStr, ValidationError

from .contracts import StrictContract
from .store import Repository, StoreError


def action_payload_hash(arguments: dict) -> str:
    """Hash canonical validated arguments; account/target are separately bound.

    Args:
        arguments: Exact strict capability argument object.

    Returns:
        SHA256 digest used by task and approval binding.
    """
    return hashlib.sha256(
        json.dumps(
            arguments,
            sort_keys=True,
            ensure_ascii=False,
            separators=(",", ":"),
            allow_nan=False,
        ).encode()
    ).hexdigest()


class ActionBudget(StrictContract):
    max_tokens: StrictInt = Field(ge=0)
    max_tool_steps: StrictInt = Field(ge=1, le=8)
    max_wall_ms: StrictInt = Field(ge=1, le=300000)


class ActionRequest(StrictContract):
    principal: StrictStr = Field(min_length=1, max_length=128)
    capability_id: StrictStr = Field(min_length=1, max_length=256)
    account_ref: StrictStr = Field(min_length=1, max_length=128)
    target: dict[StrictStr, JsonValue]
    arguments: dict[StrictStr, JsonValue]
    action: StrictStr = Field(min_length=1, max_length=64)
    payload_hash: StrictStr = Field(pattern=r"^[0-9a-f]{64}$")
    grant_id: StrictStr = Field(min_length=1, max_length=128)
    grant_version: StrictInt = Field(ge=1)
    allowed_actions: tuple[StrictStr, ...] = Field(min_length=1, max_length=8)
    budget: ActionBudget


@dataclass(frozen=True)
class Capability:
    """Application-installed handler; unknown executor assurances default false.

    Args:
        id: Exact namespaced capability ID.
        version: Installed protocol version.
        plugin_id: Owning plugin identity, never a bare function name.
        handler_id: Exact handler registered by that plugin.
        action_kind: Read or external write.
        account_types: Verified binding kinds supported by this handler.
        actions: Finite verbs supported by the handler.
        target_schema: Strict target validator.
        argument_schema: Strict argument validator.
        result_schema: Strict result validator.
        side_effect: Explicit external effect category.
        max_duration_ms: Installed absolute execution limit.
        supports_idempotency: Actually verified dispatch deduplication.
        supports_reconcile: Actually verified result lookup.
        supports_cancel: Actually verified cancellation acknowledgement.
        enforces_fence: Unique final-submit gateway enforces executor generations.
        usage_reporting: Actually verified resource accounting.
    """

    id: str
    version: int
    plugin_id: str
    handler_id: str
    action_kind: Literal["read", "write"]
    account_types: tuple[str, ...]
    actions: tuple[str, ...]
    target_schema: type[StrictContract]
    argument_schema: type[StrictContract]
    result_schema: type[StrictContract]
    side_effect: Literal["none", "external_write"]
    max_duration_ms: int
    supports_idempotency: bool = False
    supports_reconcile: bool = False
    supports_cancel: bool = False
    enforces_fence: bool = False
    usage_reporting: bool = False


@dataclass(frozen=True)
class AccountBinding:
    """Trusted adapter snapshot; not an identity supplied by model or page content."""

    account_ref: str
    principal: str
    account_type: str
    external_id: str
    version: int


class Policy:
    """Own versioned grants and pure admission decisions; never submit an action.

    Args:
        repository: Unified state.
        clock: Injected millisecond clock.
        handler_enabled: Trusted exact plugin/handler/version availability checker.
        account_binding: Trusted current account binding reader; absent means deny.
    """

    def __init__(
        self,
        repository,
        clock,
        *,
        handler_enabled=None,
        account_binding=None,
        token_limits_disabled=False,
    ):
        self.repository, self.clock = repository, clock
        self.handler_enabled, self.account_binding = handler_enabled, account_binding
        if type(token_limits_disabled) is not bool:
            raise StoreError("INVALID_INPUT")
        self.token_limits_disabled = token_limits_disabled
        self.capabilities = {}

    def register_capability(self, capability: Capability) -> None:
        """Register an installed strict handler without granting any permissions.

        Args:
            capability: Code-owned description, never parsed from model output.

        Raises:
            StoreError: Descriptor is incomplete, unsafe or replaces an existing ID.
        """
        if (
            not isinstance(capability, Capability)
            or not all(
                (
                    capability.id,
                    capability.plugin_id,
                    capability.handler_id,
                    capability.actions,
                    capability.account_types,
                )
            )
            or type(capability.version) is not int
            or capability.version < 1
            or type(capability.max_duration_ms) is not int
            or not 1 <= capability.max_duration_ms <= 300000
        ):
            raise StoreError("INVALID_CAPABILITY")
        if capability.action_kind not in {
            "read",
            "write",
        } or capability.side_effect != (
            "external_write" if capability.action_kind == "write" else "none"
        ):
            raise StoreError("INVALID_CAPABILITY")
        if not all(
            isinstance(schema, type)
            and issubclass(schema, StrictContract)
            and schema.model_config.get("extra") == "forbid"
            and schema.model_config.get("strict") is True
            for schema in (
                capability.target_schema,
                capability.argument_schema,
                capability.result_schema,
            )
        ):
            raise StoreError("STRICT_SCHEMA_REQUIRED")
        if any(
            type(getattr(capability, name)) is not bool
            for name in (
                "supports_idempotency",
                "supports_reconcile",
                "supports_cancel",
                "enforces_fence",
                "usage_reporting",
            )
        ):
            raise StoreError("INVALID_CAPABILITY")
        if capability.id in self.capabilities:
            raise StoreError("CAPABILITY_ALREADY_REGISTERED")
        self.capabilities[capability.id] = capability

    def issue_grant(
        self,
        *,
        command_id,
        principal,
        capability_id,
        account_ref,
        targets,
        actions,
        budget: ActionBudget,
        expires_at=None,
        mode="autonomous",
    ) -> dict:
        """Persist an explicitly authorized host grant; this API is not a model tool.

        Args:
            command_id: Immutable administrator command.
            principal: Authorized application principal.
            capability_id: Exact registered capability.
            account_ref: Explicit verified account binding reference.
            targets: Finite exact target allowlist, validated by the capability schema.
            actions: Explicit finite verbs.
            budget: Authorized upper bounds, within the existing total budget.
            expires_at: Optional UTC expiry.
            mode: Autonomous within scope, or operation-specific approval required.

        Returns:
            New versioned grant. Registration never itself dispatches a task.
        """
        self.repository.require_ready()
        capability = self.capabilities.get(capability_id)
        if (
            capability is None
            or not isinstance(budget, ActionBudget)
            or mode not in {"autonomous", "approval"}
            or not principal
            or not account_ref
            or not targets
            or len(targets) > 128
            or not actions
            or not set(actions) <= set(capability.actions)
        ):
            raise StoreError("INVALID_GRANT")
        if expires_at is not None and (
            type(expires_at) is not int or expires_at <= self.clock()
        ):
            raise StoreError("INVALID_GRANT")
        # Host may authorize the narrowly defined first-part Bilibili read
        # class; user input can select a BV but never create this grant.
        video_class = {
            "site": "bilibili",
            "resource_type": "video",
            "resource_id": "*",
            "page": 0,
        }
        from .adapters.bilibili_read import VideoTarget

        video_class_allowed = (
            capability_id == "bilibili.subtitle.v1"
            and capability.action_kind == "read"
            and capability.side_effect == "none"
            and capability.actions == ("read",)
            and capability.target_schema is VideoTarget
            and list(actions) == ["read"]
        )
        normalized = [
            target
            if video_class_allowed and target == video_class
            else capability.target_schema.model_validate(target).model_dump(mode="json")
            for target in targets
        ]
        if normalized != list(targets):
            raise StoreError("NONCANONICAL_TARGET")
        binding = (
            self.account_binding(account_ref)
            if self.account_binding is not None
            else None
        )
        if (
            not isinstance(binding, AccountBinding)
            or binding.account_ref != account_ref
            or binding.principal != principal
            or binding.account_type not in capability.account_types
            or not binding.external_id
            or type(binding.version) is not int
            or binding.version < 1
        ):
            raise StoreError("ACCOUNT_UNVERIFIED")

        def apply(conn):
            identity, now = str(uuid4()), self.clock()
            conn.execute(
                "INSERT INTO yy_grants VALUES(?,1,?,?,?,?,?,?,?,?,?,?,?,NULL,?)",
                (
                    identity,
                    now,
                    now,
                    principal,
                    capability_id,
                    account_ref,
                    binding.external_id,
                    binding.version,
                    json.dumps(normalized, sort_keys=True),
                    json.dumps(list(actions)),
                    budget.model_dump_json(),
                    expires_at,
                    mode,
                ),
            )
            conn.execute(
                "INSERT INTO yy_audit VALUES(?,?,?,?,?,?,?,?,?,?)",
                (
                    str(uuid4()),
                    command_id,
                    "grant",
                    identity,
                    None,
                    "active",
                    "EXPLICIT_GRANT",
                    "host",
                    now,
                    "",
                ),
            )
            return {"id": identity, "revision": 1}

        return self.repository.command(
            command_id,
            {
                "principal": principal,
                "capability_id": capability_id,
                "account_ref": account_ref,
                "account_identity": binding.external_id,
                "account_version": binding.version,
                "targets": normalized,
                "actions": list(actions),
                "budget": budget.model_dump(),
                "expires_at": expires_at,
                "mode": mode,
            },
            apply,
        )

    def revoke(self, *, command_id, grant_id, expected_revision) -> dict:
        """Revoke a precise grant version while preserving all submitted ledgers.

        Args:
            command_id: Immutable host command.
            grant_id: Persisted grant ID.
            expected_revision: Version observed by the authorized host.

        Returns:
            Revoked grant version; new submissions must check this version again.
        """
        self.repository.require_ready()
        if type(expected_revision) is not int or expected_revision < 1:
            raise StoreError("INVALID_INPUT")

        def apply(conn):
            revision = Repository.compare_and_swap(
                conn,
                table="yy_grants",
                entity_id=grant_id,
                expected_revision=expected_revision,
                now_ms=self.clock(),
                changes={"revoked_at": self.clock()},
            )
            conn.execute(
                "INSERT INTO yy_audit VALUES(?,?,?,?,?,?,?,?,?,?)",
                (
                    str(uuid4()),
                    command_id,
                    "grant",
                    grant_id,
                    "active",
                    "revoked",
                    "HOST_REVOKED",
                    "host",
                    self.clock(),
                    "",
                ),
            )
            return {"id": grant_id, "revision": revision}

        return self.repository.command(
            command_id,
            {"grant_id": grant_id, "expected_revision": expected_revision},
            apply,
        )

    def authorize(self, request: ActionRequest) -> dict:
        """Intersect all current constraints without caching or performing network I/O.

        Args:
            request: Exact action bound to the current grant and task constraints.

        Returns:
            allow, deny or needs_approval plus a bounded reason and immutable limits.
        """
        self.repository.require_ready()
        decision = {
            "decision": "deny",
            "reason_code": "UNKNOWN_CAPABILITY",
            "grant_id": request.grant_id,
            "grant_version": request.grant_version,
        }
        capability = self.capabilities.get(request.capability_id)
        if capability is None:
            return decision
        reason = None
        try:
            enabled = (
                self.handler_enabled is not None
                and self.handler_enabled(
                    capability.plugin_id, capability.handler_id, capability.version
                )
                is True
            )
            binding = (
                self.account_binding(request.account_ref)
                if self.account_binding is not None
                else None
            )
        except Exception:
            enabled, binding = False, None
        grant = self.repository.connection.execute(
            "SELECT * FROM yy_grants WHERE id=?", (request.grant_id,)
        ).fetchone()
        if not enabled:
            reason = "CAPABILITY_UNAVAILABLE"
        elif (
            not isinstance(binding, AccountBinding)
            or binding.account_ref != request.account_ref
            or binding.principal != request.principal
            or binding.account_type not in capability.account_types
            or not binding.external_id
            or type(binding.version) is not int
            or binding.version < 1
        ):
            reason = "ACCOUNT_UNVERIFIED"
        elif (
            grant is None
            or grant["principal"] != request.principal
            or grant["capability_id"] != request.capability_id
            or grant["account_ref"] != request.account_ref
        ):
            reason = "GRANT_MISMATCH"
        elif (
            grant["account_identity"] != binding.external_id
            or grant["account_version"] != binding.version
        ):
            reason = "ACCOUNT_BINDING_CHANGED"
        elif (
            grant["revision"] != request.grant_version
            or grant["revoked_at"] is not None
            or (grant["expires_at"] is not None and grant["expires_at"] <= self.clock())
        ):
            reason = "GRANT_REVOKED_OR_EXPIRED"
        elif (
            request.action not in request.allowed_actions
            or request.action not in capability.actions
            or request.action not in json.loads(grant["actions_json"])
        ):
            reason = "ACTION_DENIED"
        elif request.payload_hash != action_payload_hash(request.arguments):
            reason = "PAYLOAD_HASH_MISMATCH"
        else:
            try:
                target = capability.target_schema.model_validate(
                    request.target
                ).model_dump(mode="json")
                arguments = capability.argument_schema.model_validate(
                    request.arguments
                ).model_dump(mode="json")
                allowed_targets = json.loads(grant["target_constraint"])
                video_class = {
                    "site": "bilibili",
                    "resource_type": "video",
                    "resource_id": "*",
                    "page": 0,
                }
                from .adapters.bilibili_read import VideoTarget

                class_match = (
                    request.capability_id == "bilibili.subtitle.v1"
                    and capability.action_kind == "read"
                    and capability.side_effect == "none"
                    and capability.actions == ("read",)
                    and capability.target_schema is VideoTarget
                    and request.action == "read"
                    and video_class in allowed_targets
                    and target.get("site") == "bilibili"
                    and target.get("resource_type") == "video"
                    and target.get("page") == 0
                )
                if (
                    target != request.target
                    or arguments != request.arguments
                    or (target not in allowed_targets and not class_match)
                ):
                    reason = "TARGET_DENIED"
            except (ValidationError, ValueError):
                reason = "SCHEMA_DENIED"
            limits = ActionBudget.model_validate_json(grant["budget_json"])
            if reason is None and (
                any(
                    getattr(request.budget, key) > getattr(limits, key)
                    for key in (
                        ("max_tool_steps", "max_wall_ms")
                        if self.token_limits_disabled
                        else ("max_tokens", "max_tool_steps", "max_wall_ms")
                    )
                )
                or request.budget.max_wall_ms > capability.max_duration_ms
            ):
                reason = "TASK_LIMIT_EXCEEDED"
            if (
                reason is None
                and capability.action_kind == "write"
                and (not capability.supports_reconcile or not capability.enforces_fence)
            ):
                reason = "UNSAFE_WRITE_CAPABILITY"
        if reason:
            return {**decision, "reason_code": reason}
        return {
            **decision,
            "decision": "needs_approval" if grant["mode"] == "approval" else "allow",
            "reason_code": "EXACT_APPROVAL_REQUIRED"
            if grant["mode"] == "approval"
            else "AUTHORIZED",
            "constraints": request.budget.model_dump(),
            "account_version": binding.version,
            "account_identity": binding.external_id,
            "capability_version": capability.version,
        }
