"""Verify exact installed capability and grant intersections, without executors."""

import asyncio
from dataclasses import replace
from typing import Literal

import pytest
from astrbot_plugin_yingying_core.contracts import StrictContract
from astrbot_plugin_yingying_core.policy import (
    AccountBinding,
    ActionBudget,
    ActionRequest,
    Capability,
    Policy,
    action_payload_hash,
)
from astrbot_plugin_yingying_core.store import StoreError
from pydantic import StrictStr
from test_model_invocation import invocation as invocation
from test_runtime_integration import configured as configured


class Target(StrictContract):
    site: Literal["fixture"]
    resource_id: StrictStr


class Arguments(StrictContract):
    text: StrictStr


class Result(StrictContract):
    external_id: StrictStr


def test_unlimited_tokens_does_not_remove_other_grant_constraints(configured):
    async def run():
        runtime = configured.create()
        await runtime.start(deletion_manifest=(), legacy_writers_stopped=True)
        policy = runtime.policy
        policy.handler_enabled = lambda *_: True
        policy.account_binding = lambda _: AccountBinding(
            "account", "yingying", "fixture", "actual-id", 1
        )
        policy.register_capability(
            Capability(
                "fixture.post.v1",
                1,
                "plugin",
                "post",
                "write",
                ("fixture",),
                ("post",),
                Target,
                Arguments,
                Result,
                "external_write",
                20000,
                supports_reconcile=True,
                enforces_fence=True,
            )
        )
        target = {"site": "fixture", "resource_id": "target"}
        grant = policy.issue_grant(
            command_id="grant",
            principal="yingying",
            capability_id="fixture.post.v1",
            account_ref="account",
            targets=[target],
            actions=["post"],
            budget=ActionBudget(max_tokens=10, max_tool_steps=1, max_wall_ms=1000),
        )
        request = ActionRequest(
            principal="yingying",
            capability_id="fixture.post.v1",
            account_ref="account",
            target=target,
            arguments={"text": "ok"},
            action="post",
            payload_hash=action_payload_hash({"text": "ok"}),
            grant_id=grant["id"],
            grant_version=1,
            allowed_actions=("post",),
            budget=ActionBudget(max_tokens=100000, max_tool_steps=1, max_wall_ms=1000),
        )
        assert policy.authorize(request)["reason_code"] == "TASK_LIMIT_EXCEEDED"
        policy.token_limits_disabled = True
        assert policy.authorize(request)["decision"] == "allow"
        over_steps = request.model_copy(
            update={
                "budget": ActionBudget(
                    max_tokens=100000, max_tool_steps=2, max_wall_ms=1000
                )
            }
        )
        assert policy.authorize(over_steps)["reason_code"] == "TASK_LIMIT_EXCEEDED"
        bad_target = request.model_copy(
            update={"target": {"site": "fixture", "resource_id": "other"}}
        )
        assert policy.authorize(bad_target)["reason_code"] == "TARGET_DENIED"
        await runtime.close()

    asyncio.run(run())


@pytest.mark.parametrize(
    "change,expected",
    [
        ({}, "AUTHORIZED"),
        ({"target": {"site": "fixture", "resource_id": "other"}}, "TARGET_DENIED"),
        (
            {"target": {"site": "fixture", "resource_id": "target", "shell": "x"}},
            "SCHEMA_DENIED",
        ),
        ({"arguments": {"text": "ok", "shell": "x"}}, "SCHEMA_DENIED"),
        ({"payload_hash": "0" * 64}, "PAYLOAD_HASH_MISMATCH"),
        ({"action": "delete"}, "ACTION_DENIED"),
        ({"allowed_actions": ("read",)}, "ACTION_DENIED"),
        ({"grant_version": 2}, "GRANT_REVOKED_OR_EXPIRED"),
        ({"principal": "page-content"}, "ACCOUNT_UNVERIFIED"),
    ],
)
def test_exact_request_intersection(configured, change, expected):
    async def run():
        runtime = configured.create()
        await runtime.start(deletion_manifest=(), legacy_writers_stopped=True)
        policy = runtime.policy
        policy.handler_enabled = lambda plugin, handler, version: (
            (plugin, handler, version) == ("reviewed-plugin", "post", 1)
        )
        policy.account_binding = lambda ref: AccountBinding(
            "account", "yingying", "fixture", "actual-id", 1
        )
        policy.register_capability(
            Capability(
                "fixture.post.v1",
                1,
                "reviewed-plugin",
                "post",
                "write",
                ("fixture",),
                ("post",),
                Target,
                Arguments,
                Result,
                "external_write",
                20000,
                supports_reconcile=True,
                enforces_fence=True,
            )
        )
        budget = ActionBudget(max_tokens=1000, max_tool_steps=1, max_wall_ms=20000)
        target = {"site": "fixture", "resource_id": "target"}
        grant = policy.issue_grant(
            command_id="grant",
            principal="yingying",
            capability_id="fixture.post.v1",
            account_ref="account",
            targets=[target],
            actions=["post"],
            budget=budget,
        )
        values = {
            "principal": "yingying",
            "capability_id": "fixture.post.v1",
            "account_ref": "account",
            "target": target,
            "arguments": {"text": "ok"},
            "action": "post",
            "payload_hash": action_payload_hash({"text": "ok"}),
            "grant_id": grant["id"],
            "grant_version": 1,
            "allowed_actions": ("post",),
            "budget": budget,
        }
        values.update(change)
        if "arguments" in change:
            values["payload_hash"] = action_payload_hash(values["arguments"])
        decision = policy.authorize(ActionRequest(**values))
        assert decision["reason_code"] == expected
        assert decision["decision"] == ("allow" if expected == "AUTHORIZED" else "deny")
        assert not configured.platform.sent and not configured.provider.requests
        await runtime.close()

    asyncio.run(run())


def test_disabled_exact_handler_account_switch_revoke_and_approval(configured):
    async def run():
        runtime = configured.create()
        await runtime.start(deletion_manifest=(), legacy_writers_stopped=True)
        binding = [AccountBinding("account", "yingying", "fixture", "actual-id", 1)]
        policy = Policy(
            runtime.repository,
            runtime.clock,
            handler_enabled=lambda *args: True,
            account_binding=lambda ref: binding[0],
        )
        cap = Capability(
            "fixture.post.v1",
            1,
            "plugin",
            "post",
            "write",
            ("fixture",),
            ("post",),
            Target,
            Arguments,
            Result,
            "external_write",
            20000,
            supports_reconcile=True,
            enforces_fence=True,
        )
        policy.register_capability(cap)
        budget = ActionBudget(max_tokens=10, max_tool_steps=1, max_wall_ms=1000)
        grant = policy.issue_grant(
            command_id="grant",
            principal="yingying",
            capability_id=cap.id,
            account_ref="account",
            targets=[{"site": "fixture", "resource_id": "target"}],
            actions=["post"],
            budget=budget,
            mode="approval",
        )
        request = ActionRequest(
            principal="yingying",
            capability_id=cap.id,
            account_ref="account",
            target={"site": "fixture", "resource_id": "target"},
            arguments={"text": "ok"},
            action="post",
            payload_hash=action_payload_hash({"text": "ok"}),
            grant_id=grant["id"],
            grant_version=1,
            allowed_actions=("post",),
            budget=budget,
        )
        assert policy.authorize(request)["decision"] == "needs_approval"
        policy.handler_enabled = lambda *args: False
        assert policy.authorize(request)["reason_code"] == "CAPABILITY_UNAVAILABLE"
        policy.handler_enabled = lambda *args: True
        binding[0] = replace(binding[0], external_id="wrong-account")
        assert policy.authorize(request)["reason_code"] == "ACCOUNT_BINDING_CHANGED"
        binding[0] = replace(binding[0], external_id="actual-id", version=2)
        assert policy.authorize(request)["reason_code"] == "ACCOUNT_BINDING_CHANGED"
        binding[0] = replace(binding[0], version=1)
        with pytest.raises(StoreError, match="REVISION_CONFLICT"):
            policy.revoke(
                command_id="wrong-version", grant_id=grant["id"], expected_revision=2
            )
        policy.revoke(command_id="revoke", grant_id=grant["id"], expected_revision=1)
        assert policy.authorize(request)["reason_code"] == "GRANT_REVOKED_OR_EXPIRED"
        assert not configured.platform.sent and not configured.provider.requests
        await runtime.close()

    asyncio.run(run())


def test_unknown_capability_assurances_cannot_authorize_autonomous_write(configured):
    async def run():
        runtime = configured.create()
        await runtime.start(deletion_manifest=(), legacy_writers_stopped=True)
        policy = Policy(
            runtime.repository,
            runtime.clock,
            handler_enabled=lambda *args: True,
            account_binding=lambda ref: AccountBinding(
                "account", "yingying", "fixture", "actual-id", 1
            ),
        )
        cap = Capability(
            "fixture.post.v1",
            1,
            "plugin",
            "post",
            "write",
            ("fixture",),
            ("post",),
            Target,
            Arguments,
            Result,
            "external_write",
            20000,
        )
        assert (
            not cap.supports_idempotency
            and not cap.enforces_fence
            and not cap.supports_reconcile
        )
        policy.register_capability(cap)
        with pytest.raises(StoreError, match="CAPABILITY_ALREADY_REGISTERED"):
            policy.register_capability(replace(cap, plugin_id="other-plugin"))
        budget = ActionBudget(max_tokens=10, max_tool_steps=1, max_wall_ms=1000)
        grant = policy.issue_grant(
            command_id="grant",
            principal="yingying",
            capability_id=cap.id,
            account_ref="account",
            targets=[{"site": "fixture", "resource_id": "target"}],
            actions=["post"],
            budget=budget,
        )
        request = ActionRequest(
            principal="yingying",
            capability_id=cap.id,
            account_ref="account",
            target={"site": "fixture", "resource_id": "target"},
            arguments={"text": "ok"},
            action="post",
            payload_hash=action_payload_hash({"text": "ok"}),
            grant_id=grant["id"],
            grant_version=1,
            allowed_actions=("post",),
            budget=budget,
        )
        assert policy.authorize(request)["reason_code"] == "UNSAFE_WRITE_CAPABILITY"
        assert (
            policy.authorize(request.model_copy(update={"capability_id": "unknown"}))[
                "reason_code"
            ]
            == "UNKNOWN_CAPABILITY"
        )
        await runtime.close()

    asyncio.run(run())
