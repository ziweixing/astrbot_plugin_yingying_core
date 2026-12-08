"""Bind AstrBot's existing tool-loop helper to one durable core conversation."""

import hashlib
import json

from ..contracts import ModelRequest, ModelResult
from ..store import StoreError
from .ingress import AstrBotIngressBinding
from .native_scope import NativeModelScope


class AstrBotConversationRunner:
    """Delegate to the native runner, with tools closed until T09 authorizes them.

    Args:
        context: Actual AstrBot Context; this adapter never sends messages.
        resolve_event: Trusted request-to-original-event lookup, not model input.
        binder: Optional offline attempt observer binder.
        protocol_probe: Optional offline probe; runtime verifies native runner patch.
    """

    def __init__(
        self,
        context,
        *,
        resolve_event,
        binder=None,
        protocol_probe=None,
        attempt_limit=None,
    ):
        if protocol_probe is None:
            from astrbot.core.agent.runners.tool_loop_agent_runner import (
                ToolLoopAgentRunner,
            )

            version = getattr(
                ToolLoopAgentRunner, "yingying_native_scope_protocol_version", None
            )
        else:
            version = protocol_probe()
        if (
            version != 1
            or getattr(context, "yingying_native_context_protocol_version", None) != 1
        ):
            raise StoreError("CAPABILITY_UNAVAILABLE")
        self.context, self.resolve_event, self.binder = context, resolve_event, binder
        self.attempt_limit = attempt_limit

    async def __call__(self, request: ModelRequest, gateway) -> ModelResult:
        """Run one native conversation and persist only its bounded final result.

        Args:
            request: Core-built immutable context and explicit model binding.
            gateway: Runtime-owned budgets and source references.

        Returns:
            Final accounted response, or the prior identical cached result.

        Raises:
            StoreError: Tools, event binding, recovery or native protocol is unsafe.
        """
        gateway.repository.require_ready()
        request = ModelRequest.model_validate_json(request.model_dump_json())
        if request.purpose != "chat" or request.packet.tools or request.streaming:
            raise StoreError("CAPABILITY_UNAVAILABLE")
        if request.profile == "mvp0-v1" and self.attempt_limit is None:
            raise StoreError("MVP0_PROBE_LIMIT_REQUIRED")
        if gateway.clock() >= request.deadline:
            raise StoreError("STALE_CONTEXT")
        for ref in request.packet.evidence_refs:
            if not gateway.repository.connection.execute(
                "SELECT 1 FROM yy_evidence WHERE id=? AND scope=? AND status='active' AND revision=?",
                (ref.id, request.packet.scope, ref.revision),
            ).fetchone():
                raise StoreError("STALE_CONTEXT")
        digest = hashlib.sha256(request.model_dump_json().encode()).hexdigest()
        rows = gateway.repository.connection.execute(
            "SELECT * FROM yy_model_calls WHERE invocation_owner=? AND root_task_id=? AND scope=?",
            (request.command_id, request.root_task, request.packet.scope),
        ).fetchall()
        if rows:
            if any(row["request_digest"] != digest for row in rows):
                raise StoreError("IDEMPOTENCY_CONFLICT")
            cached = next((row for row in rows if row["result_json"] is not None), None)
            if (
                cached
                and cached["state"] == "completed"
                and not cached["result_redacted"]
                and gateway.clock() < cached["result_expires_at"]
            ):
                return ModelResult.model_validate_json(cached["result_json"])
            raise StoreError("TIMEOUT_UNKNOWN")
        event = self.resolve_event(request)
        if event is None:
            raise StoreError("NATIVE_EVENT_UNAVAILABLE")
        incoming = AstrBotIngressBinding(frozenset({request.packet.scope})).resolve(
            event
        )
        if (
            incoming is None
            or incoming["actor"].key != request.packet.actor_id
            or request.packet.messages[-1]
            != {"role": "user", "content": incoming["text"]}
        ):
            raise StoreError("SCOPE_DENIED")
        scope = NativeModelScope(
            gateway,
            scope=request.packet.scope,
            root_task=request.root_task,
            run_id=request.command_id,
            provider_id=request.provider_id,
            model=request.model,
            input_est=request.packet.token_estimate,
            output_cap=request.output_cap,
            deadline=request.deadline,
            parameters=request.parameters,
            evidence_refs=request.packet.evidence_refs,
            request_digest=digest,
            binder=self.binder,
            expected_messages=request.packet.messages
            if request.profile == "mvp0-v1"
            else None,
            max_rounds=1 if request.profile == "mvp0-v1" else 4,
            attempt_limit=self.attempt_limit if request.profile == "mvp0-v1" else None,
        )
        with scope.bind():
            response = await self.context.tool_loop_agent(
                event=event,
                chat_provider_id=request.provider_id,
                prompt=None,
                tools=None,
                contexts=list(request.packet.messages),
                system_prompt=None,
                max_steps=4,
                stream=False,
                request_max_retries=1,
                fallback_providers=[],
            )
        if (
            not scope.calls
            or getattr(response, "role", None) != "assistant"
            or getattr(response, "tools_call_name", None)
        ):
            raise StoreError("INVALID_NATIVE_RESULT")
        content = getattr(response, "completion_text", None)
        if not isinstance(content, str):
            raise StoreError("INVALID_NATIVE_RESULT")
        with gateway.repository.transaction() as conn:
            for ref in request.packet.evidence_refs:
                if not conn.execute(
                    "SELECT 1 FROM yy_evidence WHERE id=? AND scope=? AND status='active' AND revision=?",
                    (ref.id, request.packet.scope, ref.revision),
                ).fetchone():
                    raise StoreError("STALE_CONTEXT")
            attempts = conn.execute(
                "SELECT a.* FROM yy_call_attempts a JOIN yy_model_calls c ON c.id=a.call_id WHERE c.invocation_owner=? AND c.root_task_id=? AND c.scope=?",
                (request.command_id, request.root_task, request.packet.scope),
            ).fetchall()
            unknown = sum(row["state"] != "settled" for row in attempts)
            known = sum(
                json.loads(row["actual_usage_json"] or "{}").get("total_tokens", 0)
                for row in attempts
                if row["state"] == "settled"
            )
            result = ModelResult(
                call_id=scope.calls[-1],
                content=content,
                usage={
                    "known_tokens": known,
                    "total_tokens": None if unknown else known,
                    "unknown_attempts": unknown,
                },
                attempt_ids=tuple(row["id"] for row in attempts),
            )
            changed = conn.execute(
                "UPDATE yy_model_calls SET result_json=?,result_expires_at=?,revision=revision+1,updated_at=? WHERE id=? AND state='completed' AND result_redacted=0",
                (
                    result.model_dump_json(),
                    gateway.clock() + gateway.result_ttl_ms,
                    gateway.clock(),
                    result.call_id,
                ),
            ).rowcount
            if changed != 1:
                raise StoreError("STALE_CONTEXT")
        return result
