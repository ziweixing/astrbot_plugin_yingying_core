"""Bind every native tool-loop model round to one task-local budget scope."""

import asyncio
import json
from contextlib import contextmanager
from uuid import NAMESPACE_URL, uuid5

from ..contracts import ModelParameters
from ..memory.links import link_evidence
from ..model_gateway import AttemptSession, ModelGateway
from ..store import StoreError
from .astrbot import bind_attempts


class NativeModelScope:
    """Observe existing native-runner HTTP rounds without creating another runner.

    Args:
        gateway: Shared atomic model ledger.
        scope: Trusted conversation scope.
        root_task: Explicit task-budget identity.
        run_id: Persisted native invocation identity.
        provider_id: Exact provider binding.
        model: Expected actual API model.
        input_est: Initial complete context estimate; attempts also count actual payload.
        output_cap: Enforced per-round cap.
        deadline: Absolute conversation deadline.
        max_rounds: At most four chat rounds, including failures.
        binder: Optional test-local ContextVar binder.
        parameters: Explicit caller model parameters, never inferred from display names.
        evidence_refs: Pinned source references for every native round.
        request_digest: Immutable logical request fingerprint for recovery.
    """

    def __init__(
        self,
        gateway: ModelGateway,
        *,
        scope: str,
        root_task: str,
        run_id: str,
        provider_id: str,
        model: str,
        input_est: int,
        output_cap: int,
        deadline: int,
        max_rounds: int = 4,
        binder=None,
        parameters: ModelParameters | None = None,
        evidence_refs=(),
        request_digest: str = "",
        expected_messages=None,
        attempt_limit=None,
    ):
        if type(max_rounds) is not int or not 1 <= max_rounds <= 4:
            raise StoreError("INVALID_INPUT")
        self.gateway, self.scope, self.root_task, self.run_id = (
            gateway,
            scope,
            root_task,
            run_id,
        )
        self.provider_id, self.model = provider_id, model
        self.input_est, self.output_cap, self.deadline, self.max_rounds = (
            input_est,
            output_cap,
            deadline,
            max_rounds,
        )
        self.binder = binder or bind_attempts
        self.expected_messages = expected_messages
        self.attempt_limit = attempt_limit
        self.rounds, self.task = 0, None
        self.parameters = parameters or ModelParameters()
        self.evidence_refs, self.request_digest = evidence_refs, request_digest
        self.delegates = set()
        self.calls = []

    @contextmanager
    def bind(self):
        """Bind only the executing task; detached child tasks cannot borrow it.

        Yields:
            This controller, reset on normal return, exception or cancellation.
        """
        if self.task is not None:
            raise StoreError("NESTED_MODEL_CALL")
        self.task = asyncio.current_task()
        try:
            with self.binder(self):
                yield self
        finally:
            self.delegates.clear()
            self.task = None

    def register_native_task(self, task) -> None:
        """Authorize a native operation without granting arbitrary descendants.

        Args:
            task: Native runner child, registered synchronously by its owner.
        """
        if self.task is None or asyncio.current_task() is not self.task:
            raise StoreError("SCOPE_DENIED")
        self.delegates.add(task)
        task.add_done_callback(self.delegates.discard)

    def native_parameters(self, provider_id, model) -> dict:
        """Bind missing native parameters before Provider builds the HTTP payload.

        Args:
            provider_id: Actual selected provider, never a fallback account.
            model: Native request's explicit model, or None to inherit the core binding.

        Returns:
            Explicit API model, output cap and configured request parameters.
        """
        if (
            self.task is None
            or (
                asyncio.current_task() is not self.task
                and asyncio.current_task() not in self.delegates
            )
            or provider_id != self.provider_id
            or model not in (None, self.model)
        ):
            raise StoreError("SCOPE_DENIED")
        parameters = self.parameters.model_dump(exclude_none=True)
        if "thinking" in parameters:
            parameters["thinking"] = {"type": parameters["thinking"]}
        return {**parameters, "model": self.model, "max_tokens": self.output_cap}

    def verify_provider(self, provider) -> None:
        """Reject an unpatched or fallback provider before the native loop starts.

        Args:
            provider: Actual registry-resolved provider instance.
        """
        if (
            asyncio.current_task() is not self.task
            or provider.meta().id != self.provider_id
            or getattr(provider, "yingying_attempt_protocol_version", None) != 1
            or getattr(getattr(provider, "client", None), "max_retries", None) != 0
        ):
            raise StoreError("CAPABILITY_UNAVAILABLE")

    def configure_runner(self, runner) -> None:
        """Keep native empty-output recovery from creating hidden paid retries.

        Args:
            runner: This invocation's existing AstrBot runner instance.
        """
        if (
            asyncio.current_task() is not self.task
            or getattr(runner, "yingying_native_scope_protocol_version", None) != 1
        ):
            raise StoreError("CAPABILITY_UNAVAILABLE")
        runner.EMPTY_OUTPUT_RETRY_ATTEMPTS = 1

    def _finish(self, call_id: str, *, completed: bool) -> None:
        """Finalize an observed round without retaining reasoning or reply bodies.

        Args:
            call_id: Native round ledger identity.
            completed: Whether the complete provider output was consumed.
        """
        with self.gateway.repository.transaction() as conn:
            rows = conn.execute(
                "SELECT state,actual_usage_json FROM yy_call_attempts WHERE call_id=?",
                (call_id,),
            ).fetchall()
            unknown = sum(row["state"] != "settled" for row in rows)
            known = sum(
                json.loads(row["actual_usage_json"] or "{}").get("total_tokens", 0)
                for row in rows
                if row["state"] == "settled"
            )
            conn.execute(
                "UPDATE yy_model_calls SET state=?,usage_json=?,ended_at=?,updated_at=?,revision=revision+1 WHERE id=? AND state='open'",
                (
                    "completed" if completed else "unknown" if unknown else "failed",
                    json.dumps(
                        {
                            "known_tokens": known,
                            "total_tokens": None if unknown else known,
                            "unknown_attempts": unknown,
                        }
                    ),
                    self.gateway.clock(),
                    self.gateway.clock(),
                    call_id,
                ),
            )

    async def request(self, provider_id: str, factory, payload: dict):
        """Audit one native round, including intermediate tool and stream rounds.

        Args:
            provider_id: Actual provider registry identity at the HTTP boundary.
            factory: One SDK request with retries disabled.
            payload: Actual final request including history and tool schemas.

        Returns:
            SDK completion or an accounting-aware stream.

        Raises:
            StoreError: Task scope, provider binding or round limit was violated.
        """
        self.gateway.repository.require_ready()
        if self.expected_messages is not None:
            effective = {**payload, **payload.get("extra_body", {})}
            messages = effective.get("messages")
            if isinstance(messages, list):
                messages = [
                    dict(message) if isinstance(message, dict) else message
                    for message in messages
                ]
                for message in messages:
                    # The audited provider adds this empty protocol field for DeepSeek.
                    if (
                        isinstance(message, dict)
                        and message.get("role") == "assistant"
                        and message.get("reasoning_content") == ""
                    ):
                        message.pop("reasoning_content")
            if (
                messages != list(self.expected_messages)
                or effective.get("tools")
                or effective.get("functions")
                or effective.get("tool_choice")
                or effective.get("stream")
            ):
                raise StoreError("MVP0_REQUEST_MUTATED")
        if (
            self.task is None
            or (
                asyncio.current_task() is not self.task
                and asyncio.current_task() not in self.delegates
            )
            or provider_id != self.provider_id
        ):
            raise StoreError("SCOPE_DENIED")
        if self.rounds >= self.max_rounds:
            raise StoreError("ATTEMPT_LIMIT")
        self.rounds += 1
        command = str(uuid5(NAMESPACE_URL, f"native:{self.run_id}:{self.rounds}"))
        call_id = self.gateway.open_call(
            command_id=command,
            root_task=self.root_task,
            purpose="chat",
            profile="P2",
            provider_id=self.provider_id,
            model=self.model,
            scope=self.scope,
            request_digest=self.request_digest,
        )
        # A recovered round is never silently billed again.
        if self.gateway.repository.connection.execute(
            "SELECT 1 FROM yy_call_attempts WHERE call_id=?", (call_id,)
        ).fetchone():
            raise StoreError("TIMEOUT_UNKNOWN")
        with self.gateway.repository.transaction() as conn:
            for ref in self.evidence_refs:
                if not conn.execute(
                    "SELECT 1 FROM yy_evidence WHERE id=? AND revision=? AND scope=? AND status='active'",
                    (ref.id, ref.revision, self.scope),
                ).fetchone():
                    raise StoreError("STALE_CONTEXT")
                link_evidence(
                    conn,
                    owner_kind="model_call",
                    owner_id=call_id,
                    evidence_id=ref.id,
                    relation="source",
                )
            conn.execute(
                "UPDATE yy_model_calls SET invocation_owner=?,invocation_deadline=? WHERE id=? AND state='open'",
                (self.run_id, self.deadline, call_id),
            )
        self.calls.append(call_id)

        def admit_release_attempt():
            """Count persisted HTTP attempts across restarts, excluding this call."""
            self.gateway.repository.require_ready()
            if (
                self.attempt_limit is not None
                and self.gateway.repository.connection.execute(
                    "SELECT count(*) FROM yy_call_attempts WHERE call_id!=?", (call_id,)
                ).fetchone()[0]
                >= self.attempt_limit
            ):
                raise StoreError("MVP0_PROBE_ATTEMPT_LIMIT")

        session = AttemptSession(
            self.gateway,
            call_id=call_id,
            input_est=self.input_est,
            output_cap=self.output_cap,
            max_attempts=1,
            deadline=self.deadline,
            admission_check=admit_release_attempt
            if self.attempt_limit is not None
            else None,
        )
        try:
            response = await session.request(provider_id, factory, payload)
            if self.expected_messages is not None and any(
                getattr(choice.message, "tool_calls", None)
                or getattr(choice.message, "function_call", None)
                for choice in getattr(response, "choices", ())
            ):
                raise StoreError("MVP0_TOOL_RESULT_DENIED")
        except BaseException:
            self._finish(call_id, completed=False)
            raise
        if not payload.get("stream"):
            self._finish(call_id, completed=True)
            return response

        async def stream():
            complete = False
            try:
                async for chunk in response:
                    yield chunk
                complete = True
            finally:
                await response.aclose()
                self._finish(call_id, completed=complete)

        return stream()
