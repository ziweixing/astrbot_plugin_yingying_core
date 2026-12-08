"""Bind audited attempts to the patched AstrBot provider in one task context."""

from contextlib import contextmanager

from ..contracts import ModelRequest
from ..model_gateway import AttemptSession
from ..store import StoreError


@contextmanager
def bind_attempts(session: AttemptSession):
    """Bind and reset the opt-in observer around a complete provider invocation.

    Args:
        session: Validated logical call and atomic accounting service.

    Yields:
        None. Streaming callers must consume or close streams inside this scope.

    Raises:
        StoreError: Patch is absent or another call already owns the context.
    """
    try:
        from astrbot.core.provider.sources.attempt_context import attempt_observer
    except ImportError as error:
        raise StoreError("CAPABILITY_UNAVAILABLE") from error
    if attempt_observer.get() is not None:
        raise StoreError("NESTED_MODEL_CALL")
    token = attempt_observer.set(session)
    try:
        yield
    finally:
        attempt_observer.reset(token)


class AstrBotModelAdapter:
    """Use an explicit patched provider without selecting fallback accounts.

    Args:
        resolve_provider: Trusted registry lookup by exact configured provider ID.
        bind_session: Optional test-local context binder; runtime uses bind_attempts.
    """

    def __init__(self, resolve_provider, *, bind_session=None):
        self.resolve_provider = resolve_provider
        self.bind_session = bind_session or bind_attempts

    @staticmethod
    def is_transport_error(error: Exception) -> bool:
        """Classify transport failures without treating HTTP rejection as retryable.

        Args:
            error: Provider exception.

        Returns:
            Whether another budgeted attempt may be made.
        """
        from openai import APIConnectionError, APITimeoutError

        return isinstance(
            error, (ConnectionError, TimeoutError, APIConnectionError, APITimeoutError)
        )

    async def complete(self, request: ModelRequest, session: AttemptSession) -> dict:
        """Generate output with all retries disabled beneath the model gateway.

        Args:
            request: Fully scoped, validated logical request.
            session: Atomic accounting observer for its actual attempts.

        Returns:
            Text and tool proposals; no functions are executed.

        Raises:
            StoreError: Exact provider, patch, or response protocol is unsupported.
        """
        provider = self.resolve_provider(request.provider_id)
        if (
            provider is None
            or provider.meta().id != request.provider_id
            or getattr(provider, "yingying_attempt_protocol_version", None) != 1
            or getattr(getattr(provider, "client", None), "max_retries", None) != 0
        ):
            raise StoreError("CAPABILITY_UNAVAILABLE")
        parameters = request.parameters.model_dump(exclude_none=True)
        if "thinking" in parameters:
            parameters["thinking"] = {"type": parameters["thinking"]}
        # Explicit null also prevents a provider custom body from reintroducing a cap.
        parameters["max_tokens"] = request.output_cap
        if request.packet.tools:
            parameters["tools"] = list(request.packet.tools)
        with self.bind_session(session):
            if request.streaming:
                response = None
                async for item in provider.text_chat_stream(
                    prompt=None,
                    contexts=list(request.packet.messages),
                    model=request.model,
                    request_max_retries=1,
                    **parameters,
                ):
                    if not getattr(item, "is_chunk", True):
                        response = item
                if response is None:
                    raise StoreError("INVALID_MODEL_RESPONSE")
            else:
                response = await provider.text_chat(
                    prompt=None,
                    contexts=list(request.packet.messages),
                    model=request.model,
                    request_max_retries=1,
                    **parameters,
                )
        names = getattr(response, "tools_call_name", [])
        arguments = getattr(response, "tools_call_args", [])
        ids = getattr(response, "tools_call_ids", [])
        extras = getattr(response, "tools_call_extra_content", {})
        if not len(names) == len(arguments) == len(ids) or len(names) > 16:
            raise StoreError("INVALID_MODEL_RESPONSE")
        return {
            "content": response.completion_text,
            "tool_calls": [
                {
                    "id": call_id,
                    "name": name,
                    "arguments": args,
                    "extra_content": extras.get(call_id, {}),
                }
                for call_id, name, args in zip(ids, names, arguments)
            ],
        }
