"""Single-request OpenAI-compatible transport for text and tool proposals."""

from __future__ import annotations

import json
import math
from dataclasses import dataclass
from pathlib import Path
from types import SimpleNamespace
from typing import Literal
from urllib.parse import urlparse

import aiohttp

from ..contracts import ModelRequest
from ..temporal_media import MEDIA_BINDINGS, observation_tools_allowed
from ..model_gateway import (
    DECISION_PROFILE,
    EXPRESSION_FALLBACK_PROFILE,
    EXPRESSION_PROFILE,
    AttemptSession,
)
from ..store import StoreError
from ..tool_schema import project_tools


@dataclass(frozen=True)
class HTTPBinding:
    """Trusted endpoint configuration kept outside the release manifest."""

    provider_id: str
    model: str
    endpoint: str
    api_key: str
    timeout_seconds: int
    audio_input: Literal["input_audio", "audio_url"] = "input_audio"
    headers: tuple[tuple[str, str], ...] = ()

    @classmethod
    def load(
        cls,
        path: Path,
        *,
        provider_id: str,
        model: str,
        allow_model_override=False,
        endpoint_suffix: str = "/chat/completions",
    ):
        """Read a protected plugin configuration without logging its contents.

        Args:
            path: Absolute plugin-owned connection configuration path.
            provider_id: Stable accounting binding.
            model: Exact API model identifier.

        Returns:
            Validated immutable connection parameters.
        """
        if not path.is_absolute() or not path.is_file():
            raise StoreError("MVP0_CONNECTION_REQUIRED")
        try:
            data = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, ValueError) as error:
            raise StoreError("MVP0_CONNECTION_INVALID") from error
        fields = {
            "provider_id",
            "model",
            "endpoint",
            "api_key",
            "timeout_seconds",
        }
        if (
            not isinstance(data, dict)
            or not fields <= data.keys()
            or data.keys() - fields - {"audio_input"}
        ):
            raise StoreError("MVP0_CONNECTION_INVALID")
        endpoint = data["endpoint"]
        parsed = urlparse(endpoint) if isinstance(endpoint, str) else None
        if (
            data["provider_id"] != provider_id
            or (not allow_model_override and data["model"] != model)
            or not parsed
            or (
                parsed.scheme != "https"
                and (parsed.scheme, parsed.hostname) != ("http", "127.0.0.1")
            )
            or not parsed.hostname
            or parsed.username
            or parsed.password
            or parsed.query
            or parsed.fragment
            or not parsed.path.endswith(endpoint_suffix)
            or not isinstance(data["api_key"], str)
            or not data["api_key"].strip()
            or type(data["timeout_seconds"]) is not int
            or not 1 <= data["timeout_seconds"] <= 120
            or data.get("audio_input", "input_audio") not in ("input_audio", "audio_url")
        ):
            raise StoreError("MVP0_CONNECTION_INVALID")
        return cls(**{**data, "model": model})


def _audio_url_messages(messages):
    """Encode the M2 audio part in the provider's data-URL form."""
    converted = []
    for message in messages:
        content = message.get("content")
        if not isinstance(content, (list, tuple)):
            converted.append(message)
            continue
        parts = []
        for part in content:
            if part["type"] != "input_audio":
                parts.append(part)
                continue
            audio = part["input_audio"]
            parts.append(
                {
                    "type": "audio_url",
                    "audio_url": {
                        "url": f"data:audio/{audio['format']};base64,{audio['data']}"
                    },
                }
            )
        converted.append({**message, "content": parts})
    return converted


class PluginHTTPAdapter:
    """Make exactly one budgeted OpenAI-compatible request per logical call.

    Args:
        binding: Administrator-controlled endpoint and credential.
    """

    single_attempt = True

    def __init__(
        self,
        binding: HTTPBinding,
        *,
        max_http_attempts: int = 5,
        memory_enabled: bool = False,
        knowledge_enabled: bool = False,
        continuous_release: bool = False,
        unlimited_tokens: bool = False,
        expression_binding: HTTPBinding | None = None,
        vision_binding: HTTPBinding | None = None,
        asr_binding: HTTPBinding | None = None,
        audio_binding: HTTPBinding | None = None,
        video_binding: HTTPBinding | None = None,
        embedding_binding: HTTPBinding | None = None,
    ):
        if (
            type(continuous_release) is not bool
            or type(max_http_attempts) is not int
            or not 1 <= max_http_attempts <= (1000 if continuous_release else 5)
        ):
            raise StoreError("MVP0_PROBE_HTTP_LIMIT")
        if type(unlimited_tokens) is not bool or (
            unlimited_tokens and not continuous_release
        ):
            raise StoreError("INVALID_INPUT")
        self.binding = binding
        self.expression_binding = expression_binding
        self.vision_binding = vision_binding
        self.asr_binding = asr_binding
        self.audio_binding = audio_binding
        self.video_binding = video_binding
        self.embedding_binding = embedding_binding
        self.unlimited_tokens = unlimited_tokens
        self.continuous_release = continuous_release
        self.disable_maintenance_thinking = (
            urlparse(binding.endpoint).hostname == "api.deepseek.com"
            and binding.model == "deepseek-flash"
        )
        if type(memory_enabled) is not bool:
            raise StoreError("INVALID_INPUT")
        self.memory_enabled = memory_enabled
        self.knowledge_enabled = knowledge_enabled
        self.attempt_profiles = (
            (
                "m2-chat-v1",
                "m2-consolidate-v1",
                "m4-chat-v1",
                DECISION_PROFILE,
                EXPRESSION_PROFILE,
                *MEDIA_BINDINGS,
            )
            if memory_enabled
            else None
        )
        self.global_attempt_limit = max_http_attempts
        self.attempt_window_ms = 86400000 if continuous_release else None

    @staticmethod
    def is_transport_error(_error: Exception) -> bool:
        """Forbid automatic retry after a request may have started."""
        return False

    async def complete(self, request: ModelRequest, session: AttemptSession) -> dict:
        """Submit a non-streaming completion under the attempt ledger.

        Args:
            request: Exact scoped model request from the existing context builder.
            session: Reservation and settlement owner for the actual HTTP attempt.

        Returns:
            Text and any proposed tool calls; tools are never executed.
        """
        observation = request.profile in MEDIA_BINDINGS
        expression = request.profile == EXPRESSION_PROFILE
        expression_fallback = request.profile == EXPRESSION_FALLBACK_PROFILE
        if expression or expression_fallback:
            binding = self.expression_binding if expression else self.binding
            if (
                request.packet.tools
                or request.packet.observation_image_ids
                or request.packet.retrieved_image_ids
                or request.packet.observation_media_ids
                or any(
                    set(message) != {"role", "content"}
                    or message["role"] not in ("system", "user", "assistant")
                    or not isinstance(message["content"], str)
                    for message in request.packet.messages
                )
            ):
                raise StoreError("MVP0_MODEL_REQUEST_DISABLED")
        elif observation:
            binding = getattr(self, MEDIA_BINDINGS[request.profile])
        else:
            binding = self.binding
        if (
            binding is None
            or not (
                (
                    (observation or expression or expression_fallback)
                    and request.purpose == "chat"
                    and not request.packet.tools
                )
                or (
                    request.profile
                    in (
                        ("m2-chat-v1" if self.memory_enabled else "mvp0-v1"),
                        "m4-chat-v1",
                        DECISION_PROFILE,
                    )
                    and request.purpose == "chat"
                )
                or (
                    self.memory_enabled
                    and request.profile == "m2-consolidate-v1"
                    and request.purpose == "consolidate"
                )
            )
            or request.provider_id != binding.provider_id
            or request.model != binding.model
            or request.streaming
            or (
                request.packet.tools
                and (
                    not (
                        self.memory_enabled
                        or self.knowledge_enabled
                        or observation_tools_allowed(self, request.packet.tools)
                    )
                    or request.purpose != "chat"
                )
            )
            or (
                request.parameters.thinking is not None
                and not (
                    request.parameters.thinking == "disabled"
                    and (
                        request.purpose == "consolidate"
                        or (
                            request.purpose == "chat"
                            and request.profile == "m4-chat-v1"
                        )
                    )
                    and self.disable_maintenance_thinking
                )
            )
            or request.parameters.reasoning_effort is not None
        ):
            raise StoreError("MVP0_MODEL_REQUEST_DISABLED")
        payload = {
            "model": request.model,
            "messages": (
                _audio_url_messages(request.packet.messages)
                if binding.audio_input == "audio_url"
                else list(request.packet.messages)
            ),
            "stream": False,
        }
        if request.packet.tools:
            payload["tools"] = project_tools(request.packet.tools)
        if request.output_cap is not None:
            payload["max_tokens"] = request.output_cap
        if request.parameters.thinking == "disabled":
            payload["thinking"] = {"type": "disabled"}
        if request.profile == DECISION_PROFILE or (
            request.profile == "m4-chat-v1" and self.disable_maintenance_thinking
        ):
            payload["response_format"] = {"type": "json_object"}
        for name in ("temperature", "top_p"):
            value = getattr(request.parameters, name)
            if value is not None:
                payload[name] = value

        async def send_once():
            timeout = aiohttp.ClientTimeout(total=binding.timeout_seconds)
            async with aiohttp.ClientSession(
                timeout=timeout, trust_env=False, raise_for_status=False
            ) as client:
                async with client.post(
                    binding.endpoint,
                    json=payload,
                    headers={**dict(binding.headers), "Authorization": "Bearer " + binding.api_key},
                    allow_redirects=False,
                ) as response:
                    if response.status != 200:
                        raise StoreError("MVP0_HTTP_REJECTED")
                    body = await response.content.read(
                        -1 if self.unlimited_tokens else 1048577
                    )
                    if not self.unlimited_tokens and len(body) > 1048576:
                        raise StoreError("MVP0_MODEL_RESPONSE_TOO_LARGE")
                    try:
                        data = json.loads(body)
                    except (UnicodeError, ValueError) as error:
                        raise StoreError("INVALID_MODEL_RESPONSE") from error
                    if not isinstance(data, dict):
                        raise StoreError("INVALID_MODEL_RESPONSE")
                    return SimpleNamespace(
                        body=data,
                        usage=data.get("usage"),
                        model=data.get("model")
                        if isinstance(data.get("model"), str)
                        else None,
                    )

        response = await session.request(request.provider_id, send_once, payload)
        choices = response.body.get("choices")
        if not isinstance(choices, list) or len(choices) != 1:
            raise StoreError("INVALID_MODEL_RESPONSE")
        choice = choices[0]
        message = choice.get("message") if isinstance(choice, dict) else None
        if not isinstance(message, dict) or message.get("role") != "assistant":
            raise StoreError("INVALID_MODEL_RESPONSE")
        proposed = message.get("tool_calls") or []
        if message.get("function_call") or (proposed and not request.packet.tools):
            raise StoreError("MVP0_TOOL_PROPOSAL_DENIED")
        content = message.get("content")
        if content is None and proposed:
            content = ""
        if not isinstance(content, str) or not isinstance(proposed, list):
            raise StoreError("INVALID_MODEL_RESPONSE")
        tool_calls = []
        for call in proposed:
            try:
                function = call["function"]
                arguments = json.loads(function["arguments"])
                if call["type"] != "function" or not isinstance(arguments, dict):
                    raise ValueError
                tool_calls.append(
                    {"id": call["id"], "name": function["name"], "arguments": arguments}
                )
            except (KeyError, TypeError, ValueError) as error:
                raise StoreError("INVALID_MODEL_RESPONSE") from error
        finish_reason = choice.get("finish_reason")
        if observation and finish_reason == "content_filter":
            raise StoreError("VISION_CONTENT_FILTERED")
        if not isinstance(finish_reason, str) or finish_reason not in {
            "stop",
            "length",
            "content_filter",
            "tool_calls",
        }:
            finish_reason = None
        usage = response.body.get("usage")
        details = (
            usage.get("completion_tokens_details") if isinstance(usage, dict) else None
        )
        reasoning = (
            details.get("reasoning_tokens") if isinstance(details, dict) else None
        )
        if type(reasoning) is not int or reasoning < 0:
            reasoning = None
        return {
            "content": content,
            "tool_calls": tool_calls,
            "diagnostics": {
                "finish_reason": finish_reason,
                "reasoning_tokens": reasoning,
            },
        }

    async def embed(
        self, texts: list[str] | tuple[str, ...], *, timeout_seconds: int | None = None
    ) -> tuple[str, list[list[float]]]:
        """Compute embedding vectors via the configured OpenAI-compatible /embeddings binding."""
        binding = self.embedding_binding
        if binding is None or not texts:
            raise StoreError("EMBEDDING_UNAVAILABLE")
        items = [str(item) for item in texts]
        payload = {"model": binding.model, "input": items}
        timeout_val = (
            min(binding.timeout_seconds, int(timeout_seconds))
            if timeout_seconds is not None
            else binding.timeout_seconds
        )
        try:
            timeout = aiohttp.ClientTimeout(total=max(1, timeout_val))
            async with aiohttp.ClientSession(
                timeout=timeout, trust_env=False, raise_for_status=False
            ) as client:
                async with client.post(
                    binding.endpoint,
                    json=payload,
                    headers={
                        **dict(binding.headers),
                        "Authorization": "Bearer " + binding.api_key,
                    },
                    allow_redirects=False,
                ) as response:
                    if response.status != 200:
                        raise StoreError("EMBEDDING_UNAVAILABLE")
                    body = bytearray()
                    async for chunk in response.content.iter_chunked(65536):
                        body.extend(chunk)
                        if len(body) > 4194304:
                            raise StoreError("EMBEDDING_UNAVAILABLE")
                    data = json.loads(body)
        except StoreError:
            raise
        except Exception as error:
            raise StoreError("EMBEDDING_UNAVAILABLE") from error
        rows = data.get("data") if isinstance(data, dict) else None
        if not isinstance(rows, list) or len(rows) != len(items):
            raise StoreError("EMBEDDING_UNAVAILABLE")
        ordered = sorted(
            (r for r in rows if isinstance(r, dict)),
            key=lambda r: int(r.get("index", 0)),
        )
        if len(ordered) != len(items):
            raise StoreError("EMBEDDING_UNAVAILABLE")
        vectors: list[list[float]] = []
        expected_dim: int | None = None
        for row in ordered:
            raw_vec = row.get("embedding")
            if not isinstance(raw_vec, list) or not raw_vec:
                raise StoreError("EMBEDDING_UNAVAILABLE")
            vec = [float(v) for v in raw_vec]
            if not all(math.isfinite(v) for v in vec):
                raise StoreError("EMBEDDING_UNAVAILABLE")
            if expected_dim is None:
                expected_dim = len(vec)
            elif len(vec) != expected_dim:
                raise StoreError("EMBEDDING_UNAVAILABLE")
            vectors.append(vec)
        return f"{binding.provider_id}:{binding.model}", vectors
