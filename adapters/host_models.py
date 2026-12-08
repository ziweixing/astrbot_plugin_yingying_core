"""Reuse AstrBot's configured Chat Completions models in the audited transport."""

import os
import re
from urllib.parse import urlparse

from ..store import StoreError
from .plugin_http import HTTPBinding

ROLE_MODALITIES = {
    "text": "text",
    "vision": "image",
    "asr": "audio",
    "audio": "audio",
    "video": "video",
}


def _binding(entry):
    provider_id, model = entry.get("id"), entry.get("model")
    if (
        entry.get("type") != "openai_chat_completion"
        or entry.get("provider_type", "chat_completion") != "chat_completion"
        or not isinstance(provider_id, str)
        or not 1 <= len(provider_id) <= 256
        or provider_id != provider_id.strip()
        or not isinstance(model, str)
        or not 1 <= len(model) <= 256
        or model != model.strip()
        or entry.get("proxy")
        or "api_version" in entry
        or entry.get("custom_extra_body")
    ):
        return None
    keys = entry.get("key", [])
    if isinstance(keys, str):
        keys = [keys]
    if not isinstance(keys, list):
        return None
    for key in keys:
        if isinstance(key, str) and key.startswith("$"):
            key = os.environ.get(key[1:].removeprefix("{").removesuffix("}"), "")
        if isinstance(key, str) and key.strip() and "\r" not in key and "\n" not in key:
            break
    else:
        return None
    base = entry.get("api_base") or "https://api.openai.com/v1"
    if not isinstance(base, str):
        return None
    base = base.strip().rstrip("/")
    try:
        parsed = urlparse(base)
        if (
            not parsed.hostname
            or parsed.username is not None
            or parsed.password is not None
            or parsed.query
            or parsed.fragment
            or any(char.isspace() for char in base)
            or parsed.port == 0
            or (
                parsed.scheme != "https"
                and (parsed.scheme, parsed.hostname) != ("http", "127.0.0.1")
            )
        ):
            return None
        raw_timeout = entry.get("timeout")
        timeout = min(120, int(60 if raw_timeout is None else raw_timeout))
    except (ValueError, TypeError, OverflowError):
        return None
    if timeout < 1:
        return None
    endpoint = base if parsed.path.endswith("/chat/completions") else base + "/chat/completions"
    headers = entry.get("custom_headers") or {}
    if not isinstance(headers, dict):
        return None
    safe_headers = []
    for name, value in headers.items():
        if (
            not isinstance(name, str)
            or not re.fullmatch(r"[!#$%&'*+.^_`|~0-9A-Za-z-]+", name)
            or name.lower() in {"authorization", "host", "content-length", "transfer-encoding"}
            or not isinstance(value, str)
            or "\r" in value
            or "\n" in value
        ):
            return None
        safe_headers.append((name, value))
    # The existing SiliconFlow Qwen3-Omni route takes WAV as a data URL.
    audio_input = "input_audio"
    if model in {
        "siliconflow/Qwen/Qwen3-Omni-30B-A3B-Captioner",
        "siliconflow/Qwen/Qwen3-Omni-30B-A3B-Instruct",
    }:
        audio_input = "audio_url"
    return HTTPBinding(
        provider_id, model, endpoint, key, timeout,
        audio_input=audio_input, headers=tuple(safe_headers),
    )


def _embedding_binding(entry):
    provider_id = entry.get("id")
    model = entry.get("embedding_model", entry.get("model"))
    provider_type = entry.get("provider_type", "")
    entry_type = entry.get("type", "")
    is_embedding = (
        provider_type == "embedding"
        or entry_type in ("openai_embedding", "embedding")
    )
    if (
        not is_embedding
        or not isinstance(provider_id, str)
        or not 1 <= len(provider_id) <= 256
        or provider_id != provider_id.strip()
        or not isinstance(model, str)
        or not 1 <= len(model) <= 256
        or model != model.strip()
        or entry.get("proxy")
    ):
        return None
    keys = entry.get("embedding_api_key", entry.get("key", []))
    if isinstance(keys, str):
        keys = [keys]
    if not isinstance(keys, list):
        return None
    for key in keys:
        if isinstance(key, str) and key.startswith("$"):
            key = os.environ.get(key[1:].removeprefix("{").removesuffix("}"), "")
        if isinstance(key, str) and key.strip() and "\r" not in key and "\n" not in key:
            break
    else:
        return None
    base = entry.get("embedding_api_base", entry.get("api_base")) or "https://api.openai.com/v1"
    if not isinstance(base, str):
        return None
    base = base.strip().rstrip("/")
    if "embedding_api_base" in entry:
        # AstrBot's OpenAI embedding provider adds a version to an unversioned base.
        base = base.removesuffix("/embeddings")
        if not re.search(r"/v\d+$", base):
            base += "/v1"
    try:
        parsed = urlparse(base)
        if (
            not parsed.hostname
            or parsed.username is not None
            or parsed.password is not None
            or parsed.query
            or parsed.fragment
            or any(char.isspace() for char in base)
            or parsed.port == 0
            or (
                parsed.scheme != "https"
                and (parsed.scheme, parsed.hostname) != ("http", "127.0.0.1")
            )
        ):
            return None
        raw_timeout = entry.get("timeout")
        timeout = min(120, int(60 if raw_timeout is None else raw_timeout))
    except (ValueError, TypeError, OverflowError):
        return None
    if timeout < 1:
        return None
    endpoint = base if parsed.path.endswith("/embeddings") else base + "/embeddings"
    headers = entry.get("custom_headers") or {}
    if not isinstance(headers, dict):
        return None
    safe_headers = []
    for name, value in headers.items():
        if (
            not isinstance(name, str)
            or not re.fullmatch(r"[!#$%&'*+.^_`|~0-9A-Za-z-]+", name)
            or name.lower() in {"authorization", "host", "content-length", "transfer-encoding"}
            or not isinstance(value, str)
            or "\r" in value
            or "\n" in value
        ):
            return None
        safe_headers.append((name, value))
    return HTTPBinding(
        provider_id, model, endpoint, key, timeout, headers=tuple(safe_headers),
    )


def configured_models(config):
    """Index usable provider entries by the same exact ID displayed by AstrBot."""
    sources = {
        row["id"]: row
        for row in (config.get("provider_sources") or ())
        if isinstance(row, dict) and isinstance(row.get("id"), str)
    }
    result = {}
    for entry in config.get("provider") or ():
        if not isinstance(entry, dict) or entry.get("enable") is not True:
            continue
        source_id = entry.get("provider_source_id")
        source = {}
        if source_id:
            source = sources.get(source_id) if isinstance(source_id, str) else None
            if source is None or source.get("enable") is False:
                continue
        merged = {**source, **entry}
        emb_binding = _embedding_binding(merged)
        if emb_binding is not None:
            result[emb_binding.provider_id] = (emb_binding, ("embedding",))
            continue
        binding = _binding(merged)
        if binding is None:
            continue
        modalities = merged.get("modalities")
        if not isinstance(modalities, (list, tuple)) or not modalities:
            modalities = ("text",)
        roles = tuple(role for role, mode in ROLE_MODALITIES.items() if mode in modalities)
        if roles:
            result[binding.provider_id] = (binding, roles)
    return result


def resolve_host_model(models, role, provider_id, model):
    entry = models.get(provider_id)
    if entry is None or role not in entry[1] or model != entry[0].model:
        raise StoreError("ASTRBOT_MODEL_UNAVAILABLE")
    return entry[0]
