"""Web search and extraction adapter supporting AstrBot v4.29.4 and v4.30.0+."""

import asyncio
import importlib
import json
import re
from types import SimpleNamespace

from ..temporal_media import discover_web_media

SUPPORTED_WEB_SEARCH_PROVIDERS = {
    "tavily": "websearch_tavily_key",
    "deepseek": "websearch_deepseek_key",
}
_HOST_TOOL_PATHS = (
    "astrbot.core.tools.web_search_tools",
    "astrbot.core.astr_agent_runtime.tools.web_search_tools",
)
_DEEPSEEK_FETCH_HEADER_RE = re.compile(
    r"^URL:\s*(.*?)\nTitle:\s*(.*?)\nContent:\s*(.*)$",
    re.DOTALL,
)
_DEEPSEEK_MAX_QUERY_CHARS = 128


def normalize_api_keys(value) -> list[str]:
    """Normalize a string or sequence of API keys into a clean list of non-empty keys."""
    if isinstance(value, str):
        stripped = value.strip()
        return [stripped] if stripped else []
    if isinstance(value, (list, tuple)):
        return [item.strip() for item in value if isinstance(item, str) and item.strip()]
    return []


def _provider_name(settings) -> str:
    if not isinstance(settings, dict):
        return ""
    return str(settings.get("websearch_provider") or "").strip().lower()


def _normalized_settings(settings) -> dict:
    copied = dict(settings) if isinstance(settings, dict) else {}
    for key_field in SUPPORTED_WEB_SEARCH_PROVIDERS.values():
        copied[key_field] = normalize_api_keys(copied.get(key_field))
    return copied


def import_host_web_tools():
    """Import host web_search_tools across AstrBot v4.29.4 and v4.30.0+ paths."""
    last_error = None
    for module_path in _HOST_TOOL_PATHS:
        try:
            return importlib.import_module(module_path), None
        except ImportError as error:
            last_error = error
    return None, last_error


def _make_host_tool_context(settings: dict, *, host_context=None, umo: str = ""):
    normalized = _normalized_settings(settings)

    class _HostConfigWrapper:
        def get_config(self, umo=None):  # noqa: ARG002
            return {"provider_settings": normalized}

    # Prefer a minimal deterministic wrapper that matches AstrBot's _get_runtime contract
    # without mutating live plugin config objects on disk.
    event = SimpleNamespace(unified_msg_origin=umo or "")
    agent_ctx = SimpleNamespace(
        event=event,
        context=_HostConfigWrapper(),
        host_context=host_context,
    )
    return SimpleNamespace(context=agent_ctx)


def _probe_module_capabilities(host_mod, provider: str) -> tuple[bool, bool, str | None]:
    if host_mod is None:
        return False, False, "host_tool_unavailable"
    if provider == "tavily":
        search_ok = callable(getattr(host_mod, "_tavily_search", None))
        extract_ok = callable(getattr(host_mod, "_tavily_extract", None))
        if not search_ok:
            return False, False, "host_tool_unavailable"
        if not extract_ok:
            return True, False, "extract_unavailable"
        return True, True, None
    if provider == "deepseek":
        search_cls = getattr(host_mod, "DeepSeekWebSearchTool", None)
        fetch_cls = getattr(host_mod, "DeepSeekFetchWebPageTool", None)
        search_ok = callable(search_cls) and callable(getattr(search_cls, "call", None))
        extract_ok = callable(fetch_cls) and callable(getattr(fetch_cls, "call", None))
        if not search_ok:
            return False, False, "host_tool_unavailable"
        if not extract_ok:
            return True, False, "extract_unavailable"
        return True, True, None
    return False, False, "unsupported_provider"


def describe_web_search(settings, *, loaded_adapter=None) -> dict:
    """Summarize host web search configuration and runtime availability without secrets."""
    raw = settings if isinstance(settings, dict) else {}
    enabled = bool(raw.get("web_search"))
    provider = _provider_name(raw)
    supported = provider in SUPPORTED_WEB_SEARCH_PROVIDERS
    key_field = SUPPORTED_WEB_SEARCH_PROVIDERS.get(provider)
    configured = bool(key_field and normalize_api_keys(raw.get(key_field)))
    loaded = loaded_adapter is not None

    if loaded:
        caps = loaded_adapter.capabilities()
        return {
            "enabled": enabled,
            "provider": provider or caps.get("provider", ""),
            "supported": supported,
            "configured": configured,
            "loaded": True,
            "search_ready": bool(caps.get("search_ready")),
            "extract_ready": bool(caps.get("extract_ready")),
            "missing_reason": caps.get("missing_reason"),
        }

    if not enabled:
        reason = "web_search_disabled"
    elif not supported:
        reason = "unsupported_provider"
    elif not configured:
        reason = "missing_api_key"
    else:
        reason = "not_loaded"
    return {
        "enabled": enabled,
        "provider": provider,
        "supported": supported,
        "configured": configured,
        "loaded": False,
        "search_ready": False,
        "extract_ready": False,
        "missing_reason": reason,
    }


def build_web_reading(settings, clock, *, media_enabled=False, host_context=None):
    """Assemble WebReading for any configured, supported host web search provider."""
    if not isinstance(settings, dict) or not settings.get("web_search"):
        return None
    provider = _provider_name(settings)
    key_field = SUPPORTED_WEB_SEARCH_PROVIDERS.get(provider)
    if not key_field or not normalize_api_keys(settings.get(key_field)):
        return None
    return WebReading(
        settings,
        clock,
        media_enabled=media_enabled,
        provider=provider,
        host_context=host_context,
    )


class WebReading:
    """Unified web search & extraction adapter across Tavily and DeepSeek host tools."""

    def __init__(
        self,
        settings,
        clock,
        *,
        media_enabled=False,
        provider: str | None = None,
        host_context=None,
    ):
        self.settings = _normalized_settings(settings)
        self.clock = clock
        self.media_enabled = media_enabled
        explicit = str(provider or "").strip().lower()
        self.provider = explicit or _provider_name(self.settings) or "tavily"
        self.host_context = host_context

    def _has_key(self) -> bool:
        key_field = SUPPORTED_WEB_SEARCH_PROVIDERS.get(self.provider)
        return bool(key_field and normalize_api_keys(self.settings.get(key_field)))

    def capabilities(self) -> dict:
        """Report search/extract readiness for this adapter without raising."""
        if self.provider not in SUPPORTED_WEB_SEARCH_PROVIDERS:
            return {
                "provider": self.provider,
                "search_ready": False,
                "extract_ready": False,
                "missing_reason": "unsupported_provider",
            }
        if not self._has_key():
            return {
                "provider": self.provider,
                "search_ready": False,
                "extract_ready": False,
                "missing_reason": "missing_api_key",
            }
        host_mod, _ = import_host_web_tools()
        search_ok, extract_ok, reason = _probe_module_capabilities(
            host_mod, self.provider
        )
        return {
            "provider": self.provider,
            "search_ready": search_ok,
            "extract_ready": extract_ok,
            "missing_reason": reason,
        }

    def _search_error(self, query: str, error_name: str, *, status: str = "error") -> dict:
        return {
            "status": status,
            "error": error_name,
            "query": query,
            "queried_at": self.clock(),
            "results": [],
            "provider": self.provider,
        }

    def _read_error(self, url: str, error_name: str, *, status: str = "error") -> dict:
        return {
            "status": status,
            "error": error_name,
            "url": url,
            "read_at": self.clock(),
            "provider": self.provider,
        }

    async def search(self, query):
        """Search candidate pages using the configured host provider."""
        if self.provider not in SUPPORTED_WEB_SEARCH_PROVIDERS:
            return self._search_error(
                query, "UnsupportedProvider", status="unavailable"
            )
        if not self._has_key():
            return self._search_error(query, "MissingApiKey", status="unavailable")
        if self.provider == "deepseek":
            return await self._search_deepseek(query)
        return await self._search_tavily(query)

    async def _search_tavily(self, query):
        try:
            host_mod, import_error = import_host_web_tools()
            search_fn = getattr(host_mod, "_tavily_search", None) if host_mod else None
            if not callable(search_fn):
                raise import_error or ImportError("TAVILY_SEARCH_UNAVAILABLE")
            rows = await search_fn(
                self.settings,
                {"query": query, "max_results": 7, "search_depth": "advanced"},
            )
        except Exception as error:
            return self._search_error(query, type(error).__name__)
        return {
            "status": "ok" if rows else "no_match",
            "query": query,
            "queried_at": self.clock(),
            "results": [
                {"url": r.url, "title": r.title, "snippet": r.snippet} for r in rows
            ],
            "provider": "tavily",
        }

    async def _search_deepseek(self, query):
        trimmed = str(query or "").strip()[:_DEEPSEEK_MAX_QUERY_CHARS]
        if not trimmed:
            return {
                "status": "no_match",
                "query": query,
                "queried_at": self.clock(),
                "results": [],
                "provider": "deepseek",
            }
        try:
            host_mod, import_error = import_host_web_tools()
            tool_cls = (
                getattr(host_mod, "DeepSeekWebSearchTool", None) if host_mod else None
            )
            if not callable(tool_cls):
                raise import_error or ImportError("DEEPSEEK_SEARCH_UNAVAILABLE")
            ctx = _make_host_tool_context(self.settings, host_context=self.host_context)
            raw = await tool_cls().call(ctx, query=trimmed, count=7)
        except Exception as error:
            return self._search_error(query, type(error).__name__)

        if not isinstance(raw, str):
            return self._search_error(query, "InvalidHostSearchResult")
        if raw.startswith("Error:"):
            if "does not return any results" in raw.lower():
                return {
                    "status": "no_match",
                    "query": query,
                    "queried_at": self.clock(),
                    "results": [],
                    "provider": "deepseek",
                }
            return self._search_error(query, "DeepSeekSearchError")
        try:
            parsed = json.loads(raw)
        except ValueError:
            return self._search_error(query, "InvalidHostSearchJSON")
        items = parsed.get("results") if isinstance(parsed, dict) else None
        if not isinstance(items, list):
            return self._search_error(query, "InvalidHostSearchResults")
        results = []
        for item in items:
            if not isinstance(item, dict):
                continue
            item_url = str(item.get("url") or "").strip()
            if not item_url:
                continue
            results.append(
                {
                    "url": item_url,
                    "title": str(item.get("title") or ""),
                    "snippet": str(item.get("snippet") or item.get("summary") or ""),
                }
            )
        return {
            "status": "ok" if results else "no_match",
            "query": query,
            "queried_at": self.clock(),
            "results": results,
            "provider": "deepseek",
        }

    async def read(self, url):
        """Read full web page text and optionally discover embedded web media."""
        if not self.media_enabled:
            return await self._read_text(url)
        data, media = await asyncio.gather(
            self._read_text(url), discover_web_media(url)
        )
        if media:
            data = {
                **data,
                "status": "ok",
                "text_status": data["status"],
                "range": data.get("range", "media references discovered"),
                "media": media,
            }
        return data

    async def _read_text(self, url):
        if self.provider not in SUPPORTED_WEB_SEARCH_PROVIDERS:
            return self._read_error(
                url, "UnsupportedProvider", status="unavailable"
            )
        if not self._has_key():
            return self._read_error(url, "MissingApiKey", status="unavailable")
        if self.provider == "deepseek":
            return await self._extract_deepseek(url)
        return await self._extract_tavily(url)

    async def _extract_tavily(self, url):
        try:
            host_mod, import_error = import_host_web_tools()
            if host_mod is None:
                raise import_error or ImportError("WEB_TOOLS_UNAVAILABLE")
            extract_fn = getattr(host_mod, "_tavily_extract", None)
            if not callable(extract_fn):
                return self._read_error(
                    url, "ExtractUnavailable", status="unavailable"
                )
            rows = await extract_fn(
                self.settings,
                {"urls": [url], "extract_depth": "advanced", "include_images": True},
            )
        except Exception as error:
            return self._read_error(url, type(error).__name__)
        for row in rows:
            if row.get("raw_content"):
                return {
                    "status": "ok",
                    "url": row.get("url", url),
                    "requested_url": url,
                    "title": row.get("title"),
                    "content": row["raw_content"],
                    "images": row.get("images", []),
                    "range": "extracted text returned by service",
                    "read_at": self.clock(),
                    "media_understanding": "not performed; markdown media references retained when supplied",
                    "provider": "tavily",
                }
        return {
            "status": "no_content",
            "url": url,
            "read_at": self.clock(),
            "provider": "tavily",
        }

    async def _extract_deepseek(self, url):
        try:
            host_mod, import_error = import_host_web_tools()
            if host_mod is None:
                raise import_error or ImportError("WEB_TOOLS_UNAVAILABLE")
            tool_cls = getattr(host_mod, "DeepSeekFetchWebPageTool", None)
            if not callable(tool_cls):
                return self._read_error(
                    url, "ExtractUnavailable", status="unavailable"
                )
            ctx = _make_host_tool_context(self.settings, host_context=self.host_context)
            raw = await tool_cls().call(ctx, url=url)
        except Exception as error:
            return self._read_error(url, type(error).__name__)

        if not isinstance(raw, str):
            return self._read_error(url, "InvalidHostFetchResult")
        if raw.startswith("Error:"):
            if "does not return any content" in raw.lower():
                return {
                    "status": "no_content",
                    "url": url,
                    "read_at": self.clock(),
                    "provider": "deepseek",
                }
            return self._read_error(url, "DeepSeekFetchError")
        match = _DEEPSEEK_FETCH_HEADER_RE.match(raw)
        if not match:
            return self._read_error(url, "InvalidHostFetchFormat")
        fetched_url, title, content = (
            match.group(1).strip(),
            match.group(2).strip(),
            match.group(3),
        )
        if not content.strip():
            return {
                "status": "no_content",
                "url": fetched_url or url,
                "read_at": self.clock(),
                "provider": "deepseek",
            }
        return {
            "status": "ok",
            "url": fetched_url or url,
            "requested_url": url,
            "title": title or None,
            "content": content,
            "images": [],
            "range": "extracted text returned by service",
            "read_at": self.clock(),
            "media_understanding": "not performed; markdown media references retained when supplied",
            "provider": "deepseek",
        }
