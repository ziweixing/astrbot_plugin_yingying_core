"""On-demand conversation web verification, budget/dedup guardrails, and tool event ledger."""

from __future__ import annotations

import asyncio
import json
import time
from urllib.parse import urlsplit, urlunsplit
from uuid import uuid4

from .store import StoreError

MAX_WEB_SEARCH_CALLS = 1
MAX_WEB_OPEN_CALLS = 1
MAX_HISTORICAL_VISION_CALLS = 1
WEB_TOTAL_BUDGET_MS = 12_000
WEB_RESERVE_FOR_DOWNSTREAM_MS = 15_000
WEB_MIN_REMAINING_MS = 250
MAX_WEB_SEARCH_RESULTS = 5
MAX_WEB_SNIPPET_CHARS = 320
MAX_WEB_PAGE_EXCERPT_CHARS = 4000
MAX_QUERY_LEN = 128
MAX_URL_LEN = 2048

WEB_SEARCH_TOOL = {
    "type": "function",
    "function": {
        "name": "web_search",
        "description": (
            "当本地对话资料与历史图片仍不足以核实陌生名词、时效信息或外部事实时，检索公开网页摘要。"
            "每回合最多搜索 1 次；返回搜索摘要与出处链接，不会自动打开正文。"
        ),
        "parameters": {
            "type": "object",
            "properties": {
                "query": {
                    "type": "string",
                    "description": "简洁明确的网页检索关键词（1-128 字）",
                }
            },
            "required": ["query"],
            "additionalProperties": False,
        },
    },
}

WEB_OPEN_TOOL = {
    "type": "function",
    "function": {
        "name": "web_open",
        "description": (
            "按需打开一条相关网页读取正文摘录并附出处，用于核实搜索摘要或来源冲突。"
            "每回合最多打开 1 个网页；打不开或超时时保留不确定性，不编造细节。"
        ),
        "parameters": {
            "type": "object",
            "properties": {
                "url": {
                    "type": "string",
                    "description": "要读取正文的 http/https 链接",
                }
            },
            "required": ["url"],
            "additionalProperties": False,
        },
    },
}


def web_reading_capabilities(web_reading) -> tuple[bool, bool]:
    """Return `(search_ready, extract_ready)` for either adapter objects or simple stubs."""
    if web_reading is None:
        return False, False
    caps_fn = getattr(web_reading, "capabilities", None)
    if callable(caps_fn):
        caps = caps_fn() or {}
        return bool(caps.get("search_ready")), bool(caps.get("extract_ready"))
    return (
        callable(getattr(web_reading, "search", None)),
        callable(getattr(web_reading, "read", None)),
    )


def web_search_args(arguments: dict) -> str | None:
    if not isinstance(arguments, dict) or set(arguments) != {"query"}:
        return None
    query = arguments.get("query")
    if not isinstance(query, str) or not query.strip() or len(query.strip()) > MAX_QUERY_LEN:
        return None
    return query.strip()


def web_open_args(arguments: dict) -> str | None:
    if not isinstance(arguments, dict) or set(arguments) != {"url"}:
        return None
    url = arguments.get("url")
    if not isinstance(url, str):
        return None
    clean = url.strip()
    if not clean or len(clean) > MAX_URL_LEN:
        return None
    parsed = urlsplit(clean)
    if parsed.scheme.lower() not in {"http", "https"} or not parsed.netloc:
        return None
    return clean


def normalize_web_query(query: str) -> str:
    return " ".join(str(query or "").split()).lower()


def normalize_web_url(url: str) -> str:
    clean = str(url or "").strip()
    if not clean:
        return ""
    parsed = urlsplit(clean)
    scheme = parsed.scheme.lower()
    host = (parsed.hostname or "").lower()
    port = parsed.port
    if (scheme == "http" and port == 80) or (scheme == "https" and port == 443):
        netloc = host
    elif port is not None:
        netloc = f"{host}:{port}"
    else:
        netloc = parsed.netloc.lower()
    path = parsed.path.rstrip("/") or "/"
    return urlunsplit((scheme, netloc, path, parsed.query, ""))


def record_turn_tool_event(
    repo,
    *,
    job_id: str,
    scope: str,
    round_no: int,
    tool_name: str,
    status: str,
    source_kind: str | None = None,
    query_or_target: str = "",
    hit_count: int = 0,
    duration_ms: int | None = None,
    detail: dict | None = None,
    now_ms: int = 0,
) -> None:
    """Persist one bounded verification tool event for activity diagnostics."""
    has_table = repo.connection.execute(
        "SELECT 1 FROM sqlite_master WHERE name='yy_turn_tool_events'"
    ).fetchone()
    if not has_table:
        return
    with repo.transaction() as conn:
        conn.execute(
            "INSERT INTO yy_turn_tool_events VALUES(?,?,?,?,?,?,?,?,?,?,?,?)",
            (
                str(uuid4()),
                job_id,
                scope,
                int(round_no),
                tool_name,
                status,
                source_kind,
                str(query_or_target or "")[:512],
                max(0, int(hit_count)),
                duration_ms,
                json.dumps(detail or {}, ensure_ascii=False),
                int(now_ms),
            ),
        )


class ConversationVerificationSession:
    """Track per-turn image-search, vision-backfill, and web-verification budgets and dedup."""

    def __init__(
        self,
        runtime,
        *,
        job: dict,
        source: dict,
        max_web_search_calls: int = MAX_WEB_SEARCH_CALLS,
        max_web_open_calls: int = MAX_WEB_OPEN_CALLS,
        max_historical_vision_calls: int = MAX_HISTORICAL_VISION_CALLS,
        web_total_budget_ms: int | None = None,
        web_reserve_ms: int | None = None,
    ):
        self.runtime = runtime
        self.job = job
        self.source = source
        self.max_web_search_calls = max_web_search_calls
        self.max_web_open_calls = max_web_open_calls
        self.max_historical_vision_calls = max_historical_vision_calls
        self.web_total_budget_ms = (
            WEB_TOTAL_BUDGET_MS if web_total_budget_ms is None else web_total_budget_ms
        )
        self.web_reserve_ms = (
            WEB_RESERVE_FOR_DOWNSTREAM_MS if web_reserve_ms is None else web_reserve_ms
        )

        self.web_search_calls = 0
        self.web_open_calls = 0
        self.historical_vision_calls = 0
        self.web_elapsed_ms = 0

        self.image_search_cache: dict[tuple[str, bool, int], dict] = {}
        self.search_cache: dict[str, dict] = {}
        self.open_cache: dict[str, dict] = {}
        self.search_hits_by_url: dict[str, dict] = {}

    def _remaining_web_ms(self, request_deadline_ms: int) -> int:
        budget_left = self.web_total_budget_ms - self.web_elapsed_ms
        turn_left = (request_deadline_ms - self.runtime.clock()) - self.web_reserve_ms
        return min(budget_left, turn_left)

    def _record(
        self,
        *,
        round_no: int,
        tool_name: str,
        status: str,
        source_kind: str | None = None,
        query_or_target: str = "",
        hit_count: int = 0,
        duration_ms: int | None = None,
        detail: dict | None = None,
    ) -> None:
        record_turn_tool_event(
            self.runtime.repository,
            job_id=self.job["id"],
            scope=self.job["scope"],
            round_no=round_no,
            tool_name=tool_name,
            status=status,
            source_kind=source_kind,
            query_or_target=query_or_target,
            hit_count=hit_count,
            duration_ms=duration_ms,
            detail=detail,
            now_ms=self.runtime.clock(),
        )

    async def run_web_search(
        self,
        query: str,
        *,
        request_deadline_ms: int,
        round_no: int,
        admission_check=None,
    ) -> tuple[dict, bool]:
        norm_query = normalize_web_query(query)
        if norm_query in self.search_cache:
            cached = {**self.search_cache[norm_query], "reused": True}
            self._record(
                round_no=round_no,
                tool_name="web_search",
                status="dedup_reused",
                source_kind="web_search_summary",
                query_or_target=query,
                hit_count=len(cached.get("results") or ()),
                duration_ms=0,
            )
            return cached, True

        if self.web_search_calls >= self.max_web_search_calls:
            payload = {
                "status": "web_budget_exhausted",
                "source_type": "web_search_summary",
                "query": query,
                "results": [],
                "note": "本回合网页搜索次数已达上限，请依据已取得证据回答并保留不确定性。",
            }
            self._record(
                round_no=round_no,
                tool_name="web_search",
                status="budget_exhausted",
                source_kind="web_search_summary",
                query_or_target=query,
            )
            return payload, True

        remaining_ms = self._remaining_web_ms(request_deadline_ms)
        if remaining_ms < WEB_MIN_REMAINING_MS:
            payload = {
                "status": "timeout",
                "source_type": "web_search_summary",
                "query": query,
                "results": [],
                "note": "当前回合剩余可用时间不足，无法发起网页搜索，请基于已有材料作答并如实保留不确定性。",
            }
            self._record(
                round_no=round_no,
                tool_name="web_search",
                status="timeout",
                source_kind="web_search_summary",
                query_or_target=query,
                duration_ms=0,
                detail={"reason": "time_budget_insufficient"},
            )
            return payload, True

        web_reading = getattr(self.runtime, "web_reading", None)
        search_ready, _ = web_reading_capabilities(web_reading)
        if not search_ready:
            payload = {
                "status": "unavailable",
                "source_type": "web_search_summary",
                "query": query,
                "results": [],
            }
            self._record(
                round_no=round_no,
                tool_name="web_search",
                status="unavailable",
                source_kind="web_search_summary",
                query_or_target=query,
            )
            return payload, True

        started_clock = self.runtime.clock()
        started_mono = time.monotonic()
        self.web_search_calls += 1
        try:
            raw = await asyncio.wait_for(
                web_reading.search(query),
                timeout=remaining_ms / 1000.0,
            )
        except TimeoutError:
            elapsed = max(
                int((time.monotonic() - started_mono) * 1000),
                max(0, self.runtime.clock() - started_clock),
            )
            self.web_elapsed_ms += elapsed
            if admission_check:
                admission_check()
            payload = {
                "status": "timeout",
                "source_type": "web_search_summary",
                "query": query,
                "results": [],
                "note": "网页搜索超时，请基于已有可靠资料作答并保留不确定性。",
            }
            self._record(
                round_no=round_no,
                tool_name="web_search",
                status="timeout",
                source_kind="web_search_summary",
                query_or_target=query,
                duration_ms=elapsed,
            )
            return payload, True
        except Exception as error:
            if isinstance(error, StoreError) and error.code in {
                "STALE_CONTEXT",
                "SOURCE_DELETED",
                "SCOPE_DENIED",
                "STALE_EXECUTOR",
                "CANCELLED",
            }:
                raise
            elapsed = max(
                int((time.monotonic() - started_mono) * 1000),
                max(0, self.runtime.clock() - started_clock),
            )
            self.web_elapsed_ms += elapsed
            if admission_check:
                admission_check()
            payload = {
                "status": "error",
                "source_type": "web_search_summary",
                "query": query,
                "error": type(error).__name__,
                "results": [],
            }
            self._record(
                round_no=round_no,
                tool_name="web_search",
                status="error",
                source_kind="web_search_summary",
                query_or_target=query,
                duration_ms=elapsed,
                detail={"error": type(error).__name__},
            )
            return payload, True

        elapsed = max(
            int((time.monotonic() - started_mono) * 1000),
            max(0, self.runtime.clock() - started_clock),
        )
        self.web_elapsed_ms += elapsed
        if admission_check:
            admission_check()

        raw_status = str((raw or {}).get("status") or "error")
        provider = (raw or {}).get("provider")
        raw_results = (raw or {}).get("results") or []
        results: list[dict] = []
        for item in raw_results[:MAX_WEB_SEARCH_RESULTS]:
            if not isinstance(item, dict):
                continue
            item_url = str(item.get("url") or "").strip()
            if not item_url:
                continue
            entry = {
                "url": item_url,
                "title": str(item.get("title") or "").strip(),
                "snippet": str(item.get("snippet") or item.get("summary") or "").strip()[:MAX_WEB_SNIPPET_CHARS],
            }
            results.append(entry)
            norm_u = normalize_web_url(item_url)
            if norm_u:
                self.search_hits_by_url[norm_u] = entry

        if raw_status == "ok" and results:
            payload = {
                "status": "ok",
                "source_type": "web_search_summary",
                "provider": provider,
                "query": query,
                "results": results,
            }
            self.search_cache[norm_query] = payload
            self._record(
                round_no=round_no,
                tool_name="web_search",
                status="search_hit",
                source_kind="web_search_summary",
                query_or_target=query,
                hit_count=len(results),
                duration_ms=elapsed,
                detail={"provider": provider},
            )
            return payload, False

        if raw_status in {"ok", "no_match"}:
            payload = {
                "status": "no_match",
                "source_type": "web_search_summary",
                "provider": provider,
                "query": query,
                "results": [],
            }
            self.search_cache[norm_query] = payload
            self._record(
                round_no=round_no,
                tool_name="web_search",
                status="no_result",
                source_kind="web_search_summary",
                query_or_target=query,
                duration_ms=elapsed,
                detail={"provider": provider},
            )
            return payload, True

        event_status = "unavailable" if raw_status == "unavailable" else "error"
        payload = {
            "status": event_status,
            "source_type": "web_search_summary",
            "provider": provider,
            "query": query,
            "error": (raw or {}).get("error"),
            "results": [],
        }
        self._record(
            round_no=round_no,
            tool_name="web_search",
            status=event_status,
            source_kind="web_search_summary",
            query_or_target=query,
            duration_ms=elapsed,
            detail={"provider": provider, "error": (raw or {}).get("error")},
        )
        return payload, True

    async def run_web_open(
        self,
        url: str,
        *,
        request_deadline_ms: int,
        round_no: int,
        admission_check=None,
    ) -> tuple[dict, bool]:
        norm_url = normalize_web_url(url)
        if norm_url in self.open_cache:
            cached = {**self.open_cache[norm_url], "reused": True}
            self._record(
                round_no=round_no,
                tool_name="web_open",
                status="dedup_reused",
                source_kind="web_page_excerpt",
                query_or_target=url,
                hit_count=1 if cached.get("status") == "ok" else 0,
                duration_ms=0,
            )
            return cached, True

        if self.web_open_calls >= self.max_web_open_calls:
            payload = {
                "status": "web_budget_exhausted",
                "source_type": "web_page_excerpt",
                "url": url,
                "note": "本回合打开原页次数已达上限，请结合搜索摘要与已有证据回答。",
            }
            self._record(
                round_no=round_no,
                tool_name="web_open",
                status="budget_exhausted",
                source_kind="web_page_excerpt",
                query_or_target=url,
            )
            return payload, True

        remaining_ms = self._remaining_web_ms(request_deadline_ms)
        if remaining_ms < WEB_MIN_REMAINING_MS:
            payload = {
                "status": "timeout",
                "source_type": "web_page_excerpt",
                "url": url,
                "note": "当前回合剩余可用时间不足，无法打开原页，请保留不确定性并优先使用已有证据。",
            }
            self._record(
                round_no=round_no,
                tool_name="web_open",
                status="timeout",
                source_kind="web_page_excerpt",
                query_or_target=url,
                duration_ms=0,
                detail={"reason": "time_budget_insufficient"},
            )
            return payload, True

        web_reading = getattr(self.runtime, "web_reading", None)
        _, extract_ready = web_reading_capabilities(web_reading)
        if not extract_ready:
            payload = {
                "status": "unavailable",
                "source_type": "web_page_excerpt",
                "url": url,
            }
            self._record(
                round_no=round_no,
                tool_name="web_open",
                status="unavailable",
                source_kind="web_page_excerpt",
                query_or_target=url,
            )
            return payload, True

        started_clock = self.runtime.clock()
        started_mono = time.monotonic()
        self.web_open_calls += 1
        try:
            raw = await asyncio.wait_for(
                web_reading.read(url),
                timeout=remaining_ms / 1000.0,
            )
        except TimeoutError:
            elapsed = max(
                int((time.monotonic() - started_mono) * 1000),
                max(0, self.runtime.clock() - started_clock),
            )
            self.web_elapsed_ms += elapsed
            if admission_check:
                admission_check()
            payload = {
                "status": "timeout",
                "source_type": "web_page_excerpt",
                "url": url,
                "note": "打开原页超时，请保留不确定性。",
            }
            self._record(
                round_no=round_no,
                tool_name="web_open",
                status="timeout",
                source_kind="web_page_excerpt",
                query_or_target=url,
                duration_ms=elapsed,
            )
            return payload, True
        except Exception as error:
            if isinstance(error, StoreError) and error.code in {
                "STALE_CONTEXT",
                "SOURCE_DELETED",
                "SCOPE_DENIED",
                "STALE_EXECUTOR",
                "CANCELLED",
            }:
                raise
            elapsed = max(
                int((time.monotonic() - started_mono) * 1000),
                max(0, self.runtime.clock() - started_clock),
            )
            self.web_elapsed_ms += elapsed
            if admission_check:
                admission_check()
            payload = {
                "status": "error",
                "source_type": "web_page_excerpt",
                "url": url,
                "error": type(error).__name__,
            }
            self._record(
                round_no=round_no,
                tool_name="web_open",
                status="error",
                source_kind="web_page_excerpt",
                query_or_target=url,
                duration_ms=elapsed,
                detail={"error": type(error).__name__},
            )
            return payload, True

        elapsed = max(
            int((time.monotonic() - started_mono) * 1000),
            max(0, self.runtime.clock() - started_clock),
        )
        self.web_elapsed_ms += elapsed
        if admission_check:
            admission_check()

        raw_status = str((raw or {}).get("status") or "error")
        provider = (raw or {}).get("provider")
        content = str((raw or {}).get("content") or "").strip()
        if raw_status == "ok" and content:
            actual_url = str((raw or {}).get("url") or url).strip() or url
            norm_actual = normalize_web_url(actual_url)
            search_meta = self.search_hits_by_url.get(norm_url) or self.search_hits_by_url.get(norm_actual) or {}
            payload = {
                "status": "ok",
                "source_type": "web_page_excerpt",
                "provider": provider,
                "url": actual_url,
                "requested_url": url,
                "title": (raw or {}).get("title") or search_meta.get("title"),
                "excerpt": content[:MAX_WEB_PAGE_EXCERPT_CHARS],
                "truncated": len(content) > MAX_WEB_PAGE_EXCERPT_CHARS,
            }
            self.open_cache[norm_url] = payload
            if norm_actual:
                self.open_cache[norm_actual] = payload
            self._record(
                round_no=round_no,
                tool_name="web_open",
                status="page_opened",
                source_kind="web_page_excerpt",
                query_or_target=actual_url,
                hit_count=1,
                duration_ms=elapsed,
                detail={"provider": provider, "chars": len(payload["excerpt"])},
            )
            return payload, False

        if raw_status in {"ok", "no_content"}:
            payload = {
                "status": "no_content",
                "source_type": "web_page_excerpt",
                "provider": provider,
                "url": url,
            }
            self.open_cache[norm_url] = payload
            self._record(
                round_no=round_no,
                tool_name="web_open",
                status="no_result",
                source_kind="web_page_excerpt",
                query_or_target=url,
                duration_ms=elapsed,
                detail={"provider": provider},
            )
            return payload, True

        event_status = "unavailable" if raw_status == "unavailable" else "error"
        payload = {
            "status": event_status,
            "source_type": "web_page_excerpt",
            "provider": provider,
            "url": url,
            "error": (raw or {}).get("error"),
        }
        self._record(
            round_no=round_no,
            tool_name="web_open",
            status=event_status,
            source_kind="web_page_excerpt",
            query_or_target=url,
            duration_ms=elapsed,
            detail={"provider": provider, "error": (raw or {}).get("error")},
        )
        return payload, True
