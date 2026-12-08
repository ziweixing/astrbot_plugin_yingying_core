"""Bounded thread-safe in-memory ring log buffer (zero disk writes)."""

from __future__ import annotations

from collections import deque
import logging
import threading
import time
from typing import Any

DEFAULT_LOG_CAPACITY = 2000

LEVEL_ORDER: dict[str, int] = {
    "DEBUG": 10,
    "INFO": 20,
    "WARN": 30,
    "WARNING": 30,
    "ERROR": 40,
}


def _normalize_level(level: str | None) -> str:
    raw = str(level or "INFO").strip().upper()
    if raw == "WARNING":
        return "WARN"
    return raw if raw in LEVEL_ORDER else "INFO"


class RingLogBuffer:
    """Store at most `maxlen` structured diagnostic log records in memory."""

    def __init__(self, maxlen: int = DEFAULT_LOG_CAPACITY) -> None:
        if type(maxlen) is not int or maxlen < 1:
            raise ValueError("INVALID_LOG_CAPACITY")
        self.capacity = maxlen
        self._entries: deque[dict[str, Any]] = deque(maxlen=maxlen)
        self._lock = threading.Lock()
        self._seq = 0

    def record(
        self,
        level: str,
        message: str,
        *,
        source: str = "core",
        scope: str | None = None,
        code: str | None = None,
        timestamp_ms: int | None = None,
    ) -> dict[str, Any]:
        """Append one structured log entry, evicting the oldest if at capacity."""
        norm_level = _normalize_level(level)
        ts = int(timestamp_ms) if timestamp_ms is not None else int(time.time() * 1000)
        with self._lock:
            self._seq += 1
            entry = {
                "seq": self._seq,
                "timestamp_ms": ts,
                "level": norm_level,
                "source": str(source or "core")[:64],
                "scope": str(scope)[:256] if scope else None,
                "code": str(code)[:64] if code else None,
                "message": str(message or "")[:1000],
            }
            self._entries.append(entry)
            return dict(entry)

    def query(
        self,
        *,
        level: str | None = None,
        keyword: str | None = None,
        scope: str | None = None,
        limit: int = 100,
    ) -> dict[str, Any]:
        """Return newest-first filtered entries without mutating any state."""
        min_rank = LEVEL_ORDER.get(_normalize_level(level), 0) if level else 0
        kw = str(keyword or "").strip().lower()
        scope_filter = str(scope or "").strip()
        bound = max(1, min(500, int(limit)))

        with self._lock:
            snapshot = list(self._entries)
            total = len(snapshot)

        items: list[dict[str, Any]] = []
        for entry in reversed(snapshot):
            if LEVEL_ORDER.get(entry["level"], 20) < min_rank:
                continue
            if scope_filter and (entry["scope"] or "") != scope_filter and scope_filter not in (entry["scope"] or ""):
                continue
            if kw:
                haystack = " ".join(
                    part for part in (entry["message"], entry["source"], entry["code"] or "", entry["scope"] or "")
                ).lower()
                if kw not in haystack:
                    continue
            items.append(dict(entry))
            if len(items) >= bound:
                break
        return {
            "items": items,
            "total": total,
            "capacity": self.capacity,
        }

    def clear(self) -> None:
        """Remove all buffered log entries."""
        with self._lock:
            self._entries.clear()


class RingLogHandler(logging.Handler):
    """Forward standard Python `logging` records into a `RingLogBuffer`."""

    def __init__(self, buffer: RingLogBuffer, *, source: str = "logger") -> None:
        super().__init__()
        self.buffer = buffer
        self.source = source

    def emit(self, record: logging.LogRecord) -> None:
        try:
            msg = self.format(record) if self.formatter else record.getMessage()
            self.buffer.record(
                record.levelname,
                msg,
                source=record.name or self.source,
                timestamp_ms=int(record.created * 1000),
            )
        except Exception:
            self.handleError(record)
