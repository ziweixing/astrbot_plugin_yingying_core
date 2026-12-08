"""Zero-LLM Chinese temporal intent parser (Asia/Shanghai)."""

from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

DAY_MS = 86_400_000

try:
    SHANGHAI_TZ = ZoneInfo("Asia/Shanghai")
except ZoneInfoNotFoundError:  # pragma: no cover - Windows tzdata fallback
    SHANGHAI_TZ = timezone(timedelta(hours=8))

_CN_NUMERALS = {
    "一": 1,
    "二": 2,
    "两": 2,
    "三": 3,
    "四": 4,
    "五": 5,
    "六": 6,
    "七": 7,
    "八": 8,
    "九": 9,
    "十": 10,
}

_RECENT_DAYS_RE = re.compile(r"(?:最近|近|这)(\d{1,2}|[一二两三四五六七八九十]{1,2})天")


def _parse_small_cn_int(token: str) -> int | None:
    if token.isdigit():
        value = int(token)
        return value if 1 <= value <= 90 else None
    if token in _CN_NUMERALS:
        return _CN_NUMERALS[token]
    if token.startswith("十") and len(token) == 2 and token[1] in _CN_NUMERALS:
        return 10 + _CN_NUMERALS[token[1]]
    return None


@dataclass(frozen=True)
class TimeIntent:
    """Resolved closed [start_ms, end_ms] interval in epoch milliseconds."""

    start_ms: int
    end_ms: int
    label: str
    explicit: bool = True


def _day_start(dt: datetime) -> datetime:
    return dt.replace(hour=0, minute=0, second=0, microsecond=0)


def parse_time_intent(query: str, *, now_ms: int) -> TimeIntent | None:
    """Parse explicit Chinese relative time phrases against Asia/Shanghai wall time."""
    if not isinstance(query, str) or not query.strip():
        return None
    text = query.strip()
    local_now = datetime.fromtimestamp(max(0, int(now_ms)) / 1000.0, tz=SHANGHAI_TZ)
    today_start = _day_start(local_now)
    end_now = int(now_ms)

    if any(tok in text for tok in ("刚才", "刚刚", "方才")):
        return TimeIntent(start_ms=max(0, end_now - 2 * 3_600_000), end_ms=end_now, label="刚刚")
    if "大前天" in text:
        start = today_start - timedelta(days=3)
        end = today_start - timedelta(days=2) - timedelta(milliseconds=1)
        return TimeIntent(start_ms=max(0, int(start.timestamp() * 1000)), end_ms=int(end.timestamp() * 1000), label="大前天")
    if "前天" in text:
        start = today_start - timedelta(days=2)
        end = today_start - timedelta(days=1) - timedelta(milliseconds=1)
        return TimeIntent(start_ms=max(0, int(start.timestamp() * 1000)), end_ms=int(end.timestamp() * 1000), label="前天")
    if any(tok in text for tok in ("昨天", "昨日")):
        start = today_start - timedelta(days=1)
        end = today_start - timedelta(milliseconds=1)
        return TimeIntent(start_ms=max(0, int(start.timestamp() * 1000)), end_ms=int(end.timestamp() * 1000), label="昨天")
    if any(tok in text for tok in ("今天", "今日")):
        return TimeIntent(start_ms=max(0, int(today_start.timestamp() * 1000)), end_ms=end_now, label="今天")
    if any(tok in text for tok in ("上周", "上礼拜", "上星期")):
        this_monday = today_start - timedelta(days=today_start.weekday())
        last_monday = this_monday - timedelta(days=7)
        last_sunday_end = this_monday - timedelta(milliseconds=1)
        return TimeIntent(start_ms=max(0, int(last_monday.timestamp() * 1000)), end_ms=int(last_sunday_end.timestamp() * 1000), label="上周")
    if any(tok in text for tok in ("本周", "这周", "这礼拜", "这个星期")):
        this_monday = today_start - timedelta(days=today_start.weekday())
        return TimeIntent(start_ms=max(0, int(this_monday.timestamp() * 1000)), end_ms=end_now, label="本周")
    match = _RECENT_DAYS_RE.search(text)
    if match:
        days = _parse_small_cn_int(match.group(1))
        if days is not None:
            start = today_start - timedelta(days=max(0, days - 1))
            return TimeIntent(start_ms=max(0, int(start.timestamp() * 1000)), end_ms=end_now, label=f"最近{days}天")
    if any(tok in text for tok in ("这几天", "最近几天")):
        start = today_start - timedelta(days=4)
        return TimeIntent(start_ms=max(0, int(start.timestamp() * 1000)), end_ms=end_now, label="最近几天")
    if any(tok in text for tok in ("上个月", "上月")):
        first_this_month = today_start.replace(day=1)
        last_prev_month = first_this_month - timedelta(milliseconds=1)
        first_prev_month = (first_this_month - timedelta(days=1)).replace(day=1, hour=0, minute=0, second=0, microsecond=0)
        return TimeIntent(start_ms=max(0, int(first_prev_month.timestamp() * 1000)), end_ms=int(last_prev_month.timestamp() * 1000), label="上个月")
    if any(tok in text for tok in ("本月", "这个月", "这月")):
        first_this_month = today_start.replace(day=1)
        return TimeIntent(start_ms=max(0, int(first_this_month.timestamp() * 1000)), end_ms=end_now, label="本月")
    if any(tok in text for tok in ("最近一个月", "近一个月", "近一月")):
        start = today_start - timedelta(days=29)
        return TimeIntent(start_ms=max(0, int(start.timestamp() * 1000)), end_ms=end_now, label="最近一个月")
    if "去年" in text:
        first_this_year = today_start.replace(month=1, day=1)
        last_prev_year = first_this_year - timedelta(milliseconds=1)
        first_prev_year = first_this_year.replace(year=first_this_year.year - 1)
        return TimeIntent(start_ms=max(0, int(first_prev_year.timestamp() * 1000)), end_ms=int(last_prev_year.timestamp() * 1000), label="去年")
    if "今年" in text:
        first_this_year = today_start.replace(month=1, day=1)
        return TimeIntent(start_ms=max(0, int(first_this_year.timestamp() * 1000)), end_ms=end_now, label="今年")
    if any(tok in text for tok in ("最近", "近期")):
        start = today_start - timedelta(days=13)
        return TimeIntent(start_ms=max(0, int(start.timestamp() * 1000)), end_ms=end_now, label="最近", explicit=False)
    return None
