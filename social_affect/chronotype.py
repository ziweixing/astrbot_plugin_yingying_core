"""Lightweight factual chronotype and real-activity hints without scripted schedules."""

from __future__ import annotations

import sqlite3
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

try:
    _SHANGHAI_TZ = ZoneInfo("Asia/Shanghai")
except ZoneInfoNotFoundError:  # pragma: no cover - Windows tzdata fallback
    _SHANGHAI_TZ = timezone(timedelta(hours=8))


@dataclass(frozen=True)
class ChronotypeState:
    """Time-of-day rhythm combined strictly with real ongoing/recent runtime tasks."""

    phase: str
    phase_label: str
    active_activities: tuple[str, ...]
    guidance: str


def describe_chronotype_state(
    *,
    now_ms: int,
    active_activities: tuple[str, ...] = (),
) -> ChronotypeState:
    """Return lightweight factual time-of-day & real activity context (never fake stories)."""
    local_dt = datetime.fromtimestamp(max(0, int(now_ms)) / 1000.0, tz=_SHANGHAI_TZ)
    hour = local_dt.hour
    if 0 <= hour < 6:
        phase, label = "late_night", "深夜"
        base = "现在已到深夜（北京时间），语气放轻一些，若对方还在熬夜可简单关怀。"
    elif 6 <= hour < 12:
        phase, label = "morning", "上午"
        base = "现在是白天上午（北京时间），神清气爽。"
    elif 12 <= hour < 18:
        phase, label = "afternoon", "下午"
        base = "现在是下午（北京时间）。"
    else:
        phase, label = "evening", "晚上"
        base = "现在是晚上（北京时间），氛围偏放松。"

    cleaned = tuple(str(a).strip() for a in active_activities if str(a).strip())[:2]
    if cleaned:
        guidance = f"{base}真实背景状态：{'；'.join(cleaned)}（仅作自然语境参考，不编造不存在的行程）。"
    else:
        guidance = base
    return ChronotypeState(
        phase=phase,
        phase_label=label,
        active_activities=cleaned,
        guidance=guidance,
    )


def collect_real_activities(conn: sqlite3.Connection, *, now_ms: int) -> tuple[str, ...]:
    """Read real active/recent media reviews or tasks from SQLite (zero fabricated scripts)."""
    notes: list[str] = []
    if conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name='yy_media_review_jobs'"
    ).fetchone():
        running_review = conn.execute(
            "SELECT media_key FROM yy_media_review_jobs WHERE status IN ('queued','running') "
            "ORDER BY updated_at DESC LIMIT 1"
        ).fetchone()
        if running_review is not None:
            key = (running_review["media_key"] or "").strip()
            notes.append(f"后台正按计划查看视频（{key}）" if key else "后台正分段查看一部较长视频")
    if not notes:
        recent_task = conn.execute(
            "SELECT origin, goal FROM yy_tasks WHERE state='succeeded' AND updated_at>=? "
            "ORDER BY updated_at DESC LIMIT 1",
            (int(now_ms) - 1_800_000,),
        ).fetchone()
        if recent_task is not None and recent_task["origin"] in ("desire", "interest"):
            notes.append("刚刚完成了一次自主探索阅读")
    return tuple(notes)
