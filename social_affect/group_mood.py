"""Pure 6-mood group atmosphere classifier and decayed social tension tracker."""

from __future__ import annotations

import json
import re
from dataclasses import dataclass
from typing import Literal

MoodKind = Literal["teasing", "banter", "serious", "heated", "confession", "quiet"]

MOOD_LABELS: dict[str, str] = {
    "teasing": "调侃",
    "banter": "互怼",
    "serious": "严肃",
    "heated": "火药味",
    "confession": "告白",
    "quiet": "冷场",
}

TENSION_HALF_LIFE_MS = 45 * 60 * 1000
WINDOW_MS = 30 * 60 * 1000

_HEATED_RE = re.compile(
    r"(?:吵架|滚|闭嘴|你有病|神经病|有病吧|别恶心|别装|找抽|撕破脸|拉黑|退群|报警|阴阳怪气|嘴臭|少管闲事|！！+|!!+)"
)
_SERIOUS_RE = re.compile(
    r"(?:严肃|说正事|别开玩笑|开会|紧急|故障|事故|崩溃|挂了|报错|生病|住院|裁员|辞职|去世|道歉|对不起|认真的)"
)
_CONFESSION_RE = re.compile(
    r"(?:其实我一直|好想你|表白|告白|其实我喜欢|心里难受|偷偷说|一直想告诉你|心里话|很在乎)"
)
_BANTER_RE = re.compile(
    r"(?:菜鸡|离谱|逆天|笑死|好家伙|就这|破防|急了|嘴硬|胡说|欠揍|坑我|真服了)"
)
_TEASING_RE = re.compile(
    r"(?:哈哈+|233+|hh+|awsl|草|笑死|调侃|吃瓜|乐|摸鱼|摸了|doge|滑稽|整活|玩梗)"
)


@dataclass(frozen=True)
class GroupMoodSnapshot:
    """Bounded snapshot of current group atmosphere without raw numeric prompt exposure."""

    mood: MoodKind
    mood_label: str
    social_tension: float
    suppress_jokes: bool
    silence_bias: bool
    signals: dict[str, int]
    sample_count: int
    updated_at: int


def decay_tension(previous_tension: float, elapsed_ms: int) -> float:
    """Decay historical social tension smoothly with a 45-minute half-life."""
    clamped = max(0.0, min(100.0, float(previous_tension)))
    if elapsed_ms <= 0 or clamped <= 0.0:
        return clamped
    return round(clamped * (0.5 ** (float(elapsed_ms) / float(TENSION_HALF_LIFE_MS))), 2)


def assess_group_mood(
    messages: list[dict] | tuple[dict, ...],
    *,
    now_ms: int,
    previous_tension: float = 0.0,
    previous_updated_at: int = 0,
) -> GroupMoodSnapshot:
    """Classify recent group messages into 6 moods and compute bounded social_tension."""
    decayed = decay_tension(
        previous_tension, max(0, int(now_ms) - int(previous_updated_at or now_ms))
    )
    recent = [
        m
        for m in messages
        if isinstance(m, dict)
        and isinstance(m.get("text"), str)
        and int(m.get("occurred_at", now_ms)) >= int(now_ms) - WINDOW_MS
    ]
    counts = {
        "heated": 0,
        "serious": 0,
        "confession": 0,
        "banter": 0,
        "teasing": 0,
    }
    for msg in recent:
        txt = msg["text"].strip()
        if not txt:
            continue
        if _HEATED_RE.search(txt):
            counts["heated"] += 1
        if _SERIOUS_RE.search(txt):
            counts["serious"] += 1
        if _CONFESSION_RE.search(txt):
            counts["confession"] += 1
        if _BANTER_RE.search(txt):
            counts["banter"] += 1
        if _TEASING_RE.search(txt):
            counts["teasing"] += 1

    sample_count = len(recent)
    latest_gap_ms = (
        max(0, int(now_ms) - max(int(m.get("occurred_at", now_ms)) for m in recent))
        if recent
        else WINDOW_MS
    )

    tension = decayed
    if counts["heated"] > 0:
        tension = min(100.0, max(tension, 50.0) + counts["heated"] * 18.0)
        mood: MoodKind = "heated"
    elif counts["serious"] > 0:
        tension = min(100.0, max(tension * 0.9, 32.0) + counts["serious"] * 10.0)
        mood = "serious"
    elif counts["confession"] > 0:
        tension = min(100.0, max(tension * 0.85, 28.0) + counts["confession"] * 8.0)
        mood = "confession"
    elif sample_count == 0 or (sample_count <= 1 and latest_gap_ms >= 20 * 60 * 1000):
        tension = max(0.0, round(tension * 0.8, 2))
        mood = "quiet"
    elif counts["banter"] > 0 and counts["banter"] >= counts["teasing"]:
        tension = min(100.0, max(tension * 0.9, 20.0) + counts["banter"] * 6.0)
        mood = "banter"
    elif counts["teasing"] > 0:
        tension = max(0.0, round(tension * 0.75, 2))
        mood = "teasing"
    elif tension >= 65.0:
        mood = "heated"
    else:
        mood = "quiet" if sample_count < 2 else "teasing"

    tension = round(max(0.0, min(100.0, tension)), 2)
    suppress_jokes = mood in ("heated", "serious", "confession")
    silence_bias = mood == "heated" or tension >= 65.0
    return GroupMoodSnapshot(
        mood=mood,
        mood_label=MOOD_LABELS[mood],
        social_tension=tension,
        suppress_jokes=suppress_jokes,
        silence_bias=silence_bias,
        signals=counts,
        sample_count=sample_count,
        updated_at=int(now_ms),
    )


def format_group_mood_guidance(snapshot: GroupMoodSnapshot) -> str:
    """Format natural group atmosphere guidance without leaking internal numbers."""
    if snapshot.mood == "heated":
        return (
            f"当前群氛围偏向「{snapshot.mood_label}」且较为紧张：切勿玩梗、调侃或拱火；"
            "若无需插话请优先保持沉默，必要回应时保持克制冷静。"
        )
    if snapshot.mood == "serious":
        return f"当前群氛围「{snapshot.mood_label}」：认真倾听并聚焦正事，不要开玩笑或抖机灵。"
    if snapshot.mood == "confession":
        return f"当前群氛围偏感性/「{snapshot.mood_label}」：温和真诚回应，不要用玩笑敷衍。"
    if snapshot.mood == "banter":
        return f"当前群氛围偏「{snapshot.mood_label}」：注意分寸，避免过度刺激双方。"
    if snapshot.mood == "quiet":
        return f"当前群聊偏「{snapshot.mood_label}」：顺着话题自然接话，不强行刷屏。"
    return f"当前群氛围轻松偏「{snapshot.mood_label}」：可保持自然随和的节奏。"


def load_group_mood_snapshot(conn, scope: str) -> GroupMoodSnapshot | None:
    """Load persisted group mood snapshot if table exists."""
    if not conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name='yy_group_mood_snapshots'"
    ).fetchone():
        return None
    row = conn.execute(
        "SELECT * FROM yy_group_mood_snapshots WHERE scope=?", (scope,)
    ).fetchone()
    if row is None:
        return None
    mood = row["mood"]
    tension = float(row["social_tension"])
    return GroupMoodSnapshot(
        mood=mood,
        mood_label=MOOD_LABELS.get(mood, mood),
        social_tension=tension,
        suppress_jokes=mood in ("heated", "serious", "confession"),
        silence_bias=mood == "heated" or tension >= 65.0,
        signals=json.loads(row["signals_json"] or "{}"),
        sample_count=int(row["sample_count"]),
        updated_at=int(row["updated_at"]),
    )


def save_group_mood_snapshot(conn, scope: str, snapshot: GroupMoodSnapshot) -> None:
    """Persist computed group mood snapshot inside an active SQLite transaction or connection."""
    if not conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name='yy_group_mood_snapshots'"
    ).fetchone():
        return
    conn.execute(
        "INSERT INTO yy_group_mood_snapshots VALUES(?,?,?,?,?,?) "
        "ON CONFLICT(scope) DO UPDATE SET mood=excluded.mood,"
        "social_tension=excluded.social_tension,signals_json=excluded.signals_json,"
        "sample_count=excluded.sample_count,updated_at=excluded.updated_at",
        (
            scope,
            snapshot.mood,
            snapshot.social_tension,
            json.dumps(snapshot.signals, ensure_ascii=False, sort_keys=True),
            snapshot.sample_count,
            snapshot.updated_at,
        ),
    )
