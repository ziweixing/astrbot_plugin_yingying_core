"""Per-person joke boundary detection with 14-day half-life decay."""

from __future__ import annotations

import re
import sqlite3
from dataclasses import dataclass
from typing import Literal
from uuid import uuid4

JOKE_HALF_LIFE_MS = 14 * 86_400_000
DO_NOT_JOKE_THRESHOLD = 40.0
RECALL_DELTA = 25.0
PUSHBACK_DELTA = 45.0

_PUSHBACK_RE = re.compile(
    r"(?:别拿我开玩笑|不要拿我开玩笑|别开这种玩笑|别开我玩笑|别调侃我|"
    r"别拿这事开玩笑|说正事(?:呢|呀|吧|了)?|认真(?:一点|点)|别嘻嘻哈哈|别瞎起哄)"
)


@dataclass(frozen=True)
class JokeBoundaryState:
    """Resolved boundary sensitivity for one (scope, subject_id) member."""

    scope: str
    subject_id: str
    sensitivity: float
    do_not_joke: bool
    recall_events: int
    pushback_events: int
    last_event_at: int


def detect_joke_pushback(text: str) -> bool:
    """Return True if member text explicitly objects to joking or asks to be serious."""
    return isinstance(text, str) and bool(_PUSHBACK_RE.search(text.strip()))


def decay_sensitivity(sensitivity: float, elapsed_ms: int) -> float:
    """Decay sensitivity exponentially with a 14-day half-life."""
    clamped = max(0.0, min(100.0, float(sensitivity)))
    if elapsed_ms <= 0 or clamped <= 0.0:
        return clamped
    decayed = clamped * (0.5 ** (float(elapsed_ms) / float(JOKE_HALF_LIFE_MS)))
    return 0.0 if decayed < 0.1 else round(decayed, 2)


def apply_boundary_signal(
    previous: JokeBoundaryState | None,
    *,
    scope: str,
    subject_id: str,
    event_kind: Literal["recall", "pushback"],
    now_ms: int,
) -> JokeBoundaryState:
    """Apply a message-recall or pushback event after decaying prior sensitivity."""
    if event_kind not in ("recall", "pushback"):
        raise ValueError("INVALID_BOUNDARY_EVENT")
    base_sens = 0.0
    recalls = 0
    pushbacks = 0
    if previous is not None:
        base_sens = decay_sensitivity(
            previous.sensitivity, max(0, int(now_ms) - previous.last_event_at)
        )
        recalls = previous.recall_events
        pushbacks = previous.pushback_events
    delta = RECALL_DELTA if event_kind == "recall" else PUSHBACK_DELTA
    new_sens = round(min(100.0, base_sens + delta), 2)
    if event_kind == "recall":
        recalls += 1
    else:
        pushbacks += 1
    return JokeBoundaryState(
        scope=scope,
        subject_id=subject_id,
        sensitivity=new_sens,
        do_not_joke=new_sens >= DO_NOT_JOKE_THRESHOLD,
        recall_events=recalls,
        pushback_events=pushbacks,
        last_event_at=int(now_ms),
    )


def format_joke_boundary_guidance(state: JokeBoundaryState) -> str:
    """Render strict behavioral guardrail for prompt injection without numeric scores."""
    if not state.do_not_joke:
        return ""
    return "注意分寸：对方此前对玩笑/撤回较为敏感，本次与对方交流禁止调侃、打趣或玩梗，请保持礼貌、认真的态度。"


def read_joke_boundary(
    conn: sqlite3.Connection, *, scope: str, subject_id: str, now_ms: int
) -> JokeBoundaryState:
    """Read live decayed joke-boundary state without mutating database state."""
    if not conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name='yy_joke_boundaries'"
    ).fetchone():
        return JokeBoundaryState(scope, subject_id, 0.0, False, 0, 0, int(now_ms))
    row = conn.execute(
        "SELECT * FROM yy_joke_boundaries WHERE scope=? AND subject_id=?",
        (scope, subject_id),
    ).fetchone()
    if row is None:
        return JokeBoundaryState(scope, subject_id, 0.0, False, 0, 0, int(now_ms))
    live_sens = decay_sensitivity(
        float(row["sensitivity"]), max(0, int(now_ms) - int(row["last_event_at"]))
    )
    return JokeBoundaryState(
        scope=scope,
        subject_id=subject_id,
        sensitivity=live_sens,
        do_not_joke=live_sens >= DO_NOT_JOKE_THRESHOLD,
        recall_events=int(row["recall_events"]),
        pushback_events=int(row["pushback_events"]),
        last_event_at=int(row["last_event_at"]),
    )


def _upsert_boundary(
    conn: sqlite3.Connection, state: JokeBoundaryState, *, now_ms: int
) -> None:
    if not conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name='yy_joke_boundaries'"
    ).fetchone():
        return
    conn.execute(
        "INSERT INTO yy_joke_boundaries VALUES(?,?,?,?,?,?,?,?,1,?) "
        "ON CONFLICT(scope, subject_id) DO UPDATE SET "
        "sensitivity=excluded.sensitivity, do_not_joke=excluded.do_not_joke, "
        "recall_events=excluded.recall_events, pushback_events=excluded.pushback_events, "
        "last_event_at=excluded.last_event_at, revision=yy_joke_boundaries.revision+1, "
        "updated_at=excluded.updated_at",
        (
            str(uuid4()),
            state.scope,
            state.subject_id,
            state.sensitivity,
            int(state.do_not_joke),
            state.recall_events,
            state.pushback_events,
            state.last_event_at,
            int(now_ms),
        ),
    )


def record_joke_boundary_signal(
    conn_or_repo,
    *,
    scope: str,
    subject_id: str,
    event_kind: Literal["recall", "pushback"],
    now_ms: int,
) -> JokeBoundaryState:
    """Persist one recall/pushback boundary signal on either a Connection or Repository."""
    if isinstance(conn_or_repo, sqlite3.Connection):
        prev = read_joke_boundary(
            conn_or_repo, scope=scope, subject_id=subject_id, now_ms=now_ms
        )
        updated = apply_boundary_signal(
            prev, scope=scope, subject_id=subject_id, event_kind=event_kind, now_ms=now_ms
        )
        _upsert_boundary(conn_or_repo, updated, now_ms=now_ms)
        return updated
    with conn_or_repo.transaction() as conn:
        prev = read_joke_boundary(conn, scope=scope, subject_id=subject_id, now_ms=now_ms)
        updated = apply_boundary_signal(
            prev, scope=scope, subject_id=subject_id, event_kind=event_kind, now_ms=now_ms
        )
        _upsert_boundary(conn, updated, now_ms=now_ms)
        return updated
