"""Integer-millisecond media timeline, track coverage, and observation envelope contracts."""

from __future__ import annotations

import math
from dataclasses import dataclass
from typing import Any

TRACK_STATUSES = ("applicable", "not_applicable", "unknown")
OBSERVATION_STATUSES = (
    "observed",
    "uncertain",
    "unreadable",
    "missing",
    "model_unavailable",
    "model_failed",
    "time_unavailable",
    "not_applicable",
    "unknown",
)
COMPLETION_STATUSES = ("preview", "complete", "partial", "failed")
MAX_ROUNDING_TOLERANCE_MS = 100
BASELINE_WINDOW_MS = 20_000
BASELINE_FRAME_INTERVAL_MS = 2_000
MIN_WINDOW_FRAMES = 2
MAX_WINDOW_FRAMES = 12


def _validate_tolerance_ms(tolerance_ms: int) -> int:
    if (
        isinstance(tolerance_ms, bool)
        or not isinstance(tolerance_ms, int)
        or tolerance_ms < 0
        or tolerance_ms > MAX_ROUNDING_TOLERANCE_MS
    ):
        raise ValueError("ROUNDING_TOLERANCE_EXCEEDED")
    return tolerance_ms


@dataclass(frozen=True)
class TimeRangeMs:
    """Half-open integer-millisecond playback interval [start_ms, end_ms)."""

    start_ms: int
    end_ms: int

    def __post_init__(self) -> None:
        if (
            isinstance(self.start_ms, bool)
            or isinstance(self.end_ms, bool)
            or not isinstance(self.start_ms, int)
            or not isinstance(self.end_ms, int)
        ):
            raise ValueError("TimeRangeMs bounds must be integers")
        if self.start_ms < 0 or self.end_ms <= self.start_ms:
            raise ValueError(
                f"Invalid TimeRangeMs [{self.start_ms}, {self.end_ms})"
            )

    @classmethod
    def from_seconds(cls, start_s: float, end_s: float) -> TimeRangeMs:
        if (
            isinstance(start_s, bool)
            or isinstance(end_s, bool)
            or not isinstance(start_s, (int, float))
            or not isinstance(end_s, (int, float))
            or not math.isfinite(start_s)
            or not math.isfinite(end_s)
        ):
            raise ValueError("TimeRangeMs seconds must be finite numbers")
        return cls(start_ms=round(start_s * 1000), end_ms=round(end_s * 1000))

    @property
    def duration_ms(self) -> int:
        return self.end_ms - self.start_ms

    def to_list(self) -> list[int]:
        return [self.start_ms, self.end_ms]

    def to_seconds(self) -> list[float]:
        return [round(self.start_ms / 1000.0, 3), round(self.end_ms / 1000.0, 3)]

    def clamp(self, duration_ms: int) -> TimeRangeMs | None:
        if (
            isinstance(duration_ms, bool)
            or not isinstance(duration_ms, int)
            or duration_ms <= 0
        ):
            return None
        left = max(0, min(self.start_ms, duration_ms))
        right = max(0, min(self.end_ms, duration_ms))
        if right <= left:
            return None
        return TimeRangeMs(start_ms=left, end_ms=right)


def _coerce_range_ms(item: TimeRangeMs | tuple[int, int] | list[int]) -> TimeRangeMs:
    if isinstance(item, TimeRangeMs):
        return item
    if isinstance(item, (tuple, list)) and len(item) == 2:
        return TimeRangeMs(start_ms=item[0], end_ms=item[1])
    raise ValueError(f"Unsupported interval: {item!r}")


def merge_intervals_ms(
    intervals: list[TimeRangeMs | tuple[int, int] | list[int]]
    | tuple[TimeRangeMs | tuple[int, int] | list[int], ...],
    *,
    tolerance_ms: int = 0,
) -> list[TimeRangeMs]:
    """Sort and merge overlapping/adjacent intervals within bounded rounding tolerance."""
    tol = _validate_tolerance_ms(tolerance_ms)
    normalized = sorted(
        (_coerce_range_ms(item) for item in intervals),
        key=lambda seg: (seg.start_ms, seg.end_ms),
    )
    merged: list[TimeRangeMs] = []
    for seg in normalized:
        if not merged or seg.start_ms > merged[-1].end_ms + tol:
            merged.append(seg)
        else:
            merged[-1] = TimeRangeMs(
                start_ms=merged[-1].start_ms,
                end_ms=max(merged[-1].end_ms, seg.end_ms),
            )
    return merged


def compute_gaps_ms(
    target: TimeRangeMs,
    covered: list[TimeRangeMs | tuple[int, int] | list[int]]
    | tuple[TimeRangeMs | tuple[int, int] | list[int], ...],
    *,
    tolerance_ms: int = 0,
) -> list[TimeRangeMs]:
    """Return uncovered intervals inside target beyond bounded rounding tolerance."""
    tol = _validate_tolerance_ms(tolerance_ms)
    merged = merge_intervals_ms(covered, tolerance_ms=tol)
    clamped: list[TimeRangeMs] = []
    for seg in merged:
        left = max(target.start_ms, seg.start_ms)
        right = min(target.end_ms, seg.end_ms)
        if right > left:
            clamped.append(TimeRangeMs(start_ms=left, end_ms=right))
    gaps: list[TimeRangeMs] = []
    cursor = target.start_ms
    for seg in clamped:
        if seg.start_ms - cursor > tol:
            gaps.append(TimeRangeMs(start_ms=cursor, end_ms=seg.start_ms))
        cursor = max(cursor, seg.end_ms)
    if target.end_ms - cursor > tol:
        gaps.append(TimeRangeMs(start_ms=cursor, end_ms=target.end_ms))
    return gaps


def build_observation_envelope(
    *,
    planned_range_ms: list[int] | None,
    decoded_range_ms: list[int] | None,
    model_input: dict[str, Any],
    model_result: dict[str, Any],
    uncertainty: dict[str, Any],
) -> dict[str, Any]:
    """Separate planned scope, decoded media range, model input, result, and uncertainty."""
    return {
        "planned_range_ms": planned_range_ms,
        "decoded_range_ms": decoded_range_ms,
        "model_input": model_input,
        "model_result": model_result,
        "uncertainty": uncertainty,
    }


def evaluate_coverage(
    *,
    duration_ms: int | None,
    target_range_ms: TimeRangeMs | None,
    tracks: dict[str, dict[str, Any]],
    mode: str = "full",
    synthesis_done: bool = False,
    tolerance_ms: int = 0,
) -> dict[str, Any]:
    """Programmatically evaluate media coverage and completion without LLM discretion."""
    tol = _validate_tolerance_ms(tolerance_ms)
    if mode not in ("preview", "full"):
        raise ValueError(f"Invalid evaluation mode: {mode!r}")

    track_reports: dict[str, dict[str, Any]] = {}
    for name, spec in tracks.items():
        track_status = spec.get("status", "unknown")
        if track_status not in TRACK_STATUSES:
            raise ValueError(f"Invalid track status {track_status!r} for {name}")
        merged = merge_intervals_ms(spec.get("covered_ms") or (), tolerance_ms=tol)
        gaps = (
            compute_gaps_ms(target_range_ms, merged, tolerance_ms=tol)
            if (
                target_range_ms is not None
                and (
                    track_status == "applicable"
                    or (track_status == "unknown" and bool(spec.get("failed")))
                )
            )
            else []
        )
        covered_total_ms = sum(seg.duration_ms for seg in merged)
        track_reports[name] = {
            "status": track_status,
            "reason": str(spec.get("reason") or ""),
            "covered_ms": [seg.to_list() for seg in merged],
            "gaps_ms": [gap.to_list() for gap in gaps],
            "covered_total_ms": covered_total_ms,
            "valid_observations": int(spec.get("valid_observations", 0)),
        }

    applicable = [
        report for report in track_reports.values() if report["status"] == "applicable"
    ]
    has_unknown = any(report["status"] == "unknown" for report in track_reports.values())
    has_explicit_failure = any(bool(spec.get("failed")) for spec in tracks.values())
    has_any_valid = any(
        report["valid_observations"] > 0 for report in track_reports.values()
    )

    valid_duration = (
        isinstance(duration_ms, int)
        and not isinstance(duration_ms, bool)
        and duration_ms > 0
    )

    if mode == "preview":
        completion = "preview"
    elif (
        valid_duration
        and target_range_ms is not None
        and synthesis_done
        and applicable
        and not has_unknown
        and all(
            not report["gaps_ms"] and report["valid_observations"] > 0
            for report in applicable
        )
    ):
        completion = "complete"
    elif not applicable and has_explicit_failure and not has_any_valid:
        completion = "failed"
    else:
        completion = "partial"

    return {
        "mode": mode,
        "status": completion,
        "duration_ms": duration_ms,
        "target_range_ms": target_range_ms.to_list() if target_range_ms else None,
        "synthesis_done": bool(synthesis_done),
        "tolerance_ms": tol,
        "tracks": track_reports,
    }


def plan_full_baseline_windows(
    duration_ms: int | None,
    *,
    target_range_ms: TimeRangeMs | None = None,
    window_ms: int = BASELINE_WINDOW_MS,
    overlap_ms: int = 0,
    frame_interval_ms: int = BASELINE_FRAME_INTERVAL_MS,
) -> list[dict[str, Any]]:
    """Partition target timeline into contiguous integer-ms baseline windows covering to the end."""
    if isinstance(window_ms, bool) or not isinstance(window_ms, int) or window_ms <= 0:
        raise ValueError("INVALID_WINDOW_MS")
    if (
        isinstance(overlap_ms, bool)
        or not isinstance(overlap_ms, int)
        or overlap_ms < 0
        or overlap_ms >= window_ms // 2
    ):
        raise ValueError("INVALID_OVERLAP_MS")
    if (
        isinstance(frame_interval_ms, bool)
        or not isinstance(frame_interval_ms, int)
        or frame_interval_ms <= 0
    ):
        raise ValueError("INVALID_FRAME_INTERVAL_MS")

    valid_dur = (
        isinstance(duration_ms, int)
        and not isinstance(duration_ms, bool)
        and duration_ms > 0
    )
    if target_range_ms is None:
        if not valid_dur:
            frames = min(
                MAX_WINDOW_FRAMES,
                max(MIN_WINDOW_FRAMES, math.ceil(window_ms / frame_interval_ms)),
            )
            return [
                {
                    "index": 0,
                    "start_ms": 0,
                    "end_ms": window_ms,
                    "fetch_start_ms": 0,
                    "fetch_end_ms": window_ms,
                    "start": 0.0,
                    "end": round(window_ms / 1000.0, 3),
                    "frame_count": frames,
                    "unknown_duration": True,
                }
            ]
        target = TimeRangeMs(0, duration_ms)  # type: ignore[arg-type]
    else:
        target = (
            target_range_ms.clamp(duration_ms)  # type: ignore[arg-type]
            if valid_dur
            else target_range_ms
        )
        if target is None:
            return []

    windows: list[dict[str, Any]] = []
    cursor = target.start_ms
    idx = 0
    while cursor < target.end_ms:
        core_end = min(target.end_ms, cursor + window_ms)
        fetch_start = max(target.start_ms, cursor - overlap_ms) if idx > 0 else cursor
        span = core_end - fetch_start
        frames = (
            1
            if span <= 500
            else min(
                MAX_WINDOW_FRAMES,
                max(MIN_WINDOW_FRAMES, math.ceil(span / frame_interval_ms)),
            )
        )
        windows.append(
            {
                "index": idx,
                "start_ms": cursor,
                "end_ms": core_end,
                "fetch_start_ms": fetch_start,
                "fetch_end_ms": core_end,
                "start": round(fetch_start / 1000.0, 3),
                "end": round(core_end / 1000.0, 3),
                "frame_count": frames,
                "unknown_duration": False,
            }
        )
        cursor = core_end
        idx += 1
    return windows
