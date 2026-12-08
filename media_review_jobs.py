"""Batch C interruptible single-segment media review job manager, checkpointing, and lifecycle."""

from __future__ import annotations

import asyncio
from datetime import datetime
import hashlib
import inspect
import json
import re
from typing import Any
from uuid import NAMESPACE_URL, uuid5

from aiohttp import ClientError

from .contracts import ContextPacket, EvidenceRef, ModelRequest, ScopeKey
from .delivery import SpeechRequest
from .media_review import observe_media_segment, sound_coverage_ranges_ms
from .media_review_synthesis import (
    CHAPTER_SEGMENT_SIZE,
    _waveform_for_question,
    format_review_status_text,
    merge_entity_glossary,
    search_review_timeline,
    synthesize_media_chapter,
    synthesize_media_review,
)
from .media_timeline import (
    BASELINE_WINDOW_MS,
    TimeRangeMs,
    evaluate_coverage,
    plan_full_baseline_windows,
)
from .store import StoreError
from .temporal_media import TemporalInput

MEDIA_REVIEW_JOB_KIND = "media_review_step"
MEDIA_REVIEW_STEP_TTL_MS = 240_000
SYNTHESIS_MIN_LEASE_MS = 65_000
MAX_PROGRESSIVE_FOLLOWUPS = 8
MAX_SEGMENT_ATTEMPTS = 3
RETRY_BACKOFF_MS = 15_000
REINSPECT_MAX_WINDOWS = 2
REINSPECT_MAX_WINDOW_MS = BASELINE_WINDOW_MS
REINSPECT_REPLY_RESERVE_MS = 15_000
REINSPECT_MIN_WORK_MS = 5_000


def is_media_full_review_enabled(runtime) -> bool:
    """Return True only when QQ profile explicitly enables long/full media review."""
    profile = getattr(runtime, "release_profile", None)
    return bool(
        profile is not None
        and profile.version == "mvp0-plugin-qq-v1"
        and getattr(profile, "media_full_review_enabled", False)
    )


def is_media_full_review_on_share_enabled(runtime) -> bool:
    """Return True only when both full media review and share auto-enqueue are enabled."""
    profile = getattr(runtime, "release_profile", None)
    return is_media_full_review_enabled(runtime) and bool(
        getattr(profile, "media_full_review_on_share", False)
    )


def is_media_route_adaptive_enabled(runtime) -> bool:
    """Return True only when full media review and adaptive multi-route mode are enabled."""
    profile = getattr(runtime, "release_profile", None)
    return is_media_full_review_enabled(runtime) and (
        getattr(profile, "media_review_route_mode", "legacy") == "adaptive"
    )


def is_media_chapter_entities_enabled(runtime) -> bool:
    """Return True only when full media review and W4 cross-chapter entity & head/tail protection are enabled."""
    profile = getattr(runtime, "release_profile", None)
    return is_media_full_review_enabled(runtime) and bool(
        getattr(profile, "media_chapter_entities_enabled", False)
    )


def is_media_segment_parallel_tracks_enabled(runtime) -> bool:
    """Return True only when full media review and W4 pre-analysis/acoustic short-circuit are enabled."""
    profile = getattr(runtime, "release_profile", None)
    return is_media_full_review_enabled(runtime) and bool(
        getattr(profile, "media_segment_parallel_tracks_enabled", False)
    )


def has_media_review_tables(conn) -> bool:
    """Check whether migration 051 tables exist in the connected SQLite database."""
    rows = conn.execute(
        "SELECT COUNT(*) FROM sqlite_master WHERE type='table' "
        "AND name IN ('yy_media_review_jobs','yy_media_review_segments')"
    ).fetchone()
    return bool(rows and rows[0] == 2)


MAX_SUPPLEMENTAL_OBSERVATIONS_PER_REVIEW = 32
_RAW_MEDIA_FIELDS = frozenset(
    {"raw_observation", "bytes", "original", "data_url", "image_url", "video_url"}
)


def has_media_review_observations_table(conn) -> bool:
    """Check whether migration 052 incremental observation table exists."""
    return bool(
        conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='yy_media_review_observations'"
        ).fetchone()
    )


def _has_review_interest_columns(conn) -> bool:
    cols = {
        col[1] for col in conn.execute("PRAGMA table_info(yy_media_review_jobs)").fetchall()
    }
    return "desire_id" in cols and "interest_task_id" in cols


def _sanitize_supplemental_result(value: Any) -> Any:
    """Strip any raw media bytes, base64 URLs, or internal raw blobs before SQLite persistence."""
    if isinstance(value, (bytes, bytearray)):
        return None
    if isinstance(value, dict):
        cleaned: dict[str, Any] = {}
        for k, v in value.items():
            if k in _RAW_MEDIA_FIELDS or isinstance(v, (bytes, bytearray)):
                continue
            if isinstance(v, str) and v.startswith(("data:image/", "data:video/", "data:audio/")):
                continue
            cleaned[k] = _sanitize_supplemental_result(v)
        return cleaned
    if isinstance(value, list):
        return [
            _sanitize_supplemental_result(item)
            for item in value
            if not isinstance(item, (bytes, bytearray))
        ]
    return value


def _supplemental_dedup_key(
    review_id: str,
    r_start: int,
    r_end: int,
    visual_mode: str,
    frame_count: int,
    crop: tuple[int, int, int, int] | None,
    video_include_audio: bool,
    question: str,
    window_ranges: list[tuple[int, int]] | tuple[tuple[int, int], ...] | None = None,
    track_focus: str | None = None,
) -> str:
    norm_q = " ".join((question or "").strip().lower().split())
    norm_crop = list(crop) if crop else None
    norm_wins = [[int(w[0]), int(w[1])] for w in window_ranges] if window_ranges else [[int(r_start), int(r_end)]]
    payload = [
        review_id,
        int(r_start),
        int(r_end),
        str(visual_mode or "frames"),
        int(frame_count),
        norm_crop,
        bool(video_include_audio),
        norm_q,
        norm_wins,
    ]
    if track_focus is not None:
        payload.append(track_focus)
    return "supp:" + hashlib.sha256(_json_compact(payload).encode("utf-8")).hexdigest()[:40]


def media_full_review_metadata() -> dict[str, dict[str, Any]]:
    """Export SettingsView schema metadata for Batch C media full review switches."""
    return {
        "media_full_review_enabled": {
            "key": "media_full_review_enabled",
            "title": "完整视频与音频理解",
            "description": "默认关闭；开启后允许后台按分段检查点持续看完/听完较长视频或音频，并在重启/超时后只补缺口。",
            "type": "boolean",
            "default": False,
            "qq_only": True,
        },
        "media_full_review_on_share": {
            "key": "media_full_review_on_share",
            "title": "分享视频自动深入审阅",
            "description": "默认关闭；仅在开启「完整视频与音频理解」后生效，用于允许对符合条件的长分享自动启动后台全片审阅。",
            "type": "boolean",
            "default": False,
            "depends_on": ["media_full_review_enabled"],
            "qq_only": True,
        },
    }


def media_w4_metadata() -> dict[str, dict[str, Any]]:
    """Export SettingsView schema metadata for W4 media understanding 2.0 switches."""
    return {
        "media_chapter_entities_enabled": {
            "key": "media_chapter_entities_enabled",
            "title": "跨章实体词表与首尾不可裁剪保护",
            "description": "默认关闭；开启后章节合成提取跨章角色/实体词表并过滤跨窗重复 ASR 幻觉，紧凑重试优先保留首尾及补看章节。",
            "type": "boolean",
            "default": False,
            "depends_on": ["media_full_review_enabled"],
            "qq_only": True,
        },
        "media_segment_parallel_tracks_enabled": {
            "key": "media_segment_parallel_tracks_enabled",
            "title": "单窗预分析抽帧与声学提速",
            "description": "默认关闭；开启后先跑零 Token FFmpeg 切点/冻结预分析自适应选帧（冻结段缩帧），并对纯静音/纯 BGM 段短路跳过无效 ASR。",
            "type": "boolean",
            "default": False,
            "depends_on": ["media_full_review_enabled"],
            "qq_only": True,
        },
    }


def media_route_metadata() -> dict[str, dict[str, Any]]:
    """Export SettingsView schema metadata for Batch B adaptive route selection."""
    return {
        "media_review_route_mode": {
            "key": "media_review_route_mode",
            "title": "深看路线选择模式",
            "description": "默认 legacy（沿用现有多原帧流程）；设 adaptive 后允许按问题在多原帧、编号拼图与原生短片间自动切换。",
            "type": "select",
            "options": ["legacy", "adaptive"],
            "default": "legacy",
            "depends_on": ["media_full_review_enabled"],
            "qq_only": True,
        }
    }


def _cutoff_seq(conn) -> int:
    row = conn.execute(
        "SELECT COALESCE((SELECT cutoff_seq FROM yy_memory_reset WHERE id=1), 0)"
    ).fetchone()
    return int(row[0] or 0) if row else 0


def _json_compact(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"))


def _public_segment_result(raw: str) -> dict[str, Any] | None:
    if not raw:
        return None
    result = json.loads(raw)
    result.pop("raw_observation", None)
    return result


_VIDEO_CLIP_INTENT = re.compile(
    r"动作|顺序|先后|回头|声画|同步|谁先|连续",
    re.IGNORECASE,
)


def _select_visual_route(
    prior_result: dict[str, Any] | None,
    *,
    next_attempts: int,
    adaptive: bool,
    has_video_binding: bool,
    has_vision_binding: bool,
    request_text: str = "",
) -> tuple[str, bool]:
    """Select visual observation route for this attempt without exceeding lease budgets."""
    if not adaptive:
        return "frames", False
    prior = prior_result or {}
    prior_visual = prior.get("visual") or {}
    prior_mode = str(prior_visual.get("visual_mode") or "frames")
    prior_status = str(prior_visual.get("status") or "")
    if next_attempts > 1 and prior_status in ("model_timeout", "model_failed", "time_unavailable"):
        if prior_mode == "frames":
            return ("contact_sheet" if has_vision_binding else "frames"), False
        if prior_mode == "video_clip":
            return ("contact_sheet" if has_vision_binding else "frames"), False
        if prior_mode == "contact_sheet":
            return "frames", False
    if next_attempts == 1 and has_video_binding and _VIDEO_CLIP_INTENT.search(request_text or ""):
        return "video_clip", True
    return "frames", False


def _clip_reinspection(re_obs: dict[str, Any], r_start: int, r_end: int) -> dict[str, Any]:
    """Intersect reinspection evidence (frames, waveform, facts) with [r_start, r_end)."""
    visual = dict(re_obs.get("visual") or {})
    if isinstance(visual.get("frame_times_ms"), list):
        visual["frame_times_ms"] = [
            int(t) for t in visual["frame_times_ms"] if r_start <= int(t) < r_end
        ]
        if len(visual["frame_times_ms"]) >= 2:
            visual["max_frame_gap_ms"] = max(
                b - a for a, b in zip(visual["frame_times_ms"], visual["frame_times_ms"][1:])
            )
        elif len(visual["frame_times_ms"]) == 1:
            visual["max_frame_gap_ms"] = max(0, r_end - r_start)
        else:
            visual["max_frame_gap_ms"] = None

    sound = dict(re_obs.get("sound") or {})
    if sound.get("waveform"):
        sound["waveform"] = _waveform_for_question(sound["waveform"], (r_start, r_end))
    clip_rng = sound.get("clip_range_ms")
    if isinstance(clip_rng, (list, tuple)) and len(clip_rng) == 2:
        left = max(int(clip_rng[0]), r_start)
        right = min(int(clip_rng[1]), r_end)
        sound["clip_range_ms"] = [left, right] if right > left else None

    dialogue = dict(re_obs.get("dialogue") or {})
    dlg_rng = dialogue.get("clip_range_ms")
    if isinstance(dlg_rng, (list, tuple)) and len(dlg_rng) == 2:
        left = max(int(dlg_rng[0]), r_start)
        right = min(int(dlg_rng[1]), r_end)
        dialogue["clip_range_ms"] = [left, right] if right > left else None

    hard_subtitles = re_obs.get("hard_subtitles")
    if isinstance(hard_subtitles, dict):
        hard_subtitles = dict(hard_subtitles)
        if isinstance(hard_subtitles.get("frame_times_ms"), list):
            hard_subtitles["frame_times_ms"] = [
                int(t) for t in hard_subtitles["frame_times_ms"] if r_start <= int(t) < r_end
            ]

    facts: list[dict[str, Any]] = []
    for fact in re_obs.get("facts") or ():
        rng = fact.get("range_ms")
        if isinstance(rng, (list, tuple)) and len(rng) == 2:
            left = max(int(rng[0]), r_start)
            right = min(int(rng[1]), r_end)
            if right <= left:
                continue
            clipped_fact = {**fact, "range_ms": [left, right]}
        else:
            clipped_fact = dict(fact)
        if isinstance(clipped_fact.get("frame_times_ms"), list):
            clipped_fact["frame_times_ms"] = [
                int(t) for t in clipped_fact["frame_times_ms"] if r_start <= int(t) < r_end
            ]
        facts.append(clipped_fact)

    return {
        "planned_range_ms": [r_start, r_end],
        "decoded_range_ms": re_obs.get("decoded_range_ms"),
        "status": re_obs.get("status"),
        "visual": visual,
        "dialogue": dialogue,
        "sound": sound,
        "hard_subtitles": hard_subtitles,
        "facts": facts,
    }


def _aggregate_reinspections(
    window_items: list[dict[str, Any]],
    seg_indices: list[int],
    r_start: int,
    r_end: int,
    *,
    window_ranges_ms: list[list[int]] | None = None,
) -> dict[str, Any]:
    """Merge up to 2 foreground reinspection sub-windows into one intersected summary."""
    obs_items = [w for w in window_items if w.get("status") == "observed"]
    status = "observed" if obs_items else (window_items[0].get("status") or "unknown")
    dec_ranges = [
        w["decoded_range_ms"]
        for w in obs_items
        if isinstance(w.get("decoded_range_ms"), (list, tuple)) and len(w["decoded_range_ms"]) == 2
    ]
    decoded_range_ms = (
        [min(int(d[0]) for d in dec_ranges), max(int(d[1]) for d in dec_ranges)]
        if dec_ranges
        else None
    )

    vis_frames = sorted(
        {
            int(t)
            for w in window_items
            for t in ((w.get("visual") or {}).get("frame_times_ms") or ())
        }
    )
    vis_obs = [
        str((w.get("visual") or {}).get("observation") or "").strip()
        for w in window_items
        if (w.get("visual") or {}).get("status") == "observed"
    ]
    vis_statuses = [(w.get("visual") or {}).get("status") for w in window_items if w.get("visual")]
    vis_modes = [
        str((w.get("visual") or {}).get("visual_mode") or "frames")
        for w in window_items
        if w.get("visual")
    ]
    vis_status = (
        "observed"
        if "observed" in vis_statuses
        else (vis_statuses[0] if vis_statuses else "unknown")
    )
    visual = {
        "status": vis_status,
        "observation": "\n".join(x for x in vis_obs if x),
        "visual_mode": vis_modes[-1] if vis_modes else "frames",
        "frame_times_ms": vis_frames,
        "max_frame_gap_ms": (
            max(b - a for a, b in zip(vis_frames, vis_frames[1:]))
            if len(vis_frames) >= 2
            else (max(0, r_end - r_start) if len(vis_frames) == 1 else None)
        ),
    }

    dlg_texts = [
        str((w.get("dialogue") or {}).get("text") or "").strip()
        for w in window_items
        if (w.get("dialogue") or {}).get("status") == "observed"
    ]
    dlg_sources = [
        (w.get("dialogue") or {}).get("source")
        for w in window_items
        if (w.get("dialogue") or {}).get("status") == "observed" and (w.get("dialogue") or {}).get("source")
    ]
    dlg_statuses = [(w.get("dialogue") or {}).get("status") for w in window_items if w.get("dialogue")]
    dlg_status = (
        "observed"
        if "observed" in dlg_statuses
        else (dlg_statuses[0] if dlg_statuses else "unknown")
    )
    dialogue = {
        "source": dlg_sources[0] if dlg_sources else "none",
        "status": dlg_status,
        "text": "\n".join(x for x in dlg_texts if x),
        "clip_range_ms": [r_start, r_end] if dlg_status == "observed" else None,
    }

    snd_obs = [
        str((w.get("sound") or {}).get("observation") or "").strip()
        for w in window_items
        if (w.get("sound") or {}).get("status") == "observed"
    ]
    snd_statuses = [(w.get("sound") or {}).get("status") for w in window_items if w.get("sound")]
    snd_status = (
        "observed"
        if "observed" in snd_statuses
        else (snd_statuses[0] if snd_statuses else "unknown")
    )
    waveforms = [
        (w.get("sound") or {}).get("waveform")
        for w in window_items
        if isinstance((w.get("sound") or {}).get("waveform"), dict)
    ]
    merged_wf: dict[str, Any] | None = None
    if any(wf.get("status") == "measured" for wf in waveforms):
        merged_wf = {"status": "measured"}
        for key in (
            "coverage_ranges_ms",
            "unmeasured_ranges_ms",
            "padding_ranges_ms",
            "silence_ranges_ms",
            "non_silent_ranges_ms",
        ):
            items: list[list[int]] = []
            for wf in waveforms:
                if wf.get("status") == "measured":
                    items.extend(list(r) for r in (wf.get(key) or ()))
            items.sort(key=lambda r: (r[0], r[1]))
            merged_wf[key] = items
        merged_wf["tones"] = sorted(
            [t for wf in waveforms if wf.get("status") == "measured" for t in (wf.get("tones") or ())],
            key=lambda t: (t.get("start_ms", 0), t.get("end_ms", 0)),
        )
    elif waveforms:
        merged_wf = waveforms[0]

    sound: dict[str, Any] = {
        "status": snd_status,
        "observation": "\n".join(x for x in snd_obs if x),
        "clip_range_ms": [r_start, r_end] if snd_status == "observed" else None,
        "padding_silence_separate": True,
    }
    if merged_wf is not None:
        sound["waveform"] = merged_wf

    hs_items = [w.get("hard_subtitles") for w in window_items if isinstance(w.get("hard_subtitles"), dict)]
    hard_subtitles = None
    if hs_items:
        hs_texts = [str(h.get("text") or "").strip() for h in hs_items if h.get("status") == "observed"]
        hs_frames = sorted({int(t) for h in hs_items for t in (h.get("frame_times_ms") or ())})
        hard_subtitles = {
            "status": "observed" if any(h.get("status") == "observed" for h in hs_items) else hs_items[0].get("status"),
            "text": "\n".join(x for x in hs_texts if x),
            "crop": hs_items[0].get("crop"),
            "frame_times_ms": hs_frames,
        }

    facts = [fact for w in window_items for fact in (w.get("facts") or ())]
    return {
        "segment_index": seg_indices[0],
        "segment_indices": seg_indices,
        "planned_range_ms": [r_start, r_end],
        "window_ranges_ms": window_ranges_ms
        or [list(w["planned_range_ms"]) for w in window_items if w.get("planned_range_ms")],
        "decoded_range_ms": decoded_range_ms,
        "status": status,
        "visual": visual,
        "dialogue": dialogue,
        "sound": sound,
        "hard_subtitles": hard_subtitles,
        "facts": facts,
        "windows": window_items,
    }


class MediaReviewManager:
    """Durable, scope-isolated, interruptible single-segment background media review coordinator."""

    def __init__(self, runtime) -> None:
        self.runtime = runtime

    @property
    def repo(self):
        return self.runtime.repository

    @property
    def clock(self):
        return self.runtime.clock

    def _uses_progressive_review(self, review, *, synthesis_done=False):
        return review["mode"] == "full" and not synthesis_done and is_media_route_adaptive_enabled(self.runtime)

    def _format_review(self, conn, job_row, *, include_segments: bool = True) -> dict[str, Any]:
        segs = conn.execute(
            "SELECT * FROM yy_media_review_segments WHERE review_id=? ORDER BY segment_index ASC",
            (job_row["id"],),
        ).fetchall()
        keys = set(job_row.keys())
        out = {
            "id": job_row["id"],
            "revision": job_row["revision"],
            "scope": job_row["scope"],
            "account_id": job_row["account_id"],
            "source_evidence_id": job_row["source_evidence_id"],
            "source_evidence_revision": job_row["source_evidence_revision"],
            "desire_id": job_row["desire_id"] if "desire_id" in keys else None,
            "interest_task_id": job_row["interest_task_id"] if "interest_task_id" in keys else None,
            "media_platform": job_row["media_platform"],
            "media_key": job_row["media_key"],
            "media_version": job_row["media_version"],
            "request_text": job_row["request_text"],
            "mode": job_row["mode"],
            "target_start_ms": job_row["target_start_ms"],
            "target_end_ms": job_row["target_end_ms"],
            "duration_ms": job_row["duration_ms"],
            "window_ms": job_row["window_ms"],
            "detect_hard_subtitles": bool(job_row["detect_hard_subtitles"]),
            "status": job_row["status"],
            "reason_code": job_row["reason_code"],
            "plan_version": job_row["plan_version"],
            "coverage": json.loads(job_row["coverage_json"] or "{}"),
            "synthesis": json.loads(job_row["synthesis_json"]) if job_row["synthesis_json"] else None,
            "notify_on_complete": bool(job_row["notify_on_complete"]),
            "notified_speech_id": job_row["notified_speech_id"],
            "total_segments": len(segs),
            "observed_segments": sum(1 for s in segs if s["status"] == "observed"),
            "created_at": job_row["created_at"],
            "updated_at": job_row["updated_at"],
        }
        out["status_text"] = format_review_status_text(out)
        if (
            include_segments and self._uses_progressive_review(job_row)
            and job_row["status"] != "source_invalidated"
        ):
            checkpoints_out: list[dict[str, Any]] = []
            for row in self._chapter_rows(conn, job_row["id"]):
                if not row["result_json"]:
                    continue
                ch_dict = json.loads(row["result_json"])
                keys = row.keys()
                if "entities_json" in keys and row["entities_json"] and not ch_dict.get("entities"):
                    try:
                        parsed_ent = json.loads(row["entities_json"])
                        if isinstance(parsed_ent, list) and parsed_ent:
                            ch_dict["entities"] = parsed_ent
                    except ValueError:
                        pass
                if "preserve_priority" in keys and row["preserve_priority"]:
                    ch_dict["preserve_priority"] = 1
                checkpoints_out.append(ch_dict)
            out["chapter_checkpoints"] = checkpoints_out
        if include_segments:
            out["segments"] = [
                {
                    "id": s["id"],
                    "segment_index": s["segment_index"],
                    "start_ms": s["start_ms"],
                    "end_ms": s["end_ms"],
                    "fetch_start_ms": s["fetch_start_ms"],
                    "fetch_end_ms": s["fetch_end_ms"],
                    "frame_count": s["frame_count"],
                    "status": s["status"],
                    "attempts": s["attempts"],
                    "next_retry_at": s["next_retry_at"],
                    "error_code": s["error_code"],
                    "tracks": json.loads(s["tracks_json"] or "{}"),
                    "result": _public_segment_result(s["result_json"]),
                }
                for s in segs
            ]
            supplemental: list[dict[str, Any]] = []
            if (
                job_row["status"] != "source_invalidated"
                and has_media_review_observations_table(conn)
            ):
                obs_rows = conn.execute(
                    "SELECT * FROM yy_media_review_observations "
                    "WHERE review_id=? AND status='observed' ORDER BY created_at ASC, id ASC",
                    (job_row["id"],),
                ).fetchall()
                for o in obs_rows:
                    supplemental.append(
                        {
                            "id": o["id"],
                            "segment_index": o["segment_index"],
                            "range_ms": [int(o["start_ms"]), int(o["end_ms"])],
                            "visual_mode": o["visual_mode"],
                            "frame_count": int(o["frame_count"]),
                            "crop": json.loads(o["crop_json"]) if o["crop_json"] else None,
                            "video_include_audio": bool(o["video_include_audio"]),
                            "question": o["question"],
                            "result": json.loads(o["result_json"]) if o["result_json"] else {},
                            "created_at": o["created_at"],
                        }
                    )
            out["supplemental_observations"] = supplemental
        return out

    def _chapter_rows(self, conn, review_id):
        return conn.execute(
            "SELECT * FROM yy_media_review_chapters WHERE review_id=? ORDER BY chapter_index",
            (review_id,),
        ).fetchall()

    def _progressive_step(self, conn, review, *, now):
        """Plan one chapter, first-pass window, targeted revisit, or final synthesis."""
        review_id = review["id"]
        remaining = self.runtime.gateway.remaining_http_attempts(conn=conn, now=now)
        chapters = self._chapter_rows(conn, review_id)
        chapter_indices = {row["chapter_index"] for row in chapters}
        segments = conn.execute(
            "SELECT * FROM yy_media_review_segments WHERE review_id=? ORDER BY segment_index",
            (review_id,),
        ).fetchall()
        pending = next(
            (seg for seg in segments if seg["status"] == "pending" and seg["attempts"] < MAX_SEGMENT_ATTEMPTS),
            None,
        )
        have_evidence = any(
            seg["status"] == "observed" or json.loads(seg["result_json"] or "{}").get("status") == "observed"
            for seg in segments
        )
        final_reserve = 2  # One synthesis call and one retry if the provider times out.
        if remaining is None or remaining > final_reserve:
            for first in range(0, len(segments), CHAPTER_SEGMENT_SIZE):
                group = segments[first:first + CHAPTER_SEGMENT_SIZE]
                index = group[0]["segment_index"] // CHAPTER_SEGMENT_SIZE
                if index in chapter_indices or any(seg["status"] == "pending" for seg in group):
                    continue
                return "chapter", (index, group)
        scan_cost = 2 + int(bool(review["detect_hard_subtitles"]))
        if pending is not None and (remaining is None or remaining >= scan_cost + final_reserve):
            return "run_segment", pending
        if pending is None and (remaining is None or remaining >= 2 + final_reserve):
            revisit = self._progressive_followup(chapters, segments)
            if revisit is not None:
                return "followup", revisit
        if have_evidence:
            return "synthesize", None
        return "finalize", None

    @staticmethod
    def _progressive_followup(chapters, segments):
        if not segments or sum(row["followup_done"] for row in chapters) >= MAX_PROGRESSIVE_FOLLOWUPS:
            return None
        by_index = {seg["segment_index"]: seg for seg in segments}
        # Prioritize the final and opening chapters for short visual gaps, then model-selected questions.
        preferred = [chapters[-1], *chapters[:-1]] if chapters else []
        for row in preferred:
            if row["followup_done"]:
                continue
            index = row["chapter_index"]
            chapter = json.loads(row["result_json"] or "{}")
            candidate = chapter.get("followup") or {}
            segment = by_index.get(candidate.get("segment_index"))
            if segment is not None:
                return index, segment, candidate
            if index not in (0, segments[-1]["segment_index"] // CHAPTER_SEGMENT_SIZE):
                continue
            boundary = segments[0] if index == 0 else segments[-1]
            result = json.loads(boundary["result_json"] or "{}")
            visual = result.get("visual") or {}
            if (result.get("tracks") or {}).get("video") == "applicable" and (
                visual.get("status") != "observed" or visual.get("low_detail_needs_closeup")
            ):
                return index, boundary, {
                    "focus": "visual_detail",
                    "question": "核对边界画面中出现的人物、动作、道具和可辨认的文字。保留看不清的部分。",
                }
        return None

    def _enqueue_step_job(
        self,
        conn,
        *,
        review_id: str,
        scope: str,
        due_at: int,
        step_seq: int,
        exclude_job_id: str | None = None,
    ) -> None:
        if exclude_job_id is not None:
            existing_pending = conn.execute(
                "SELECT 1 FROM yy_jobs WHERE kind=? AND payload_ref=? AND id!=? AND state IN ('pending','claimed') LIMIT 1",
                (MEDIA_REVIEW_JOB_KIND, review_id, exclude_job_id),
            ).fetchone()
        else:
            existing_pending = conn.execute(
                "SELECT 1 FROM yy_jobs WHERE kind=? AND payload_ref=? AND state IN ('pending','claimed') LIMIT 1",
                (MEDIA_REVIEW_JOB_KIND, review_id),
            ).fetchone()
        if existing_pending is not None:
            return
        dedup_key = f"media-review-step:{review_id}:{step_seq}:{due_at}"
        job_id = str(uuid5(NAMESPACE_URL, "yingying:" + dedup_key))
        now = self.clock()
        conn.execute(
            "INSERT INTO yy_jobs("
            "id,revision,created_at,updated_at,kind,scope,dedup_key,payload_ref,priority,state,due_at"
            ") VALUES(?,1,?,?,?,?,?,?,55,'pending',?) ON CONFLICT(dedup_key) DO NOTHING",
            (job_id, now, now, MEDIA_REVIEW_JOB_KIND, scope, dedup_key, review_id, due_at),
        )

    def _compute_review_coverage(
        self,
        conn,
        *,
        review_row,
        synthesis_done: bool = False,
    ) -> tuple[dict[str, Any], str]:
        segs = conn.execute(
            "SELECT * FROM yy_media_review_segments WHERE review_id=? ORDER BY segment_index ASC",
            (review_row["id"],),
        ).fetchall()
        dur_ms = review_row["duration_ms"]
        t_start = int(review_row["target_start_ms"] or 0)
        t_end = review_row["target_end_ms"]
        if t_end is None and isinstance(dur_ms, int) and dur_ms > 0:
            t_end = dur_ms
        target_range = (
            TimeRangeMs(t_start, t_end)
            if (isinstance(t_end, int) and t_end > t_start)
            else None
        )

        video_unknown = False
        video_app = False
        video_cov: list[list[int]] = []
        video_valid = 0
        video_failed = False

        audio_unknown = False
        audio_app = False
        audio_cov: list[list[int]] = []
        audio_valid = 0
        audio_failed = False

        dlg_unknown = False
        dlg_app = False
        dlg_cov: list[list[int]] = []
        dlg_valid = 0
        dlg_failed = False

        for seg in segs:
            tracks = json.loads(seg["tracks_json"] or "{}")
            result = json.loads(seg["result_json"]) if seg["result_json"] else {}
            st = seg["status"]
            span = [seg["start_ms"], seg["end_ms"]]
            if st in ("failed", "timeout", "source_invalidated"):
                video_failed = True
                audio_failed = True
                dlg_failed = True
                if not tracks:
                    video_unknown = True
                    audio_unknown = True
                    dlg_unknown = True
                    continue

            if tracks.get("video") == "unknown":
                video_unknown = True
            elif tracks.get("video") == "applicable":
                video_app = True
                vis = result.get("visual") or {}
                if vis.get("status") == "observed":
                    dec = result.get("decoded_range_ms") or span
                    video_cov.append(dec)
                    video_valid += 1

            if tracks.get("audio") == "unknown":
                audio_unknown = True
            elif tracks.get("audio") == "applicable":
                audio_app = True
                snd = result.get("sound") or {}
                ranges = sound_coverage_ranges_ms(snd)
                audio_cov.extend(ranges)
                audio_valid += bool(ranges)

            if (
                tracks.get("audio") == "applicable"
                or tracks.get("subtitle") == "applicable"
                or (review_row["detect_hard_subtitles"] and tracks.get("video") == "applicable")
            ):
                dlg_app = True
            if tracks.get("audio") == "unknown" and tracks.get("subtitle") == "unknown":
                dlg_unknown = True

            dlg = result.get("dialogue") or {}
            hs = result.get("hard_subtitles") or {}
            dec = result.get("decoded_range_ms") or span
            if dlg.get("source") in ("timed_subtitles", "embedded_subtitles") and dlg.get("status") == "observed":
                checked_asr = dlg.get("asr_clip_range_ms")
                if checked_asr and len(checked_asr) == 2:
                    dlg_cov.append(checked_asr)
                if not dlg.get("subtitle_gaps_ms") or (
                    dlg.get("subtitle_track_covered")
                    and sound_coverage_ranges_ms(result.get("sound"))
                ):
                    dlg_cov.append(dec)
                else:
                    dlg_cov.extend(dlg.get("covered_ms") or ())
                dlg_valid += 1
            elif dlg.get("source") == "asr" and dlg.get("status") == "observed" and dlg.get("clip_range_ms"):
                dlg_cov.append(dlg["clip_range_ms"])
                dlg_valid += 1
            elif hs.get("status") == "observed":
                dlg_cov.append(dec)
                dlg_valid += 1

        track_specs = {
            "video": {
                "status": "unknown" if video_unknown else ("applicable" if video_app else "not_applicable"),
                "covered_ms": video_cov,
                "valid_observations": video_valid,
                "failed": video_failed,
            },
            "audio": {
                "status": "unknown" if audio_unknown else ("applicable" if audio_app else "not_applicable"),
                "covered_ms": audio_cov,
                "valid_observations": audio_valid,
                "failed": audio_failed,
            },
            "dialogue": {
                "status": "unknown" if dlg_unknown else ("applicable" if dlg_app else "not_applicable"),
                "covered_ms": dlg_cov,
                "valid_observations": dlg_valid,
                "failed": dlg_failed,
            },
        }
        cov = evaluate_coverage(
            duration_ms=dur_ms,
            target_range_ms=target_range,
            tracks=track_specs,
            mode="full",
            synthesis_done=synthesis_done or bool(review_row["synthesis_json"]),
            tolerance_ms=100,
        )
        return cov, cov["status"]

    def _invalidate_in_conn(self, conn, *, review_id: str, reason: str, now: int) -> None:
        has_interest_cols = _has_review_interest_columns(conn)
        sel_cols = "scope,media_key,interest_task_id" if has_interest_cols else "scope,media_key"
        meta = conn.execute(
            f"SELECT {sel_cols} FROM yy_media_review_jobs WHERE id=?",
            (review_id,),
        ).fetchone()
        conn.execute(
            "UPDATE yy_media_review_jobs SET status='source_invalidated',reason_code=?,coverage_json='{}',synthesis_json='',"
            "revision=revision+1,updated_at=? WHERE id=?",
            (reason, now, review_id),
        )
        conn.execute(
            "UPDATE yy_media_review_segments SET status='source_invalidated',tracks_json='{}',result_json='',updated_at=? "
            "WHERE review_id=?",
            (now, review_id),
        )
        if has_media_review_observations_table(conn):
            conn.execute(
                "UPDATE yy_media_review_observations SET status='source_invalidated',result_json='',question='',updated_at=? "
                "WHERE review_id=?",
                (now, review_id),
            )
        if has_interest_cols and meta is not None and meta["interest_task_id"]:
            tid = meta["interest_task_id"]
            conn.execute(
                "UPDATE yy_tasks SET state=CASE WHEN state IN ('succeeded','failed','cancelled','expired') THEN state ELSE 'cancelled' END,"
                "source_invalidated=1,revision=revision+1,updated_at=? WHERE id=?",
                (now, tid),
            )
            conn.execute(
                "UPDATE yy_task_steps SET state='cancelled' WHERE task_id=? AND state IN ('prepared','running')",
                (tid,),
            )
            conn.execute(
                "UPDATE yy_desires SET active_task_id=NULL,state=CASE WHEN state='active' THEN 'later' ELSE state END,"
                "revision=revision+1,updated_at=? WHERE active_task_id=?",
                (now, tid),
            )
        conn.execute(
            "UPDATE yy_jobs SET state='cancelled',reason_code=?,revision=revision+1,updated_at=? "
            "WHERE kind=? AND payload_ref=? AND state IN ('pending','claimed')",
            (reason, now, MEDIA_REVIEW_JOB_KIND, review_id),
        )
        share_visits = getattr(self.runtime, "share_visits", None)
        if meta is not None and share_visits is not None and hasattr(share_visits, "clear_review_subtitles_cache"):
            share_visits.clear_review_subtitles_cache(meta["scope"], meta["media_key"])

    def submit_review(
        self,
        *,
        scope: str,
        account_id: str,
        source_evidence_id: str,
        media_platform: str,
        media_key: str,
        media_version: str = "",
        request_text: str = "",
        duration_ms: int | None = None,
        mode: str = "full",
        target_range_ms: TimeRangeMs | None = None,
        window_ms: int = BASELINE_WINDOW_MS,
        detect_hard_subtitles: bool = False,
        notify_on_complete: bool = False,
        plan_version: str = "v1",
        desire_id: str | None = None,
        interest_task_id: str | None = None,
    ) -> dict[str, Any]:
        """Submit or idempotently reuse a scope-isolated interruptible long media review."""
        if not is_media_full_review_enabled(self.runtime):
            raise StoreError("MVP0_CAPABILITY_DISABLED")
        if not has_media_review_tables(self.repo.connection):
            raise StoreError("STORAGE_UNAVAILABLE")
        try:
            ScopeKey.parse(scope)
        except ValueError as error:
            raise StoreError("INVALID_INPUT") from error
        if self.runtime.release_profile is not None and not self.runtime.release_profile.allows_scope(scope):
            raise StoreError("SCOPE_DENIED")
        if mode not in ("full", "range"):
            raise StoreError("INVALID_INPUT")
        if mode == "range" and target_range_ms is None:
            raise StoreError("INVALID_INPUT")

        t_start_ms = target_range_ms.start_ms if target_range_ms else 0
        t_end_ms = (
            target_range_ms.end_ms
            if target_range_ms
            else (duration_ms if isinstance(duration_ms, int) and duration_ms > 0 else None)
        )
        base_digest = hashlib.sha256(
            _json_compact(
                [
                    scope,
                    account_id or "",
                    source_evidence_id,
                    media_platform,
                    media_key,
                    media_version or "",
                    mode,
                    t_start_ms,
                    t_end_ms,
                    plan_version,
                ]
            ).encode("utf-8")
        ).hexdigest()[:32]
        base_dedup = f"media-review:{base_digest}"
        now = self.clock()

        with self.repo.transaction() as conn:
            cutoff = _cutoff_seq(conn)
            ev = conn.execute(
                "SELECT id,revision,status,ingest_seq FROM yy_evidence "
                "WHERE id=? AND scope=? AND status='active' AND ingest_seq>?",
                (source_evidence_id, scope, cutoff),
            ).fetchone()
            if ev is None:
                raise StoreError("STALE_CONTEXT")

            existing_active = conn.execute(
                "SELECT * FROM yy_media_review_jobs WHERE (dedup_key=? OR dedup_key LIKE ?) "
                "AND status NOT IN ('cancelled','source_invalidated') ORDER BY created_at DESC LIMIT 1",
                (base_dedup, base_dedup + ":%"),
            ).fetchone()
            if existing_active is not None:
                return self._format_review(conn, existing_active)

            used_count = conn.execute(
                "SELECT COUNT(*) FROM yy_media_review_jobs WHERE dedup_key=? OR dedup_key LIKE ?",
                (base_dedup, base_dedup + ":%"),
            ).fetchone()[0]
            dedup_key = base_dedup if used_count == 0 else f"{base_dedup}:{used_count}"
            review_id = str(uuid5(NAMESPACE_URL, "yingying:" + dedup_key))

            windows = plan_full_baseline_windows(
                duration_ms, target_range_ms=target_range_ms, window_ms=window_ms
            )
            if not windows:
                raise StoreError("INVALID_INPUT")

            if _has_review_interest_columns(conn):
                conn.execute(
                    "INSERT INTO yy_media_review_jobs("
                    "id,revision,scope,account_id,source_evidence_id,source_evidence_revision,"
                    "media_platform,media_key,media_version,request_text,mode,target_start_ms,target_end_ms,"
                    "duration_ms,window_ms,detect_hard_subtitles,status,reason_code,dedup_key,plan_version,"
                    "coverage_json,synthesis_json,notify_on_complete,notified_speech_id,created_at,updated_at,"
                    "desire_id,interest_task_id"
                    ") VALUES(?,1,?,?,?,?,?,?,?,?,?,?,?,?,?,?, 'queued','',?,?,?, '',?,NULL,?,?,?,?)",
                    (
                        review_id,
                        scope,
                        account_id or "",
                        source_evidence_id,
                        ev["revision"],
                        media_platform,
                        media_key,
                        media_version or "",
                        (request_text or "")[:512],
                        mode,
                        t_start_ms,
                        t_end_ms,
                        duration_ms,
                        window_ms,
                        1 if detect_hard_subtitles else 0,
                        dedup_key,
                        plan_version,
                        "{}",
                        1 if notify_on_complete else 0,
                        now,
                        now,
                        desire_id,
                        interest_task_id,
                    ),
                )
            else:
                conn.execute(
                    "INSERT INTO yy_media_review_jobs("
                    "id,revision,scope,account_id,source_evidence_id,source_evidence_revision,"
                    "media_platform,media_key,media_version,request_text,mode,target_start_ms,target_end_ms,"
                    "duration_ms,window_ms,detect_hard_subtitles,status,reason_code,dedup_key,plan_version,"
                    "coverage_json,synthesis_json,notify_on_complete,notified_speech_id,created_at,updated_at"
                    ") VALUES(?,1,?,?,?,?,?,?,?,?,?,?,?,?,?,?, 'queued','',?,?,?, '',?,NULL,?,?)",
                    (
                        review_id,
                        scope,
                        account_id or "",
                        source_evidence_id,
                        ev["revision"],
                        media_platform,
                        media_key,
                        media_version or "",
                        (request_text or "")[:512],
                        mode,
                        t_start_ms,
                        t_end_ms,
                        duration_ms,
                        window_ms,
                        1 if detect_hard_subtitles else 0,
                        dedup_key,
                        plan_version,
                        "{}",
                        1 if notify_on_complete else 0,
                        now,
                        now,
                    ),
                )
            for win in windows:
                idx = int(win["index"])
                stable_key = f"{review_id}:seg:{idx}:v{plan_version}"
                seg_id = str(uuid5(NAMESPACE_URL, "yingying:" + stable_key))
                conn.execute(
                    "INSERT INTO yy_media_review_segments("
                    "id,review_id,segment_index,stable_key,start_ms,end_ms,fetch_start_ms,fetch_end_ms,"
                    "frame_count,status,attempts,next_retry_at,error_code,tracks_json,result_json,created_at,updated_at"
                    ") VALUES(?,?,?,?,?,?,?,?,?,'pending',0,NULL,'','{}','',?,?)",
                    (
                        seg_id,
                        review_id,
                        idx,
                        stable_key,
                        int(win["start_ms"]),
                        int(win["end_ms"]),
                        int(win["fetch_start_ms"]),
                        int(win["fetch_end_ms"]),
                        int(win["frame_count"]),
                        now,
                        now,
                    ),
                )
            self._enqueue_step_job(
                conn, review_id=review_id, scope=scope, due_at=now, step_seq=0
            )
            created = conn.execute(
                "SELECT * FROM yy_media_review_jobs WHERE id=?", (review_id,)
            ).fetchone()
            self.runtime.wakeup.set()
            return self._format_review(conn, created)

    def get_review(self, review_id: str, *, scope: str | None = None) -> dict[str, Any] | None:
        """Read one review and its segment checkpoints; enforces scope isolation when provided."""
        if not has_media_review_tables(self.repo.connection):
            return None
        row = self.repo.connection.execute(
            "SELECT * FROM yy_media_review_jobs WHERE id=?", (review_id,)
        ).fetchone()
        if row is None:
            return None
        if scope is not None and row["scope"] != scope:
            raise StoreError("SCOPE_DENIED")
        if row["status"] == "source_invalidated":
            share_visits = getattr(self.runtime, "share_visits", None)
            if share_visits is not None and hasattr(share_visits, "clear_review_subtitles_cache"):
                share_visits.clear_review_subtitles_cache(row["scope"], row["media_key"])
        return self._format_review(self.repo.connection, row)

    def pause_review(self, review_id: str, *, scope: str) -> dict[str, Any]:
        """Pause a queued/running/partial review while preserving completed checkpoints."""
        now = self.clock()
        with self.repo.transaction() as conn:
            row = conn.execute(
                "SELECT * FROM yy_media_review_jobs WHERE id=?", (review_id,)
            ).fetchone()
            if row is None:
                raise StoreError("STALE_CONTEXT")
            if row["scope"] != scope:
                raise StoreError("SCOPE_DENIED")
            if row["status"] in ("cancelled", "source_invalidated", "complete"):
                return self._format_review(conn, row)
            conn.execute(
                "UPDATE yy_jobs SET state='cancelled',reason_code='MEDIA_REVIEW_PAUSED',revision=revision+1,updated_at=? "
                "WHERE kind=? AND payload_ref=? AND state IN ('pending','claimed')",
                (now, MEDIA_REVIEW_JOB_KIND, review_id),
            )
            conn.execute(
                "UPDATE yy_media_review_segments SET status='pending',updated_at=? WHERE review_id=? AND status='running'",
                (now, review_id),
            )
            if row["status"] != "paused":
                conn.execute(
                    "UPDATE yy_media_review_jobs SET status='paused',reason_code='USER_PAUSED',revision=revision+1,updated_at=? WHERE id=?",
                    (now, review_id),
                )
            updated = conn.execute(
                "SELECT * FROM yy_media_review_jobs WHERE id=?", (review_id,)
            ).fetchone()
            return self._format_review(conn, updated)

    def resume_review(self, review_id: str, *, scope: str) -> dict[str, Any]:
        """Resume a paused or partial review from remaining gaps without re-running observed segments."""
        if not is_media_full_review_enabled(self.runtime):
            raise StoreError("MVP0_CAPABILITY_DISABLED")
        now = self.clock()
        with self.repo.transaction() as conn:
            row = conn.execute(
                "SELECT * FROM yy_media_review_jobs WHERE id=?", (review_id,)
            ).fetchone()
            if row is None:
                raise StoreError("STALE_CONTEXT")
            if row["scope"] != scope:
                raise StoreError("SCOPE_DENIED")
            if row["status"] in ("cancelled", "source_invalidated"):
                raise StoreError("STALE_CONTEXT")
            cutoff = _cutoff_seq(conn)
            ev = conn.execute(
                "SELECT revision,status,ingest_seq FROM yy_evidence WHERE id=? AND scope=?",
                (row["source_evidence_id"], scope),
            ).fetchone()
            if (
                ev is None
                or ev["status"] != "active"
                or ev["revision"] != row["source_evidence_revision"]
                or ev["ingest_seq"] <= cutoff
            ):
                self._invalidate_in_conn(conn, review_id=review_id, reason="SOURCE_DELETED", now=now)
                raise StoreError("STALE_CONTEXT")
            if row["status"] == "complete":
                return self._format_review(conn, row)
            conn.execute(
                "UPDATE yy_media_review_segments SET status='pending',next_retry_at=NULL,error_code='',updated_at=? "
                "WHERE review_id=? AND status IN ('timeout','failed','running')",
                (now, review_id),
            )
            observed_count = conn.execute(
                "SELECT COUNT(*) FROM yy_media_review_segments WHERE review_id=? AND status='observed'",
                (review_id,),
            ).fetchone()[0]
            next_status = "running" if observed_count > 0 else "queued"
            conn.execute(
                "UPDATE yy_media_review_jobs SET status=?,synthesis_json='',reason_code='RESUMED',revision=revision+1,updated_at=? WHERE id=?",
                (next_status, now, review_id),
            )
            step_seq = conn.execute(
                "SELECT COUNT(*) FROM yy_jobs WHERE kind=? AND payload_ref=?",
                (MEDIA_REVIEW_JOB_KIND, review_id),
            ).fetchone()[0]
            self._enqueue_step_job(
                conn, review_id=review_id, scope=scope, due_at=now, step_seq=step_seq
            )
            self.runtime.wakeup.set()
            updated = conn.execute(
                "SELECT * FROM yy_media_review_jobs WHERE id=?", (review_id,)
            ).fetchone()
            return self._format_review(conn, updated)

    def cancel_review(self, review_id: str, *, scope: str) -> dict[str, Any]:
        """Cancel a review and all pending segment steps."""
        now = self.clock()
        with self.repo.transaction() as conn:
            row = conn.execute(
                "SELECT * FROM yy_media_review_jobs WHERE id=?", (review_id,)
            ).fetchone()
            if row is None:
                raise StoreError("STALE_CONTEXT")
            if row["scope"] != scope:
                raise StoreError("SCOPE_DENIED")
            if row["status"] == "source_invalidated":
                return self._format_review(conn, row)
            conn.execute(
                "UPDATE yy_jobs SET state='cancelled',reason_code='MEDIA_REVIEW_CANCELLED',revision=revision+1,updated_at=? "
                "WHERE kind=? AND payload_ref=? AND state IN ('pending','claimed')",
                (now, MEDIA_REVIEW_JOB_KIND, review_id),
            )
            conn.execute(
                "UPDATE yy_media_review_segments SET status='skipped',updated_at=? "
                "WHERE review_id=? AND status IN ('pending','running','timeout','failed')",
                (now, review_id),
            )
            conn.execute(
                "UPDATE yy_media_review_jobs SET status='cancelled',reason_code='USER_CANCELLED',revision=revision+1,updated_at=? WHERE id=?",
                (now, review_id),
            )
            share_visits = getattr(self.runtime, "share_visits", None)
            if share_visits is not None and hasattr(share_visits, "clear_review_subtitles_cache"):
                share_visits.clear_review_subtitles_cache(row["scope"], row["media_key"])
            updated = conn.execute(
                "SELECT * FROM yy_media_review_jobs WHERE id=?", (review_id,)
            ).fetchone()
            formatted_out = self._format_review(conn, updated)
        self._finalize_interest_review(review_id)
        latest = self.repo.connection.execute(
            "SELECT * FROM yy_media_review_jobs WHERE id=?", (review_id,)
        ).fetchone()
        return self._format_review(self.repo.connection, latest) if latest else formatted_out

    def _recover_interrupted_segments(self, conn, now: int, *, review_id: str | None = None) -> None:
        conn.execute(
            "UPDATE yy_media_review_segments SET status=CASE "
            "WHEN attempts<? THEN 'pending' "
            "WHEN json_extract(COALESCE(NULLIF(result_json,''),'{}'),'$.status')='observed' THEN 'observed' "
            "ELSE 'timeout' END,updated_at=? WHERE status='running' AND (? IS NULL OR review_id=?)",
            (MAX_SEGMENT_ATTEMPTS, now, review_id, review_id),
        )

    def recover(self) -> None:
        """Reconcile abandoned review segments/jobs on restart or toggle rollback."""
        if not has_media_review_tables(self.repo.connection):
            return
        now = self.clock()
        enabled = is_media_full_review_enabled(self.runtime)
        finalize_ids: list[str] = []
        with self.repo.transaction() as conn:
            self._recover_interrupted_segments(conn, now)
            has_interest_cols = _has_review_interest_columns(conn)
            if has_interest_cols:
                finalize_ids = [
                    r["id"]
                    for r in conn.execute(
                        "SELECT id FROM yy_media_review_jobs WHERE desire_id IS NOT NULL "
                        "AND status IN ('complete','partial','failed','cancelled','source_invalidated')"
                    ).fetchall()
                ]
            if not enabled:
                conn.execute(
                    "UPDATE yy_jobs SET state='cancelled',reason_code='MEDIA_FULL_REVIEW_DISABLED',"
                    "revision=revision+1,updated_at=? WHERE kind=? AND state IN ('pending','claimed')",
                    (now, MEDIA_REVIEW_JOB_KIND),
                )
                conn.execute(
                    "UPDATE yy_media_review_jobs SET status='paused',reason_code='MEDIA_FULL_REVIEW_DISABLED',"
                    "revision=revision+1,updated_at=? WHERE status IN ('queued','running')",
                    (now,),
                )
            else:
                conn.execute(
                    "UPDATE yy_jobs SET state='pending',lease_owner=NULL,revision=revision+1,updated_at=? "
                    "WHERE kind=? AND state='claimed'",
                    (now, MEDIA_REVIEW_JOB_KIND),
                )
                cutoff = _cutoff_seq(conn)
                active_reviews = conn.execute(
                    "SELECT * FROM yy_media_review_jobs WHERE status IN ('queued','running','partial')"
                ).fetchall()
                for r in active_reviews:
                    if r["status"] == "partial" and r["reason_code"] in ("USER_PAUSED", "MEDIA_FULL_REVIEW_DISABLED"):
                        continue
                    ev = conn.execute(
                        "SELECT revision,status,ingest_seq FROM yy_evidence WHERE id=? AND scope=?",
                        (r["source_evidence_id"], r["scope"]),
                    ).fetchone()
                    if (
                        ev is None
                        or ev["status"] != "active"
                        or ev["revision"] != r["source_evidence_revision"]
                        or ev["ingest_seq"] <= cutoff
                    ):
                        self._invalidate_in_conn(conn, review_id=r["id"], reason="SOURCE_DELETED", now=now)
                        continue
                    runnable = conn.execute(
                        "SELECT MIN(COALESCE(next_retry_at, ?)) FROM yy_media_review_segments "
                        "WHERE review_id=? AND status IN ('pending','timeout','failed') AND attempts < ?",
                        (now, r["id"], MAX_SEGMENT_ATTEMPTS),
                    ).fetchone()[0]
                    if runnable is not None:
                        step_seq = conn.execute(
                            "SELECT COUNT(*) FROM yy_jobs WHERE kind=? AND payload_ref=?",
                            (MEDIA_REVIEW_JOB_KIND, r["id"]),
                        ).fetchone()[0]
                        self._enqueue_step_job(
                            conn,
                            review_id=r["id"],
                            scope=r["scope"],
                            due_at=max(now, int(runnable)),
                            step_seq=step_seq,
                        )
        for fid in finalize_ids:
            self._finalize_interest_review(fid)
        share_visits = getattr(self.runtime, "share_visits", None)
        if share_visits is not None and hasattr(share_visits, "prune_review_subtitles_cache"):
            share_visits.prune_review_subtitles_cache()

    def _default_segment_item(self, review_row, seg_row) -> TemporalInput:
        stored_row = self.repo.connection.execute(
            "SELECT m.*, e.revision, e.scope FROM yy_temporal_media m "
            "JOIN yy_evidence e ON e.id = m.evidence_id "
            "WHERE m.evidence_id=? AND e.scope=? ORDER BY m.position ASC LIMIT 1",
            (review_row["source_evidence_id"], review_row["scope"]),
        ).fetchone()
        if stored_row is None:
            raise StoreError("STALE_CONTEXT")
        stored_blob = self.runtime.media._read(review_row["scope"], stored_row)
        origin = json.loads(stored_row["origin_json"] or "{}")
        return TemporalInput(
            position=int(seg_row["segment_index"]),
            origin=origin,
            original=stored_blob["original"],
            id=stored_row["id"],
        )

    async def _segment_item(self, review, segment, resolver, admission_check) -> TemporalInput:
        if resolver is not None:
            result = resolver(review, segment)
            return await result if inspect.isawaitable(result) else result
        if review["media_platform"] == "bilibili":
            resolve = getattr(self.runtime, "resolve_bilibili_review_segment", None)
            if resolve is None:
                raise StoreError("MEDIA_UNAVAILABLE")
            return await resolve(review, segment, admission_check=admission_check)
        return self._default_segment_item(review, segment)

    def _synthesis_media_identity(self, review) -> dict[str, Any]:
        identity = {"platform": review["media_platform"], "key": review["media_key"]}
        if review["media_platform"] != "bilibili":
            return identity
        bvid, _, cid = review["media_key"].partition("#cid:")
        if not cid.isdecimal():
            return identity
        origins = self.repo.connection.execute(
            "SELECT m.origin_json FROM yy_temporal_media m JOIN yy_evidence e ON e.id=m.evidence_id "
            "WHERE e.id=? AND e.scope=? AND e.revision=? AND e.status='active' ORDER BY m.position",
            (review["source_evidence_id"], review["scope"], review["source_evidence_revision"]),
        )
        for row in origins:
            origin = json.loads(row["origin_json"])
            if origin.get("bvid") == bvid and origin.get("cid") == int(cid):
                for name in ("title", "part_title"):
                    if isinstance(value := origin.get(name), str) and value.strip():
                        identity[name] = value.strip()[:256]
                break
        return identity

    def _budgeted_model_request(self, review_row) -> ModelRequest:
        day = datetime.fromtimestamp(
            self.clock() / 1000, self.runtime.gateway.timezone
        ).date().isoformat()
        self.runtime.gateway.configure_bucket(period=day, category="total", limit=None)
        self.runtime.gateway.configure_bucket(
            period=day, category="purpose:chat", limit=None
        )
        self.runtime.gateway.configure_bucket(
            period=review_row["id"], category="task", limit=None
        )
        profile_name = (
            "m2-chat-v1"
            if (self.runtime.release_profile and self.runtime.release_profile.memory_enabled)
            else "mvp0-v1"
        )
        return ModelRequest(
            command_id=f"media-review:{review_row['id']}",
            purpose="chat",
            profile=profile_name,
            provider_id=self.runtime.provider_id,
            model=self.runtime.model,
            packet=ContextPacket(
                scope=review_row["scope"],
                actor_id="self:yingying",
                persona_version=self.runtime.current_persona().version,
                state_revision=0,
                kb_revision="not_verified",
                evidence_refs=(),
                messages=(
                    {
                        "role": "user",
                        "content": review_row["request_text"] or "分段审阅媒体内容",
                    },
                ),
                token_estimate=64,
            ),
            output_cap=None if self.runtime.token_limits_disabled else 1024,
            deadline=self.clock() + 120_000,
            root_task=review_row["id"],
        )

    def _end_job_safely(
        self, job: dict[str, Any], *, state: str, reason: str
    ) -> None:
        try:
            self.runtime.scheduler.end(job, state=state, reason=reason)
        except StoreError as error:
            if error.code != "STALE_EXECUTOR":
                raise
            row = self.repo.connection.execute(
                "SELECT state FROM yy_jobs WHERE id=?", (job["id"],)
            ).fetchone()
            if row is not None and row["state"] not in (
                "cancelled",
                "completed",
                "failed",
                "expired",
            ):
                raise

    async def run_next(
        self,
        *,
        segment_source_resolver=None,
        segment_timeout_s: float = 75.0,
        synthesis_done: bool = False,
    ) -> bool:
        """Execute at most ONE segment checkpoint and yield shared model resources afterward."""
        if not has_media_review_tables(self.repo.connection):
            return False
        job = self.runtime.scheduler.claim(
            self.runtime.owner + ":media-review",
            ttl_ms=MEDIA_REVIEW_STEP_TTL_MS,
            kinds=(MEDIA_REVIEW_JOB_KIND,),
        )
        if not job:
            return False
        if not is_media_full_review_enabled(self.runtime):
            self._end_job_safely(
                job, state="cancelled", reason="MEDIA_FULL_REVIEW_DISABLED"
            )
            return True
        try:
            lease = self.runtime.scheduler.acquire(
                "model:shared", job["id"], ttl_ms=MEDIA_REVIEW_STEP_TTL_MS, priority=55
            )
        except StoreError as error:
            if error.code != "RESOURCE_BUSY":
                raise
            self.runtime.scheduler.defer(job)
            return True

        review_id = job["payload_ref"]
        try:
            now = self.clock()
            with self.repo.transaction() as conn:
                review_row = conn.execute(
                    "SELECT * FROM yy_media_review_jobs WHERE id=?", (review_id,)
                ).fetchone()
                if review_row is None or review_row["status"] in (
                    "paused",
                    "cancelled",
                    "source_invalidated",
                    "complete",
                ):
                    self._end_job_safely(
                        job, state="cancelled", reason="REVIEW_NOT_ACTIVE"
                    )
                    return True
                cutoff = _cutoff_seq(conn)
                ev = conn.execute(
                    "SELECT revision,status,ingest_seq FROM yy_evidence WHERE id=? AND scope=?",
                    (review_row["source_evidence_id"], review_row["scope"]),
                ).fetchone()
                if (
                    ev is None
                    or ev["status"] != "active"
                    or ev["revision"] != review_row["source_evidence_revision"]
                    or ev["ingest_seq"] <= cutoff
                ):
                    self._invalidate_in_conn(conn, review_id=review_id, reason="SOURCE_DELETED", now=now)
                    self._end_job_safely(job, state="cancelled", reason="SOURCE_DELETED")
                    return True

                self._recover_interrupted_segments(conn, now, review_id=review_id)
                progressive = self._uses_progressive_review(review_row, synthesis_done=synthesis_done)
                seg_row = conn.execute(
                    "SELECT * FROM yy_media_review_segments WHERE review_id=? "
                    "AND status IN ('pending','timeout','failed') AND attempts < ? "
                    "AND (next_retry_at IS NULL OR next_retry_at <= ?) "
                    "ORDER BY CASE WHEN status='pending' THEN 0 ELSE 1 END, segment_index ASC LIMIT 1",
                    (review_id, MAX_SEGMENT_ATTEMPTS, now),
                ).fetchone()
                seg_step_mode = "run_segment"
                stage_payload = None
                if progressive:
                    seg_step_mode, stage_payload = self._progressive_step(conn, review_row, now=now)
                    seg_row = stage_payload if seg_step_mode == "run_segment" else None
                    if seg_step_mode == "finalize":
                        cov, final_status = self._compute_review_coverage(conn, review_row=review_row, synthesis_done=False)
                        reason = (
                            "MEDIA_REVIEW_HTTP_RESERVE"
                            if conn.execute("SELECT 1 FROM yy_media_review_segments WHERE review_id=? AND status='pending'", (review_id,)).fetchone()
                            else review_row["reason_code"]
                        )
                        conn.execute(
                            "UPDATE yy_media_review_jobs SET status=?,coverage_json=?,reason_code=?,revision=revision+1,updated_at=? WHERE id=?",
                            (final_status, _json_compact(cov), reason, now, review_id),
                        )
                elif seg_row is None:
                    next_due = conn.execute(
                        "SELECT MIN(next_retry_at) FROM yy_media_review_segments "
                        "WHERE review_id=? AND status IN ('timeout','failed') AND attempts < ?",
                        (review_id, MAX_SEGMENT_ATTEMPTS),
                    ).fetchone()[0]
                    if next_due is not None:
                        step_seq = conn.execute(
                            "SELECT COUNT(*) FROM yy_jobs WHERE kind=? AND payload_ref=?",
                            (MEDIA_REVIEW_JOB_KIND, review_id),
                        ).fetchone()[0]
                        self._enqueue_step_job(
                            conn,
                            review_id=review_id,
                            scope=review_row["scope"],
                            due_at=max(now, int(next_due)),
                            step_seq=step_seq,
                            exclude_job_id=job["id"],
                        )
                        seg_step_mode = "end_only"
                    else:
                        obs_cnt = conn.execute(
                            "SELECT COUNT(*) FROM yy_media_review_segments WHERE review_id=? AND status='observed'",
                            (review_id,),
                        ).fetchone()[0]
                        if obs_cnt > 0 and not synthesis_done and not review_row["synthesis_json"]:
                            seg_step_mode = "synthesize"
                        else:
                            cov, final_status = self._compute_review_coverage(
                                conn, review_row=review_row, synthesis_done=synthesis_done
                            )
                            conn.execute(
                                "UPDATE yy_media_review_jobs SET status=?,coverage_json=?,revision=revision+1,updated_at=? WHERE id=?",
                                (final_status, _json_compact(cov), now, review_id),
                            )
                            seg_step_mode = "finalize"
                if seg_row is not None:
                    next_attempts = int(seg_row["attempts"]) + 1
                    conn.execute(
                        "UPDATE yy_media_review_segments SET status='running',attempts=?,updated_at=? WHERE id=?",
                        (next_attempts, now, seg_row["id"]),
                    )
                    conn.execute(
                        "UPDATE yy_media_review_jobs SET status='running',revision=revision+1,updated_at=? "
                        "WHERE id=? AND status IN ('queued','partial')",
                        (now, review_id),
                    )

            def check_claim(conn, now: int) -> None:
                active = conn.execute(
                    "SELECT 1 FROM yy_jobs WHERE id=? AND state='claimed' "
                    "AND fence=? AND lease_owner=? AND lease_until>?",
                    (job["id"], job["fence"], job["lease_owner"], now),
                ).fetchone()
                if active is None:
                    raise StoreError("STALE_EXECUTOR")

            def admission_check() -> None:
                self.runtime.scheduler.validate(lease)
                check_conn = self.repo.connection
                c = _cutoff_seq(check_conn)
                r = check_conn.execute(
                    "SELECT status FROM yy_media_review_jobs WHERE id=?", (review_id,)
                ).fetchone()
                if r is None or r["status"] in ("paused", "cancelled", "source_invalidated"):
                    raise StoreError("STALE_CONTEXT")
                e = check_conn.execute(
                    "SELECT revision,status,ingest_seq FROM yy_evidence WHERE id=? AND scope=?",
                    (review_row["source_evidence_id"], review_row["scope"]),
                ).fetchone()
                if (
                    e is None
                    or e["status"] != "active"
                    or e["revision"] != review_row["source_evidence_revision"]
                    or e["ingest_seq"] <= c
                ):
                    raise StoreError("SOURCE_DELETED")
                check_claim(check_conn, self.clock())

            req = self._budgeted_model_request(review_row)
            if seg_step_mode == "end_only":
                self._end_job_safely(job, state="completed", reason="COMPLETED")
                return True
            if seg_step_mode == "finalize":
                self._maybe_notify_review_complete(review_id)
                self._finalize_interest_review(review_id)
                self._end_job_safely(job, state="completed", reason="COMPLETED")
                return True
            if seg_step_mode in ("chapter", "followup"):
                try:
                    await self._run_progressive_step(
                        seg_step_mode, stage_payload, review=review_row, req=req, job=job,
                        resolver=segment_source_resolver, admission_check=admission_check,
                    )
                except StoreError as error:
                    if error.code not in ("SOURCE_DELETED", "STALE_CONTEXT"):
                        raise
                    if error.code == "SOURCE_DELETED":
                        with self.repo.transaction() as conn:
                            self._invalidate_in_conn(conn, review_id=review_id, reason=error.code, now=self.clock())
                    self._end_job_safely(job, state="cancelled", reason=error.code)
                    return True
                self._end_job_safely(job, state="completed", reason="COMPLETED")
                return True
            if seg_step_mode == "synthesize":
                options = {"chapter_checkpoints": self.get_review(review_id)["chapter_checkpoints"]} if progressive else {}
                await self._synthesize_and_commit(
                    review_id=review_id,
                    req=req,
                    admission_check=admission_check,
                    job=job,
                    **options,
                )
                self._maybe_notify_review_complete(review_id)
                self._finalize_interest_review(review_id)
                self._end_job_safely(job, state="completed", reason="COMPLETED")
                return True

            win_plan = {
                "index": int(seg_row["segment_index"]),
                "start_ms": int(seg_row["start_ms"]),
                "end_ms": int(seg_row["end_ms"]),
                "fetch_start_ms": int(seg_row["fetch_start_ms"]),
                "fetch_end_ms": int(seg_row["fetch_end_ms"]),
                "frame_count": int(seg_row["frame_count"]),
            }

            seg_status = "observed"
            err_code = ""
            tracks_out: dict[str, str] = {}
            prior_result = json.loads(seg_row["result_json"] or "{}")
            partial_result = None

            def checkpoint(result):
                nonlocal partial_result
                admission_check()
                now = self.clock()
                with self.repo.transaction() as conn:
                    check_claim(conn, now)
                    count = conn.execute(
                        "UPDATE yy_media_review_segments SET tracks_json=?, result_json=?, updated_at=? "
                        "WHERE id=? AND status='running' AND attempts=?",
                        (_json_compact(result["tracks"]), _json_compact(result), now, seg_row["id"], next_attempts),
                    ).rowcount
                    if count != 1:
                        raise StoreError("STALE_EXECUTOR")
                partial_result = result

            effective_timeout = min(
                float(segment_timeout_s),
                max(0.2, (job["lease_until"] - self.clock() - 1000) / 1000.0),
            )
            try:
                async with asyncio.timeout(effective_timeout):
                    item = await self._segment_item(review_row, seg_row, segment_source_resolver, admission_check)
                    if next_attempts > 1:
                        attempt_item = TemporalInput(
                            position=item.position,
                            origin=item.origin,
                            original=item.original,
                            id=f"{item.id}:attempt-{next_attempts}",
                        )
                        if item.window is not None:
                            attempt_item.window = item.window
                        item = attempt_item
                    has_video_binding = getattr(self.runtime.gateway.adapter, "video_binding", None) is not None
                    has_vision_binding = getattr(self.runtime.gateway.adapter, "vision_binding", None) is not None
                    visual_mode, video_include_audio = _select_visual_route(
                        prior_result,
                        next_attempts=next_attempts,
                        adaptive=is_media_route_adaptive_enabled(self.runtime),
                        has_video_binding=has_video_binding,
                        has_vision_binding=has_vision_binding,
                        request_text=review_row["request_text"] or "",
                    )
                    if progressive and has_vision_binding:
                        visual_mode, video_include_audio = "contact_sheet", False
                    seg_res = await observe_media_segment(
                        self.runtime,
                        req,
                        item=item,
                        window_plan=win_plan,
                        admission_check=admission_check,
                        detect_hard_subtitles=bool(review_row["detect_hard_subtitles"]),
                        question=review_row["request_text"] or None,
                        model_timeout_s=min(60.0, effective_timeout),
                        parallel_modalities=True,
                        visual_mode=visual_mode,
                        video_include_audio=video_include_audio,
                        previous_observation=prior_result.get("raw_observation"),
                        checkpoint=checkpoint,
                        adaptive_preanalysis=is_media_segment_parallel_tracks_enabled(self.runtime),
                        skip_asr_on_non_speech=is_media_segment_parallel_tracks_enabled(self.runtime),
                        **({"track_focus": "overview"} if progressive else {}),
                    )
                admission_check()
                partial_result = seg_res
                if seg_res["status"] in ("media_unreadable", "ffmpeg_unavailable", "media_unavailable", "range_unavailable"):
                    seg_status = "failed"
                    err_code = seg_res["status"].upper()
                elif seg_res.get("pending_modalities"):
                    seg_status = "timeout"
                    err_code = "MODEL_CALL_FAILED"
            except TimeoutError:
                seg_status = "timeout"
                err_code = "SEGMENT_TIMEOUT"
            except StoreError as error:
                if error.code in ("SOURCE_DELETED", "STALE_CONTEXT"):
                    with self.repo.transaction() as conn:
                        r = conn.execute(
                            "SELECT * FROM yy_media_review_jobs WHERE id=?", (review_id,)
                        ).fetchone()
                        if r is not None and error.code == "SOURCE_DELETED":
                            self._invalidate_in_conn(
                                conn, review_id=review_id, reason="SOURCE_DELETED", now=self.clock()
                            )
                        else:
                            conn.execute(
                                "UPDATE yy_media_review_segments SET status='pending',updated_at=? WHERE id=? AND status='running'",
                                (self.clock(), seg_row["id"]),
                            )
                    self._end_job_safely(job, state="cancelled", reason=error.code)
                    return True
                seg_status = "failed"
                err_code = error.code
            except Exception as error:
                seg_status = "failed"
                err_code = type(error).__name__

            result = partial_result or prior_result
            tracks_out = result.get("tracks") or json.loads(seg_row["tracks_json"] or "{}")
            resolved_duration_ms = result.get("duration_ms")
            if next_attempts == MAX_SEGMENT_ATTEMPTS and result.get("status") == "observed":
                seg_status = "observed"

            # Commit only while the same worker still owns the review step.
            self.runtime.scheduler.validate(lease)
            commit_now = self.clock()
            with self.repo.transaction() as conn:
                live_review = conn.execute(
                    "SELECT * FROM yy_media_review_jobs WHERE id=?", (review_id,)
                ).fetchone()
                cutoff = _cutoff_seq(conn)
                ev = conn.execute(
                    "SELECT revision,status,ingest_seq FROM yy_evidence WHERE id=? AND scope=?",
                    (review_row["source_evidence_id"], review_row["scope"]),
                ).fetchone()
                if (
                    ev is None
                    or ev["status"] != "active"
                    or ev["revision"] != review_row["source_evidence_revision"]
                    or ev["ingest_seq"] <= cutoff
                ):
                    self._invalidate_in_conn(
                        conn, review_id=review_id, reason="SOURCE_DELETED", now=commit_now
                    )
                    self._end_job_safely(job, state="cancelled", reason="SOURCE_DELETED")
                    return True
                if live_review is None or live_review["status"] in (
                    "paused",
                    "cancelled",
                    "source_invalidated",
                ):
                    conn.execute(
                        "UPDATE yy_media_review_segments SET status='pending',updated_at=? "
                        "WHERE id=? AND status='running'",
                        (commit_now, seg_row["id"]),
                    )
                    self._end_job_safely(job, state="cancelled", reason="REVIEW_NOT_ACTIVE")
                    return True

                check_claim(conn, commit_now)
                next_retry_at = (
                    commit_now + RETRY_BACKOFF_MS * next_attempts
                    if seg_status in ("timeout", "failed") and next_attempts < MAX_SEGMENT_ATTEMPTS
                    else None
                )
                conn.execute(
                    "UPDATE yy_media_review_segments SET status=?,next_retry_at=?,error_code=?,tracks_json=?,result_json=?,updated_at=? "
                    "WHERE id=?",
                    (
                        seg_status,
                        next_retry_at,
                        err_code,
                        _json_compact(tracks_out),
                        _json_compact(result) if result else "",
                        commit_now,
                        seg_row["id"],
                    ),
                )
                if (
                    live_review["duration_ms"] is None
                    and isinstance(resolved_duration_ms, int)
                    and not isinstance(resolved_duration_ms, bool)
                    and resolved_duration_ms > 0
                ):
                    conn.execute(
                        "UPDATE yy_media_review_jobs SET duration_ms=? WHERE id=?",
                        (resolved_duration_ms, review_id),
                    )
                    if live_review["mode"] == "full" and live_review["target_end_ms"] is None:
                        conn.execute(
                            "UPDATE yy_media_review_jobs SET target_end_ms=? WHERE id=?",
                            (resolved_duration_ms, review_id),
                        )
                        if (
                            resolved_duration_ms < int(seg_row["end_ms"])
                            and int(seg_row["segment_index"]) == 0
                        ):
                            new_fetch_end = min(int(seg_row["fetch_end_ms"]), resolved_duration_ms)
                            if new_fetch_end > int(seg_row["start_ms"]):
                                conn.execute(
                                    "UPDATE yy_media_review_segments SET end_ms=?,fetch_end_ms=?,updated_at=? WHERE id=?",
                                    (resolved_duration_ms, new_fetch_end, commit_now, seg_row["id"]),
                                )
                        agg = conn.execute(
                            "SELECT COALESCE(MAX(segment_index), -1) AS max_idx, COALESCE(MAX(end_ms), 0) AS max_end "
                            "FROM yy_media_review_segments WHERE review_id=?",
                            (review_id,),
                        ).fetchone()
                        max_idx = int(agg["max_idx"])
                        max_end = int(agg["max_end"])
                        if resolved_duration_ms > max_end:
                            extra_windows = plan_full_baseline_windows(
                                resolved_duration_ms,
                                target_range_ms=TimeRangeMs(max_end, resolved_duration_ms),
                                window_ms=int(live_review["window_ms"]),
                            )
                            for win in extra_windows:
                                idx = max_idx + 1 + int(win["index"])
                                stable_key = f"{review_id}:seg:{idx}:v{live_review['plan_version']}"
                                seg_id = str(uuid5(NAMESPACE_URL, "yingying:" + stable_key))
                                conn.execute(
                                    "INSERT OR IGNORE INTO yy_media_review_segments("
                                    "id,review_id,segment_index,stable_key,start_ms,end_ms,fetch_start_ms,fetch_end_ms,"
                                    "frame_count,status,attempts,next_retry_at,error_code,tracks_json,result_json,created_at,updated_at"
                                    ") VALUES(?,?,?,?,?,?,?,?,?,'pending',0,NULL,'','{}','',?,?)",
                                    (
                                        seg_id,
                                        review_id,
                                        idx,
                                        stable_key,
                                        int(win["start_ms"]),
                                        int(win["end_ms"]),
                                        int(win["fetch_start_ms"]),
                                        int(win["fetch_end_ms"]),
                                        int(win["frame_count"]),
                                        commit_now,
                                        commit_now,
                                    ),
                                )
                updated_review = conn.execute(
                    "SELECT * FROM yy_media_review_jobs WHERE id=?", (review_id,)
                ).fetchone()
                cov, cov_status = self._compute_review_coverage(
                    conn, review_row=updated_review, synthesis_done=synthesis_done
                )
                rem_pending = conn.execute(
                    "SELECT 1 FROM yy_media_review_segments WHERE review_id=? AND status='pending' LIMIT 1",
                    (review_id,),
                ).fetchone()
                rem_retry_due = conn.execute(
                    "SELECT MIN(COALESCE(next_retry_at, ?)) FROM yy_media_review_segments "
                    "WHERE review_id=? AND status IN ('timeout','failed') AND attempts < ?",
                    (commit_now, review_id, MAX_SEGMENT_ATTEMPTS),
                ).fetchone()[0]
                need_synth_after = False
                if progressive or rem_pending is not None:
                    next_job_status = "running"
                    step_due = commit_now
                elif rem_retry_due is not None:
                    next_job_status = "partial"
                    step_due = max(commit_now, int(rem_retry_due))
                else:
                    obs_after = conn.execute(
                        "SELECT COUNT(*) FROM yy_media_review_segments WHERE review_id=? AND status='observed'",
                        (review_id,),
                    ).fetchone()[0]
                    need_synth_after = (
                        obs_after > 0
                        and not synthesis_done
                        and not updated_review["synthesis_json"]
                    )
                    rem_lease_ms = (
                        min(int(job["lease_until"]), int(lease["expires_at"]))
                        - commit_now
                    )
                    if need_synth_after and rem_lease_ms < SYNTHESIS_MIN_LEASE_MS:
                        # Defer synthesis to a fresh step so slow segment runs never hit STALE_EXECUTOR.
                        next_job_status = "running"
                        step_due = commit_now
                        need_synth_after = False
                    else:
                        next_job_status = cov_status
                        step_due = None
                conn.execute(
                    "UPDATE yy_media_review_jobs SET status=?,coverage_json=?,reason_code=?,revision=revision+1,updated_at=? WHERE id=?",
                    (
                        next_job_status,
                        _json_compact(cov),
                        err_code if step_due is None and err_code else updated_review["reason_code"],
                        commit_now,
                        review_id,
                    ),
                )
                if step_due is not None:
                    step_seq = conn.execute(
                        "SELECT COUNT(*) FROM yy_jobs WHERE kind=? AND payload_ref=?",
                        (MEDIA_REVIEW_JOB_KIND, review_id),
                    ).fetchone()[0]
                    self._enqueue_step_job(
                        conn,
                        review_id=review_id,
                        scope=live_review["scope"],
                        due_at=step_due,
                        step_seq=step_seq,
                        exclude_job_id=job["id"],
                    )
            if need_synth_after:
                await self._synthesize_and_commit(
                    review_id=review_id,
                    req=req,
                    admission_check=admission_check,
                    job=job,
                )
            if step_due is None:
                self._maybe_notify_review_complete(review_id)
                self._finalize_interest_review(review_id)
            self._end_job_safely(job, state="completed", reason="COMPLETED")
            return True
        finally:
            self.runtime.scheduler.release(lease)

    async def _run_progressive_step(self, stage, payload, *, review, req, job, resolver, admission_check):
        review_id = review["id"]
        index = payload[0]
        chapter = None
        enable_entities = is_media_chapter_entities_enabled(self.runtime)
        prior_entities: list[dict[str, Any]] = []
        if stage == "chapter" and enable_entities:
            for prev_ch in self._chapter_rows(self.repo.connection, review_id):
                if int(prev_ch["chapter_index"]) >= int(index):
                    continue
                keys = prev_ch.keys()
                raw_ent = (
                    prev_ch["entities_json"]
                    if ("entities_json" in keys and prev_ch["entities_json"])
                    else ""
                )
                if raw_ent:
                    try:
                        prior_entities = merge_entity_glossary(prior_entities, json.loads(raw_ent))
                        continue
                    except ValueError:
                        pass
                if prev_ch["result_json"]:
                    try:
                        parsed_prev = json.loads(prev_ch["result_json"])
                        if parsed_prev.get("entities"):
                            prior_entities = merge_entity_glossary(prior_entities, parsed_prev["entities"])
                    except ValueError:
                        pass
        try:
            if stage == "chapter":
                chapter = await synthesize_media_chapter(
                    self.runtime, req, review_id=review_id, chapter_index=index,
                    segments=[{
                        "segment_index": seg["segment_index"],
                        "start_ms": seg["start_ms"], "end_ms": seg["end_ms"],
                        "status": seg["status"], "result": _public_segment_result(seg["result_json"]),
                        "tracks": json.loads(seg["tracks_json"] or "{}"),
                    } for seg in payload[1]],
                    admission_check=admission_check,
                    media_identity=self._synthesis_media_identity(review),
                    prior_entities=prior_entities or None,
                    enable_entities=enable_entities,
                )
            else:
                _, segment, candidate = payload
                start, end = candidate.get("range_ms") or (segment["start_ms"], segment["end_ms"])
                await self.query_review(
                    review_id, scope=review["scope"], question=candidate["question"],
                    range_ms=(start, end), reinspect=True,
                    segment_source_resolver=resolver, focus=candidate["focus"],
                    track_focus=candidate["focus"], step_admission_check=admission_check,
                )
        except StoreError as error:
            if error.code in ("SOURCE_DELETED", "STALE_EXECUTOR", "STALE_CONTEXT"):
                raise
        except (TimeoutError, ClientError, OSError):
            pass
        with self.repo.transaction() as conn:
            admission_check()
            now = self.clock()
            has_w4_cols = any(
                r["name"] == "entities_json"
                for r in conn.execute("PRAGMA table_info(yy_media_review_chapters)").fetchall()
            )
            if stage == "chapter":
                if has_w4_cols:
                    max_seg_row = conn.execute(
                        "SELECT COALESCE(MAX(segment_index), -1) FROM yy_media_review_segments WHERE review_id=?",
                        (review_id,),
                    ).fetchone()
                    max_seg = int(max_seg_row[0]) if max_seg_row else -1
                    is_tail_ch = bool(chapter and max_seg in chapter.get("segment_indices", ()))
                    preserve_prio = 1 if (int(index) == 0 or is_tail_ch or bool(chapter and chapter.get("preserve_priority"))) else 0
                    entities_str = _json_compact(chapter.get("entities") or []) if chapter else "[]"
                    conn.execute(
                        "INSERT INTO yy_media_review_chapters(review_id,chapter_index,result_json,entities_json,preserve_priority) "
                        "VALUES(?,?,?,?,?) ON CONFLICT(review_id,chapter_index) DO NOTHING",
                        (review_id, index, _json_compact(chapter) if chapter else "", entities_str, preserve_prio),
                    )
                else:
                    conn.execute(
                        "INSERT INTO yy_media_review_chapters(review_id,chapter_index,result_json) VALUES(?,?,?) "
                        "ON CONFLICT(review_id,chapter_index) DO NOTHING",
                        (review_id, index, _json_compact(chapter) if chapter else ""),
                    )
            else:
                if has_w4_cols:
                    conn.execute(
                        "UPDATE yy_media_review_chapters SET followup_done=1, preserve_priority=1 WHERE review_id=? AND chapter_index=?",
                        (review_id, index),
                    )
                else:
                    conn.execute(
                        "UPDATE yy_media_review_chapters SET followup_done=1 WHERE review_id=? AND chapter_index=?",
                        (review_id, index),
                    )
            step_seq = conn.execute(
                "SELECT COUNT(*) FROM yy_jobs WHERE kind=? AND payload_ref=?", (MEDIA_REVIEW_JOB_KIND, review_id)
            ).fetchone()[0]
            self._enqueue_step_job(conn, review_id=review_id, scope=review["scope"], due_at=now,
                                   step_seq=step_seq, exclude_job_id=job["id"])

    async def _synthesize_and_commit(
        self,
        *,
        review_id: str,
        req: ModelRequest,
        admission_check,
        job: dict[str, Any],
        chapter_checkpoints=None,
    ) -> None:
        formatted = self.get_review(review_id)
        if formatted is None or formatted["status"] in ("paused", "cancelled", "source_invalidated"):
            return
        cov_now = formatted.get("coverage") or {}
        synth_json = ""
        synth_ok = False
        synth_err = ""
        try:
            reinspected_indices = {
                int(obs["segment_index"])
                for obs in (formatted.get("supplemental_observations") or ())
                if isinstance(obs, dict) and type(obs.get("segment_index")) is int
            }
            synth = await synthesize_media_review(
                self.runtime,
                req,
                review=formatted,
                segments=formatted.get("segments") or [],
                coverage=cov_now,
                admission_check=admission_check,
                media_identity=self._synthesis_media_identity(formatted),
                enable_entities=is_media_chapter_entities_enabled(self.runtime),
                reinspected_indices=reinspected_indices,
                **({"chapter_checkpoints": chapter_checkpoints} if chapter_checkpoints is not None else {}),
            )
            synth_json = _json_compact(synth)
            synth_ok = True
        except StoreError as error:
            if error.code in ("SOURCE_DELETED", "STALE_CONTEXT"):
                with self.repo.transaction() as conn:
                    if error.code == "SOURCE_DELETED":
                        self._invalidate_in_conn(
                            conn, review_id=review_id, reason="SOURCE_DELETED", now=self.clock()
                        )
                self._end_job_safely(job, state="cancelled", reason=error.code)
                return
            if error.code == "STALE_EXECUTOR":
                raise
            synth_err = error.code or "SYNTHESIS_FAILED"
        except Exception:
            synth_err = "SYNTHESIS_FAILED"

        commit_now = self.clock()
        with self.repo.transaction() as conn:
            live = conn.execute(
                "SELECT * FROM yy_media_review_jobs WHERE id=?", (review_id,)
            ).fetchone()
            if live is None or live["status"] in ("paused", "cancelled", "source_invalidated"):
                return
            cutoff = _cutoff_seq(conn)
            ev = conn.execute(
                "SELECT revision,status,ingest_seq FROM yy_evidence WHERE id=? AND scope=?",
                (live["source_evidence_id"], live["scope"]),
            ).fetchone()
            if (
                ev is None
                or ev["status"] != "active"
                or ev["revision"] != live["source_evidence_revision"]
                or ev["ingest_seq"] <= cutoff
            ):
                self._invalidate_in_conn(conn, review_id=review_id, reason="SOURCE_DELETED", now=commit_now)
                return
            admission_check()
            cov, final_status = self._compute_review_coverage(
                conn, review_row=live, synthesis_done=synth_ok
            )
            conn.execute(
                "UPDATE yy_media_review_jobs SET status=?,coverage_json=?,synthesis_json=?,reason_code=?,revision=revision+1,updated_at=? WHERE id=?",
                (
                    final_status,
                    _json_compact(cov),
                    synth_json,
                    synth_err if not synth_ok and synth_err else live["reason_code"],
                    commit_now,
                    review_id,
                ),
            )

    def _maybe_notify_review_complete(self, review_id: str) -> str | None:
        if getattr(self.runtime, "delivery", None) is None:
            return None
        row = self.repo.connection.execute(
            "SELECT * FROM yy_media_review_jobs WHERE id=?", (review_id,)
        ).fetchone()
        if (
            row is None
            or not row["notify_on_complete"]
            or row["notified_speech_id"] is not None
            or row["status"] in ("queued", "running", "paused", "cancelled", "source_invalidated")
        ):
            return row["notified_speech_id"] if row else None
        cutoff = _cutoff_seq(self.repo.connection)
        ev = self.repo.connection.execute(
            "SELECT id,revision,status,ingest_seq FROM yy_evidence WHERE id=? AND scope=?",
            (row["source_evidence_id"], row["scope"]),
        ).fetchone()
        if (
            ev is None
            or ev["status"] != "active"
            or ev["revision"] != row["source_evidence_revision"]
            or ev["ingest_seq"] <= cutoff
        ):
            return None
        formatted = self._format_review(self.repo.connection, row, include_segments=False)
        status_text = formatted["status_text"]
        overall = ((formatted.get("synthesis") or {}).get("overall_summary") or "").strip()
        body = f"{status_text}\n{overall}"[:900] if overall and row["status"] == "complete" else status_text[:900]
        conv = self.repo.connection.execute(
            "SELECT revision FROM yy_conversations WHERE scope=?", (row["scope"],)
        ).fetchone()
        conv_rev = int(conv["revision"]) if conv else 0
        identity_kwargs: dict[str, Any] = {}
        if getattr(self.runtime, "persons", None) is not None:
            route = self.repo.connection.execute(
                "SELECT account_id FROM yy_m3x_routes WHERE evidence_id=? AND scope=?",
                (row["source_evidence_id"], row["scope"]),
            ).fetchone()
            if route:
                snap = self.runtime.persons.snapshot(route["account_id"])
                identity_kwargs = {
                    "identity_account": snap["id"],
                    "identity_revision": snap["revision"],
                    "identity_person": snap["person_id"],
                }
        now = self.clock()
        speech = self.runtime.delivery.enqueue(
            SpeechRequest(
                command_id=f"media-review-complete:{review_id}:v{row['plan_version']}",
                scope=row["scope"],
                cause_id=f"media-review-notify:{review_id}",
                purpose="proactive",
                text=body,
                expected_conversation_revision=conv_rev,
                expires_at=now + 3_600_000,
                evidence_refs=(EvidenceRef(id=ev["id"], revision=ev["revision"]),),
                **identity_kwargs,
            )
        )
        with self.repo.transaction() as conn:
            conn.execute(
                "UPDATE yy_media_review_jobs SET notified_speech_id=? WHERE id=? AND notified_speech_id IS NULL",
                (speech["id"], review_id),
            )
        return speech["id"]

    def list_reviews(self, scope: str, *, limit: int = 10) -> list[dict[str, Any]]:
        """List active non-reset media reviews scoped strictly to one conversation."""
        if not has_media_review_tables(self.repo.connection):
            return []
        try:
            ScopeKey.parse(scope)
        except ValueError:
            return []
        cutoff = _cutoff_seq(self.repo.connection)
        rows = self.repo.connection.execute(
            "SELECT j.* FROM yy_media_review_jobs j "
            "JOIN yy_evidence e ON e.id=j.source_evidence_id AND e.scope=j.scope "
            "WHERE j.scope=? AND e.status='active' AND e.revision=j.source_evidence_revision AND e.ingest_seq>? "
            "ORDER BY j.updated_at DESC, j.id DESC LIMIT ?",
            (scope, cutoff, max(1, min(limit, 50))),
        ).fetchall()
        return [self._format_review(self.repo.connection, r, include_segments=False) for r in rows]

    async def query_review(
        self,
        review_id: str,
        *,
        scope: str,
        question: str,
        range_ms: tuple[int, int] | None = None,
        reinspect: bool = False,
        frame_count: int | None = None,
        crop: tuple[int, int, int, int] | None = None,
        segment_source_resolver=None,
        deadline_ms: int | None = None,
        visual_mode: str | None = None,
        video_include_audio: bool | None = None,
        focus: str | None = None,
        track_focus: str | None = None,
        step_admission_check=None,
    ) -> dict[str, Any]:
        """Answer timeline follow-up questions and optionally run targeted secondary re-inspection."""
        if not is_media_full_review_enabled(self.runtime):
            raise StoreError("MVP0_CAPABILITY_DISABLED")
        row = self.repo.connection.execute(
            "SELECT * FROM yy_media_review_jobs WHERE id=?", (review_id,)
        ).fetchone()
        if row is None:
            raise StoreError("STALE_CONTEXT")
        if row["scope"] != scope:
            raise StoreError("SCOPE_DENIED")
        if row["status"] == "source_invalidated":
            raise StoreError("SOURCE_DELETED")
        cutoff = _cutoff_seq(self.repo.connection)
        ev = self.repo.connection.execute(
            "SELECT id,revision,status,ingest_seq FROM yy_evidence WHERE id=? AND scope=?",
            (row["source_evidence_id"], scope),
        ).fetchone()
        if (
            ev is None
            or ev["status"] != "active"
            or ev["revision"] != row["source_evidence_revision"]
            or ev["ingest_seq"] <= cutoff
        ):
            with self.repo.transaction() as conn:
                self._invalidate_in_conn(conn, review_id=review_id, reason="SOURCE_DELETED", now=self.clock())
            raise StoreError("SOURCE_DELETED")

        formatted = self._format_review(self.repo.connection, row, include_segments=True)
        out = search_review_timeline(formatted, question=question, range_ms=range_ms)
        if reinspect and formatted.get("segments"):
            seg_rows = self.repo.connection.execute(
                "SELECT * FROM yy_media_review_segments WHERE review_id=? ORDER BY segment_index ASC",
                (review_id,),
            ).fetchall()

            r_start: int | None = None
            r_end: int | None = None
            direct_windows: list[tuple[int, int]] | None = None
            if range_ms is not None and range_ms[1] > range_ms[0] >= 0:
                r_start = int(range_ms[0])
                r_end = int(range_ms[1])
                dur_ms = row["duration_ms"]
                if isinstance(dur_ms, int) and dur_ms > 0:
                    if r_start >= dur_ms:
                        out["reinspection"] = {
                            "status": "range_unavailable",
                            "reason": "OUT_OF_DURATION",
                            "planned_range_ms": [r_start, r_end],
                        }
                        return out
                    r_end = min(r_end, dur_ms)
            else:
                q_lower = (question or "").lower()
                want_head = any(w in q_lower for w in ("开头", "片头", "一开始", "起初", "首先", "head", "start"))
                want_tail = any(
                    w in q_lower
                    for w in ("结尾", "片尾", "最后", "结局", "反转", "转折", "call back", "呼应", "tail", "ending")
                )
                t_start = int(row["target_start_ms"] or 0)
                t_end = row["target_end_ms"] or (
                    row["duration_ms"] if row["mode"] == "full" else None
                )
                head_seg = next(
                    (sr for sr in seg_rows if int(sr["start_ms"]) <= t_start + 100),
                    None,
                )
                tail_seg = (
                    next(
                        (sr for sr in reversed(seg_rows) if int(sr["end_ms"]) >= t_end - 100),
                        None,
                    )
                    if isinstance(t_end, int) and t_end > t_start
                    else None
                )
                matched_segs = out.get("matched_segments") or []
                if (
                    want_head
                    and want_tail
                    and head_seg is not None
                    and tail_seg is not None
                    and head_seg["id"] != tail_seg["id"]
                ):
                    direct_windows = [
                        (int(head_seg["start_ms"]), int(head_seg["end_ms"])),
                        (int(tail_seg["start_ms"]), int(tail_seg["end_ms"])),
                    ]
                elif matched_segs:
                    seg_by_idx = {int(sr["segment_index"]): sr for sr in seg_rows}
                    want_cross = any(
                        w in q_lower
                        for w in ("呼应", "对比", "前后", "关系", "两处", "分别", "callback")
                    )
                    picked_srs = []
                    seen_idx: set[int] = set()
                    for ms_item in matched_segs:
                        idx = int(ms_item["segment_index"])
                        if idx in seg_by_idx and idx not in seen_idx:
                            seen_idx.add(idx)
                            picked_srs.append(seg_by_idx[idx])
                        if len(picked_srs) >= (REINSPECT_MAX_WINDOWS if want_cross else 1):
                            break
                    picked_srs.sort(key=lambda s: int(s["start_ms"]))
                    direct_windows = [
                        (int(s["start_ms"]), int(s["end_ms"])) for s in picked_srs
                    ]
                elif want_head and head_seg is not None:
                    direct_windows = [(int(head_seg["start_ms"]), int(head_seg["end_ms"]))]
                elif want_tail and tail_seg is not None:
                    direct_windows = [(int(tail_seg["start_ms"]), int(tail_seg["end_ms"]))]
                if direct_windows:
                    r_start = min(w[0] for w in direct_windows)
                    r_end = max(w[1] for w in direct_windows)

            if r_start is None or r_end is None or r_end <= r_start:
                out["reinspection"] = {
                    "status": "target_unresolved",
                    "reason": "NO_MATCHED_SEGMENT",
                    "message": "未定位到需要复核的具体片段，请提供时间范围或更具体的画面/台词线索。",
                }
                return out

            if direct_windows is not None:
                sub_windows = direct_windows
            else:
                sub_windows = []
                cursor = r_start
                while cursor < r_end:
                    sub_end = min(r_end, cursor + REINSPECT_MAX_WINDOW_MS)
                    sub_windows.append((cursor, sub_end))
                    cursor = sub_end

            if len(sub_windows) > REINSPECT_MAX_WINDOWS:
                out["reinspection"] = {
                    "status": "range_too_large_for_foreground",
                    "reason": "REINSPECT_WINDOW_LIMIT_EXCEEDED",
                    "planned_range_ms": [r_start, r_end],
                    "max_foreground_ms": REINSPECT_MAX_WINDOWS * REINSPECT_MAX_WINDOW_MS,
                    "suggested_action": "start_range_review",
                }
                return out

            if deadline_ms is not None:
                remaining_ms = deadline_ms - self.clock()
                available_ms = remaining_ms - REINSPECT_REPLY_RESERVE_MS
                if available_ms < REINSPECT_MIN_WORK_MS:
                    out["reinspection"] = {
                        "status": "time_unavailable",
                        "reason": "CONVERSATION_DEADLINE_INSUFFICIENT",
                        "planned_range_ms": [r_start, r_end],
                        "remaining_ms": max(0, remaining_ms),
                        "suggested_action": "use_existing_or_background",
                    }
                    return out

            def _pick_seg(w_start: int, w_end: int):
                for sr in seg_rows:
                    if int(sr["start_ms"]) < w_end and w_start < int(sr["end_ms"]):
                        return sr
                return seg_rows[-1]

            def check_active() -> None:
                if step_admission_check is not None:
                    step_admission_check()
                c = _cutoff_seq(self.repo.connection)
                cur_r = self.repo.connection.execute(
                    "SELECT status FROM yy_media_review_jobs WHERE id=?", (review_id,)
                ).fetchone()
                cur_e = self.repo.connection.execute(
                    "SELECT revision,status,ingest_seq FROM yy_evidence WHERE id=? AND scope=?",
                    (row["source_evidence_id"], scope),
                ).fetchone()
                if (
                    cur_r is None
                    or cur_r["status"] == "source_invalidated"
                    or cur_e is None
                    or cur_e["status"] != "active"
                    or cur_e["revision"] != row["source_evidence_revision"]
                    or cur_e["ingest_seq"] <= c
                ):
                    raise StoreError("SOURCE_DELETED")

            has_video_binding = (
                getattr(getattr(self.runtime.gateway, "adapter", None), "video_binding", None)
                is not None
            )
            if visual_mode is None:
                if focus == "visual_detail" or crop is not None:
                    resolved_visual_mode = "frames"
                elif (
                    is_media_route_adaptive_enabled(self.runtime)
                    and has_video_binding
                    and (
                        focus == "action_sequence"
                        or (focus is None and _VIDEO_CLIP_INTENT.search(question or ""))
                    )
                ):
                    resolved_visual_mode = "video_clip"
                else:
                    resolved_visual_mode = "frames"
            else:
                resolved_visual_mode = visual_mode

            if video_include_audio is None:
                resolved_video_include_audio = bool(
                    resolved_visual_mode == "video_clip" and focus != "visual_detail"
                )
            else:
                resolved_video_include_audio = bool(video_include_audio)

            effective_fc = int(
                frame_count
                or max(4, max(int(_pick_seg(ws, we)["frame_count"]) for ws, we in sub_windows))
            )
            obs_dedup = _supplemental_dedup_key(
                review_id,
                r_start,
                r_end,
                resolved_visual_mode,
                effective_fc,
                crop,
                resolved_video_include_audio,
                question,
                window_ranges=sub_windows,
                track_focus=track_focus,
            )
            if has_media_review_observations_table(self.repo.connection):
                cached_obs = self.repo.connection.execute(
                    "SELECT id,result_json FROM yy_media_review_observations "
                    "WHERE review_id=? AND scope=? AND dedup_key=? AND status='observed'",
                    (review_id, scope, obs_dedup),
                ).fetchone()
                if cached_obs is not None:
                    check_active()
                    cached_res = json.loads(cached_obs["result_json"] or "{}")
                    out["reinspection"] = {
                        **cached_res,
                        "observation_id": cached_obs["id"],
                        "reused": True,
                    }
                    return out

            base_req = self._budgeted_model_request(row)
            window_items: list[dict[str, Any]] = []
            seg_indices: list[int] = []
            for w_start, w_end in sub_windows:
                seg_row = _pick_seg(w_start, w_end)
                seg_idx = int(seg_row["segment_index"])
                if seg_idx not in seg_indices:
                    seg_indices.append(seg_idx)
                win_req = base_req
                win_timeout_s = 60.0
                if deadline_ms is not None:
                    now_ms = self.clock()
                    budget_end = deadline_ms - REINSPECT_REPLY_RESERVE_MS
                    avail_ms = budget_end - now_ms
                    if avail_ms < REINSPECT_MIN_WORK_MS:
                        window_items.append(
                            {
                                "segment_index": seg_idx,
                                "planned_range_ms": [w_start, w_end],
                                "status": "time_unavailable",
                                "reason": "CONVERSATION_DEADLINE_INSUFFICIENT",
                            }
                        )
                        break
                    win_timeout_s = min(60.0, max(1.0, avail_ms / 1000.0))
                    # TemporalMedia._model reserves 10s before gateway deadline, so preserve the full reply buffer.
                    win_req = base_req.model_copy(
                        update={"deadline": min(base_req.deadline, budget_end + 10_000)}
                    )

                win_plan = {
                    "index": seg_idx,
                    "start_ms": w_start,
                    "end_ms": w_end,
                    "fetch_start_ms": w_start,
                    "fetch_end_ms": w_end,
                    "frame_count": int(frame_count or max(4, int(seg_row["frame_count"]))),
                }
                window = {**win_plan, "segment_index": seg_idx}
                item = await self._segment_item(row, window, segment_source_resolver, check_active)
                re_obs = await observe_media_segment(
                    self.runtime,
                    win_req,
                    item=item,
                    window_plan=win_plan,
                    admission_check=check_active,
                    detect_hard_subtitles=bool(crop or row["detect_hard_subtitles"]),
                    hard_subtitle_crop=crop,
                    visual_crop=crop,
                    question=question,
                    model_timeout_s=win_timeout_s,
                    parallel_modalities=True,
                    visual_mode=resolved_visual_mode,
                    video_include_audio=resolved_video_include_audio,
                    **({"track_focus": track_focus} if track_focus else {}),
                )
                check_active()
                clipped = _clip_reinspection(re_obs, w_start, w_end)
                clipped["segment_index"] = seg_idx
                window_items.append(clipped)

            if len(window_items) == 1 and len(sub_windows) == 1:
                re_payload = window_items[0]
            else:
                re_payload = _aggregate_reinspections(
                    window_items,
                    seg_indices,
                    r_start,
                    r_end,
                    window_ranges_ms=[[ws, we] for ws, we in sub_windows],
                )

            if (
                re_payload.get("status") == "observed"
                and has_media_review_observations_table(self.repo.connection)
            ):
                clean_payload = _sanitize_supplemental_result(re_payload)
                obs_id = str(uuid5(NAMESPACE_URL, f"yingying:obs:{obs_dedup}"))
                obs_now = self.clock()
                with self.repo.transaction() as conn:
                    c_tx = _cutoff_seq(conn)
                    cur_r = conn.execute(
                        "SELECT status,revision FROM yy_media_review_jobs WHERE id=?",
                        (review_id,),
                    ).fetchone()
                    cur_e = conn.execute(
                        "SELECT revision,status,ingest_seq FROM yy_evidence WHERE id=? AND scope=?",
                        (row["source_evidence_id"], scope),
                    ).fetchone()
                    if (
                        cur_r is None
                        or cur_r["status"] == "source_invalidated"
                        or cur_e is None
                        or cur_e["status"] != "active"
                        or cur_e["revision"] != row["source_evidence_revision"]
                        or cur_e["ingest_seq"] <= c_tx
                    ):
                        raise StoreError("SOURCE_DELETED")
                    conn.execute(
                        "INSERT INTO yy_media_review_observations("
                        "id,review_id,scope,segment_index,start_ms,end_ms,visual_mode,frame_count,"
                        "crop_json,video_include_audio,question,dedup_key,status,result_json,created_at,updated_at"
                        ") VALUES(?,?,?,?,?,?,?,?,?,?,?,?,'observed',?,?,?) "
                        "ON CONFLICT(dedup_key) DO UPDATE SET status='observed',result_json=excluded.result_json,updated_at=excluded.updated_at",
                        (
                            obs_id,
                            review_id,
                            scope,
                            seg_indices[0] if len(seg_indices) == 1 else None,
                            int(r_start),
                            int(r_end),
                            resolved_visual_mode,
                            effective_fc,
                            _json_compact(list(crop)) if crop else "",
                            1 if resolved_video_include_audio else 0,
                            (question or "")[:512],
                            obs_dedup,
                            _json_compact(clean_payload),
                            obs_now,
                            obs_now,
                        ),
                    )
                    excess = conn.execute(
                        "SELECT id FROM yy_media_review_observations WHERE review_id=? AND status='observed' "
                        "ORDER BY created_at DESC, id DESC LIMIT -1 OFFSET ?",
                        (review_id, MAX_SUPPLEMENTAL_OBSERVATIONS_PER_REVIEW),
                    ).fetchall()
                    if excess:
                        ph = ",".join("?" for _ in excess)
                        conn.execute(
                            f"DELETE FROM yy_media_review_observations WHERE id IN ({ph})",
                            tuple(x["id"] for x in excess),
                        )
                re_payload["observation_id"] = obs_id
                re_payload["reused"] = False
            out["reinspection"] = re_payload
        return out

    def submit_interest_review(
        self,
        *,
        desire_id: str,
        scope: str,
        account_id: str = "",
        source_evidence_id: str,
        media_platform: str,
        media_key: str,
        media_version: str = "",
        question: str = "",
        duration_ms: int | None = None,
        mode: str = "full",
        target_range_ms: TimeRangeMs | None = None,
        window_ms: int = BASELINE_WINDOW_MS,
        detect_hard_subtitles: bool = False,
        bind_active_task: bool = True,
    ) -> dict[str, Any]:
        """Submit an autonomous-interest action-phase deep media review and track active_task_id."""
        if not is_media_full_review_enabled(self.runtime):
            raise StoreError("MVP0_CAPABILITY_DISABLED")
        if mode not in ("full", "range"):
            raise StoreError("INVALID_INPUT")
        if mode == "range" and target_range_ms is None:
            raise StoreError("INVALID_INPUT")

        plan_version = f"interest:{desire_id}"
        t_start_ms = target_range_ms.start_ms if target_range_ms else 0
        t_end_ms = (
            target_range_ms.end_ms
            if target_range_ms
            else (duration_ms if isinstance(duration_ms, int) and duration_ms > 0 else None)
        )
        base_digest = hashlib.sha256(
            _json_compact(
                [
                    scope,
                    account_id or "",
                    source_evidence_id,
                    media_platform,
                    media_key,
                    media_version or "",
                    mode,
                    t_start_ms,
                    t_end_ms,
                    plan_version,
                ]
            ).encode("utf-8")
        ).hexdigest()[:32]
        base_dedup = f"media-review:{base_digest}"

        task_id: str | None = None
        now = self.clock()
        with self.repo.transaction() as conn:
            desire = conn.execute(
                "SELECT * FROM yy_desires WHERE id=?", (desire_id,)
            ).fetchone()
            if desire is None or desire["source_invalidated"]:
                raise StoreError("STALE_CONTEXT")
            if desire["scope"] != scope:
                raise StoreError("SCOPE_DENIED")
            cutoff = _cutoff_seq(conn)
            ev = conn.execute(
                "SELECT id FROM yy_evidence WHERE id=? AND scope=? AND status='active' AND ingest_seq>?",
                (source_evidence_id, scope, cutoff),
            ).fetchone()
            if ev is None:
                raise StoreError("STALE_CONTEXT")

            existing_active = conn.execute(
                "SELECT * FROM yy_media_review_jobs WHERE (dedup_key=? OR dedup_key LIKE ?) "
                "AND status NOT IN ('cancelled','source_invalidated') ORDER BY created_at DESC LIMIT 1",
                (base_dedup, base_dedup + ":%"),
            ).fetchone()
            if existing_active is not None:
                return self._format_review(conn, existing_active)

            windows = plan_full_baseline_windows(
                duration_ms, target_range_ms=target_range_ms, window_ms=window_ms
            )
            if not windows:
                raise StoreError("INVALID_INPUT")

            if bind_active_task and _has_review_interest_columns(conn):
                if desire["active_task_id"]:
                    active_t = conn.execute(
                        "SELECT state FROM yy_tasks WHERE id=?",
                        (desire["active_task_id"],),
                    ).fetchone()
                    if active_t is None or active_t["state"] not in (
                        "succeeded",
                        "failed",
                        "cancelled",
                        "expired",
                    ):
                        raise StoreError("RESOURCE_BUSY")
                from .memory.links import link_evidence

                used_t = conn.execute(
                    "SELECT COUNT(*) FROM yy_media_review_jobs WHERE desire_id=?",
                    (desire_id,),
                ).fetchone()[0]
                task_id = str(
                    uuid5(
                        NAMESPACE_URL,
                        f"yingying:interest-media-task:{desire_id}:{desire['revision']}:{used_t}",
                    )
                )
                spec = {
                    "executor": "media_review",
                    "operation": mode,
                    "media_platform": media_platform,
                    "media_key": media_key,
                    "target_range_ms": [t_start_ms, t_end_ms] if t_end_ms is not None else None,
                    "query": (question or "")[:512],
                    "origin_desire": desire_id,
                }
                serialized = _json_compact(spec)
                conn.execute(
                    "INSERT INTO yy_tasks(id,revision,created_at,updated_at,origin,origin_id,scope,goal,spec_json,spec_digest,state,priority,deadline_at) "
                    "VALUES(?,1,?,?,'desire',?,?,?,?,?,'running',40,?)",
                    (
                        task_id,
                        now,
                        now,
                        desire_id,
                        scope,
                        desire["text"],
                        serialized,
                        hashlib.sha256(serialized.encode("utf-8")).hexdigest(),
                        now + 86_400_000,
                    ),
                )
                conn.execute(
                    "INSERT INTO yy_task_steps VALUES(?,0,'media_review','running',NULL,NULL)",
                    (task_id,),
                )
                link_evidence(
                    conn,
                    owner_kind="task",
                    owner_id=task_id,
                    evidence_id=source_evidence_id,
                    relation="source",
                )
                conn.execute(
                    "UPDATE yy_desires SET state='active',active_task_id=?,revision=revision+1,updated_at=? WHERE id=?",
                    (task_id, now, desire_id),
                )

        return self.submit_review(
            scope=scope,
            account_id=account_id,
            source_evidence_id=source_evidence_id,
            media_platform=media_platform,
            media_key=media_key,
            media_version=media_version,
            request_text=question,
            duration_ms=duration_ms,
            mode=mode,
            target_range_ms=target_range_ms,
            window_ms=window_ms,
            detect_hard_subtitles=detect_hard_subtitles,
            notify_on_complete=False,
            plan_version=plan_version,
            desire_id=desire_id,
            interest_task_id=task_id,
        )

    def _finalize_interest_review(self, review_id: str) -> None:
        """Deterministically release active_task_id and feed autonomous-interest results on terminal state."""
        from .autonomous_interest import (
            has_interest_stage_b_tables,
            is_autonomous_interest_enabled,
        )

        conn = self.repo.connection
        if not _has_review_interest_columns(conn):
            return
        row = conn.execute(
            "SELECT * FROM yy_media_review_jobs WHERE id=?", (review_id,)
        ).fetchone()
        if row is None or not row["desire_id"]:
            return
        st = row["status"]
        if st not in ("complete", "partial", "failed", "cancelled", "source_invalidated"):
            return

        desire_id = row["desire_id"]
        tid = row["interest_task_id"]
        obs_count = conn.execute(
            "SELECT COUNT(*) FROM yy_media_review_segments WHERE review_id=? AND status='observed'",
            (review_id,),
        ).fetchone()[0]
        now = self.clock()

        if tid:
            if st == "complete" or (st == "partial" and obs_count > 0):
                t_state = "succeeded"
                s_ref = row["source_evidence_id"]
            elif st in ("cancelled", "source_invalidated"):
                t_state = "cancelled"
                s_ref = None
            else:
                t_state = "failed"
                s_ref = None
            with self.repo.transaction() as tx:
                tx.execute(
                    "UPDATE yy_tasks SET state=CASE WHEN state IN ('succeeded','failed','cancelled','expired') THEN state ELSE ? END,"
                    "source_invalidated=CASE WHEN ?='source_invalidated' THEN 1 ELSE source_invalidated END,"
                    "revision=revision+1,updated_at=? "
                    "WHERE id=? AND (state NOT IN ('succeeded','failed','cancelled','expired') OR (?='source_invalidated' AND source_invalidated=0))",
                    (t_state, st, now, tid, st),
                )
                tx.execute(
                    "UPDATE yy_task_steps SET state=?, result_ref=COALESCE(result_ref, ?) "
                    "WHERE task_id=? AND state IN ('prepared','running')",
                    (t_state, s_ref, tid),
                )
                tx.execute(
                    "UPDATE yy_desires SET active_task_id=NULL,state=CASE WHEN state='active' THEN 'later' ELSE state END,"
                    "revision=revision+1,updated_at=? WHERE id=? AND active_task_id=?",
                    (now, desire_id, tid),
                )

        if st not in ("complete", "partial") or obs_count <= 0:
            return
        if not is_autonomous_interest_enabled(self.runtime) or not has_interest_stage_b_tables(conn):
            return
        cutoff = _cutoff_seq(conn)
        ev = conn.execute(
            "SELECT id,revision,status,ingest_seq FROM yy_evidence WHERE id=? AND scope=?",
            (row["source_evidence_id"], row["scope"]),
        ).fetchone()
        desire = conn.execute(
            "SELECT * FROM yy_desires WHERE id=? AND scope=?",
            (desire_id, row["scope"]),
        ).fetchone()
        if (
            ev is None
            or ev["status"] != "active"
            or ev["revision"] != row["source_evidence_revision"]
            or ev["ingest_seq"] <= cutoff
            or desire is None
            or desire["source_invalidated"]
        ):
            return

        ret = self.record_review_to_interest(
            review_id,
            desire_id=desire_id,
            scope=row["scope"],
            interest_effect="continued",
        )
        fresh_desire = conn.execute(
            "SELECT * FROM yy_desires WHERE id=? AND scope=?",
            (desire_id, row["scope"]),
        ).fetchone()
        cmd_id = f"media-review-result:{review_id}"
        if (
            fresh_desire is not None
            and not fresh_desire["source_invalidated"]
            and fresh_desire["state"] in ("spark", "later", "ready", "active")
            and getattr(self.runtime, "mind", None) is not None
            and not conn.execute(
                "SELECT 1 FROM yy_commands WHERE command_id=?", (cmd_id,)
            ).fetchone()
        ):
            self.runtime.mind.apply_interest_result(
                command_id=cmd_id,
                scope=row["scope"],
                desire_id=desire_id,
                expected_revision=fresh_desire["revision"],
                interest_effect="continued",
                revisable_view=str(ret.get("revisable_view") or ""),
                updated_question="",
                next_review_at=None,
                evidence_refs=(EvidenceRef(id=ev["id"], revision=ev["revision"]),),
            )
        life = getattr(self.runtime, "life", None)
        if life is not None and hasattr(life, "_queue_review"):
            life._queue_review(desire_id, row["scope"], f"media-review:{review_id}")

    def record_review_to_interest(
        self,
        review_id: str,
        *,
        desire_id: str,
        scope: str,
        interest_effect: str = "continued",
        updated_question: str = "",
    ) -> dict[str, Any]:
        """Feed completed/partial media synthesis back into autonomous interest ledger safely."""
        from .autonomous_interest import has_interest_tables, record_interest_result_return

        if interest_effect not in (
            "satisfied",
            "paused",
            "continued",
            "question_changed",
            "faded",
            "no_change",
        ):
            raise StoreError("INVALID_INPUT")
        conn = self.repo.connection
        if not has_interest_tables(conn):
            raise StoreError("STORAGE_UNAVAILABLE")
        row = conn.execute(
            "SELECT * FROM yy_media_review_jobs WHERE id=?", (review_id,)
        ).fetchone()
        if row is None:
            raise StoreError("STALE_CONTEXT")
        if row["scope"] != scope:
            raise StoreError("SCOPE_DENIED")
        if row["status"] == "source_invalidated":
            raise StoreError("SOURCE_DELETED")
        cutoff = _cutoff_seq(conn)
        ev = conn.execute(
            "SELECT id,revision,status,ingest_seq FROM yy_evidence WHERE id=? AND scope=?",
            (row["source_evidence_id"], scope),
        ).fetchone()
        if (
            ev is None
            or ev["status"] != "active"
            or ev["revision"] != row["source_evidence_revision"]
            or ev["ingest_seq"] <= cutoff
        ):
            raise StoreError("SOURCE_DELETED")
        desire = conn.execute(
            "SELECT id,scope,source_invalidated FROM yy_desires WHERE id=?", (desire_id,)
        ).fetchone()
        if desire is None or desire["source_invalidated"] or desire["scope"] != scope:
            raise StoreError("STALE_CONTEXT")

        formatted = self._format_review(conn, row, include_segments=False)
        synthesis = formatted.get("synthesis") or {}
        overall = (synthesis.get("overall_summary") or "").strip()
        exp_summary = f"{formatted['status_text']} {overall}".strip()[:512]
        revisable = (
            synthesis.get("ending_twist")
            or (synthesis.get("causal_links")[0] if synthesis.get("causal_links") else "")
            or overall
            or formatted["status_text"]
        )[:512]
        task_id = row["interest_task_id"] if "interest_task_id" in row.keys() else None
        with self.repo.transaction() as tx:
            return record_interest_result_return(
                tx,
                desire_id=desire_id,
                scope=scope,
                dedup_key=f"media-review:{review_id}:desire:{desire_id}",
                experience_summary=exp_summary,
                revisable_view=revisable,
                interest_effect=interest_effect,
                updated_question=updated_question,
                now_ms=self.clock(),
                task_id=task_id,
                evidence_id=ev["id"],
                link_projection_evidence_id=ev["id"],
            )
