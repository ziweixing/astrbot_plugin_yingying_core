"""Batch B multimodal segment and full-baseline observation pipeline."""

from __future__ import annotations

import inspect
import re
from typing import Any

from .media_timeline import (
    BASELINE_WINDOW_MS,
    TimeRangeMs,
    compute_gaps_ms,
    evaluate_coverage,
    merge_intervals_ms,
    plan_full_baseline_windows,
)
from .temporal_media import TemporalInput

DEFAULT_HARD_SUBTITLE_CROP = (50, 760, 950, 985)
RETRYABLE_MODALITY_STATUS = frozenset({"not_attempted", "model_failed", "model_timeout", "time_unavailable", "unreadable", "no_samples"})


def sound_coverage_ranges_ms(sound: dict[str, Any] | None) -> list[list[int]]:
    """Return actual source audio intervals covered by a sound observation."""
    if not sound:
        return []
    waveform = sound.get("waveform") or {}
    wf_status = waveform.get("status")
    if wf_status == "measured" and sound.get("status") in ("observed", "measured_only"):
        return [list(r) for r in (waveform.get("coverage_ranges_ms") or ())]
    if sound.get("status") != "observed" or wf_status in ("unreadable", "no_samples"):
        return []
    return [list(sound["clip_range_ms"])] if sound.get("clip_range_ms") else []

# These measurable claims are issued separately from free-form model prose.
_AUDIO_MEASUREMENT_CLAIM = re.compile(
    r"静音|无声|没有.{0,4}(?:声音|声响)|无.{0,3}可听|没.{0,3}听到.{0,4}(?:声音|声响)|"
    r"(?:寂静|安静|静默)|赫兹|频率|\b[km]?hz\b|\bsilen(?:t|ce)\b|\b(?:no sound|inaudible)\b",
    re.IGNORECASE,
)


def omit_model_audio_measurements(text: str) -> str:
    """Keep qualitative observations, leaving silence and frequency to the waveform."""
    clauses = re.split(r"([，,；;。！？!?\n]+)", text)
    return "".join(
        clause + (clauses[index + 1] if index + 1 < len(clauses) else "")
        for index, clause in enumerate(clauses)
        if index % 2 == 0 and not _AUDIO_MEASUREMENT_CLAIM.search(clause)
    ).strip(" ，,；;。\n")


def slice_timed_cues(
    cues: list[dict[str, Any]] | tuple[dict[str, Any], ...],
    start_ms: int,
    end_ms: int,
) -> dict[str, Any]:
    """Slice timed subtitle cues overlapping [start_ms, end_ms) with coverage & gaps."""
    target = TimeRangeMs(start_ms=start_ms, end_ms=end_ms)
    overlapping: list[dict[str, Any]] = []
    covered_spans: list[TimeRangeMs] = []
    for raw in cues or ():
        if "start_ms" in raw and "end_ms" in raw:
            c_start = int(raw["start_ms"])
            c_end = int(raw["end_ms"])
        else:
            c_start = round(float(raw.get("start", 0.0)) * 1000)
            c_end = round(float(raw.get("end", 0.0)) * 1000)
        if c_start < end_ms and c_end > start_ms and c_end > c_start:
            entry: dict[str, Any] = {
                "start_ms": c_start,
                "end_ms": c_end,
                "text": str(raw.get("text") or ""),
            }
            for opt in ("index", "language", "speaker"):
                if raw.get(opt) is not None:
                    entry[opt] = raw[opt]
            overlapping.append(entry)
            clamped = TimeRangeMs(start_ms=c_start, end_ms=c_end).clamp(end_ms)
            if clamped is not None:
                left = max(target.start_ms, clamped.start_ms)
                right = min(target.end_ms, clamped.end_ms)
                if right > left:
                    covered_spans.append(TimeRangeMs(start_ms=left, end_ms=right))
    merged = merge_intervals_ms(covered_spans)
    gaps = compute_gaps_ms(target, merged)
    return {
        "cues": overlapping,
        "covered_ms": [seg.to_list() for seg in merged],
        "gaps_ms": [gap.to_list() for gap in gaps],
    }


def _fallback_tracks(obs: dict[str, Any], *, is_audio_only: bool) -> dict[str, str]:
    status = obs.get("status")
    if status in ("media_unreadable", "ffmpeg_unavailable", "media_unavailable", "range_unavailable"):
        return {
            "video": "not_applicable" if is_audio_only else "unknown",
            "audio": "unknown",
            "subtitle": "unknown",
        }
    return {
        "video": "not_applicable" if is_audio_only else "unknown",
        "audio": "unknown",
        "subtitle": "not_applicable",
    }


async def observe_media_segment(
    runtime,
    request,
    *,
    item: TemporalInput,
    window_plan: dict[str, Any],
    admission_check,
    timed_subtitles: list[dict[str, Any]] | tuple[dict[str, Any], ...] | None = None,
    detect_hard_subtitles: bool = False,
    hard_subtitle_crop: tuple[int, int, int, int] | None = None,
    visual_crop: tuple[int, int, int, int] | None = None,
    force_asr: bool = False,
    question: str | None = None,
    model_timeout_s: float | None = None,
    parallel_modalities: bool | None = None,
    visual_mode: str = "frames",
    video_include_audio: bool = False,
    previous_observation: dict[str, Any] | None = None,
    checkpoint=None,
    track_focus: str | None = None,
    adaptive_preanalysis: bool = False,
    skip_asr_on_non_speech: bool = False,
) -> dict[str, Any]:
    """Observe a window once, reusing successful tracks from earlier attempts."""
    fetch_start_ms = int(window_plan["fetch_start_ms"])
    fetch_end_ms = int(window_plan["fetch_end_ms"])
    fetch_start_s = fetch_start_ms / 1000.0
    fetch_end_s = fetch_end_ms / 1000.0
    media_type = str(item.origin.get("media_type") or "video")
    is_audio_only = media_type == "audio"

    if timed_subtitles is None:
        timed_subtitles = item.origin.get("timed_subtitles")
    ext_sub = slice_timed_cues(timed_subtitles or (), fetch_start_ms, fetch_end_ms)
    full_sub_track = bool(item.origin.get("timed_subtitles_full_track"))
    covers_ms = item.origin.get("timed_subtitles_covers_ms")
    sub_covers_window = bool(ext_sub["cues"]) or (
        full_sub_track
        and isinstance(covers_ms, (list, tuple))
        and len(covers_ms) == 2
        and fetch_start_ms < int(covers_ms[1])
        and fetch_end_ms > int(covers_ms[0])
        and fetch_start_ms >= int(covers_ms[0]) - 2000
        and fetch_end_ms <= int(covers_ms[1]) + 2000
    )
    modalities = [] if is_audio_only else ["frames", "subtitles"]
    if force_asr or (ext_sub["gaps_ms"] and not sub_covers_window):
        modalities.append("transcript")
    modalities.append("audio")
    if detect_hard_subtitles and not is_audio_only:
        modalities.append("hard_subtitles")
    if track_focus == "visual_detail" or track_focus == "action_sequence":
        modalities = [mode for mode in modalities if mode == "frames"]
    elif track_focus == "dialogue":
        modalities = [] if is_audio_only else ["subtitles"]
        modalities.extend(("transcript", "audio"))
        if detect_hard_subtitles and not is_audio_only:
            modalities.append("hard_subtitles")
    elif track_focus == "sound_detail":
        modalities = ["audio"]

    prior = previous_observation or {}
    saved = dict(prior.get("modalities") or {})
    if (
        not is_audio_only
        and saved.get("frames", {}).get("visual_mode")
        and saved["frames"].get("visual_mode") != visual_mode
    ):
        saved.pop("frames", None)
    prior_routes = [str(r) for r in (prior.get("attempted_routes") or ())]
    attempted_routes = (
        prior_routes
        if is_audio_only or visual_mode in prior_routes
        else [*prior_routes, visual_mode]
    )
    pending = [
        mode for mode in modalities
        if mode not in saved or saved[mode]["status"] in RETRYABLE_MODALITY_STATUS
    ]
    crop_box = list(hard_subtitle_crop or DEFAULT_HARD_SUBTITLE_CROP)
    parallel = (
        (model_timeout_s is not None)
        if parallel_modalities is None
        else bool(parallel_modalities)
    )
    options: dict[str, Any] = {
        "start": fetch_start_s,
        "end": fetch_end_s,
        "modalities": tuple(pending if parallel else (m for m in pending if m != "hard_subtitles")),
        "frame_count": int(window_plan["frame_count"]),
        "crop": list(visual_crop) if visual_crop is not None else None,
        "automatic": False,
        "audio_waveform": True,
        "parallel_modalities": parallel,
        "visual_mode": visual_mode,
        "video_include_audio": bool(video_include_audio),
        "question": question
        or "描述该时间段内实际看到的画面、字幕文字、台词和声音/音乐变化；区分观察和推断。",
    }
    if track_focus in ("overview", "dialogue"):
        options["waveform_only"] = True
    if track_focus == "overview":
        options["overview_scan"] = True
    if model_timeout_s is not None:
        options["model_timeout_s"] = model_timeout_s
    if detect_hard_subtitles:
        options["hard_subtitle_crop"] = crop_box
    if adaptive_preanalysis:
        options["adaptive_preanalysis"] = True
    if skip_asr_on_non_speech:
        options["skip_asr_on_non_speech"] = True

    def build(current):
        merged = dict(saved)
        for mode, result in (current.get("modalities") or {}).items():
            merged[mode] = result
            old_waveform = saved.get(mode, {}).get("waveform", {})
            if old_waveform.get("status") == "measured" and result.get("waveform", {}).get("status") != "measured":
                merged[mode] = {**result, "waveform": old_waveform}
        prev_timeline = prior.get("timeline") or {}
        timeline = current.get("timeline") or {}
        if prev_timeline.get("decoded_range_ms") and not timeline.get("decoded_range_ms"):
            timeline = prev_timeline
        status = current.get("status", "unknown")
        if status == "observed" or any(
            result.get("status") == "observed" or result.get("waveform", {}).get("status") == "measured"
            for result in merged.values()
        ) or sub_covers_window:
            status = "observed"
        raw = {
            **current,
            "status": status,
            "attempted_routes": attempted_routes,
            "modalities": merged,
            "timeline": {**timeline, "modalities": {
                **(prev_timeline.get("modalities") or {}),
                **(timeline.get("modalities") or {}),
            }},
        }
        return _segment_result(
            raw,
            window_plan,
            modalities,
            ext_sub,
            timed_subtitles,
            is_audio_only,
            sub_covers_window=sub_covers_window,
            visual_mode=visual_mode,
            attempted_routes=attempted_routes,
        )

    kwargs = {"checkpoint": lambda current: checkpoint(build(current))} if checkpoint is not None else {}
    obs = await runtime.media.observe_media(
        request, item=item, options=options, admission_check=admission_check, **kwargs
    ) if options["modalities"] else prior
    if not parallel and "hard_subtitles" in pending and (
        (obs.get("timeline") or {}).get("tracks") or {}
    ).get("video") == "applicable":
        hs_obs = await runtime.media.observe_media(
            request, item=item, options={
                **options,
                "visual_mode": "frames",
                "modalities": ("frames",),
                "frame_count": min(options["frame_count"], 6),
                "crop": crop_box,
                "question": "只提取并转写裁剪区域内实际可见的硬字幕或屏幕文字；无文字时明确回答无可见硬字幕。",
            }, admission_check=admission_check,
        )
        obs = {**obs, "modalities": {**obs["modalities"], "hard_subtitles": hs_obs["modalities"]["frames"]}}
    return build(obs)


def _asr_in_measured_silence(
    waveform: dict[str, Any],
    transcript: dict[str, Any],
    clip_ms: list[int] | None,
    start_ms: int,
    end_ms: int,
) -> bool:
    """Require measured source silence across the effective window and the ASR clip."""
    if (
        waveform.get("status") != "measured"
        or not clip_ms
        or not start_ms <= clip_ms[0] < clip_ms[1] <= end_ms
    ):
        return False
    stream = waveform.get("stream")
    if stream is not None and transcript.get("stream", stream) != stream:
        return False
    target = TimeRangeMs(start_ms, end_ms)
    return all(
        not compute_gaps_ms(target, waveform.get(field) or ())
        for field in ("coverage_ranges_ms", "silence_ranges_ms")
    )


def _segment_result(
    obs,
    window_plan,
    modalities,
    ext_sub,
    timed_subtitles,
    is_audio_only,
    *,
    sub_covers_window: bool = False,
    visual_mode: str = "frames",
    attempted_routes: list[str] | None = None,
):
    fetch_start_ms = int(window_plan["fetch_start_ms"])
    fetch_end_ms = int(window_plan["fetch_end_ms"])
    timeline = obs["timeline"]
    tracks = dict(timeline.get("tracks") or _fallback_tracks(obs, is_audio_only=is_audio_only))
    if timed_subtitles is not None:
        tracks["subtitle"] = "applicable"
    obs_mods = obs["modalities"]

    frm_res = obs_mods.get("frames") or {}
    frm_tl = (timeline.get("modalities") or {}).get("frames") or {}
    frm_status = "not_applicable" if is_audio_only else frm_res.get("status", "not_attempted")
    visual: dict[str, Any] = {
        "status": frm_status,
        "visual_mode": frm_res.get("visual_mode") or (frm_tl.get("model_input") or {}).get("visual_mode") or visual_mode,
        "observation": frm_res.get("observation", "") if frm_status == "observed" else "",
        "frame_times_ms": (frm_tl.get("model_input") or {}).get("frame_times_ms", []),
        "max_frame_gap_ms": (frm_tl.get("model_input") or {}).get("max_frame_gap_ms"),
    }
    if frm_res.get("grid_cells") or (frm_tl.get("model_input") or {}).get("grid_cells"):
        visual["grid_cells"] = frm_res.get("grid_cells") or (frm_tl.get("model_input") or {}).get("grid_cells")
    if "low_detail_needs_closeup" in frm_res:
        visual["low_detail_needs_closeup"] = bool(frm_res["low_detail_needs_closeup"])
    if "audio_included" in frm_res:
        visual["audio_included"] = bool(frm_res["audio_included"])
    if frm_res.get("clip_range"):
        visual["clip_range_ms"] = [round(t * 1000) for t in frm_res["clip_range"]]
    if frm_res.get("preanalysis"):
        visual["preanalysis"] = frm_res["preanalysis"]

    aud_res = obs_mods.get("audio") or {}
    waveform = aud_res.get("waveform") or {}
    tr_res = obs_mods.get("transcript") or {}
    default_tr_status = "missing" if tracks.get("audio") == "applicable" else tracks.get("audio", "unknown")
    tr_status = tr_res.get("status", default_tr_status)
    tr_clip = tr_res.get("clip_range")
    tr_clip_ms = (
        [round(t * 1000) for t in tr_clip]
        if isinstance(tr_clip, (list, tuple)) and len(tr_clip) == 2
        else None
    )
    tr_text = tr_res.get("observation") or "" if tr_status == "observed" else ""
    # Trim only beyond the known end of the media. Partial acquisition or gaps
    # in decoded source samples do not establish silence for the entire window.
    effective_end_ms = min(fetch_end_ms, timeline.get("duration_ms") or fetch_end_ms)
    asr_suppressed = bool(tr_text.strip()) and _asr_in_measured_silence(
        waveform, tr_res, tr_clip_ms, fetch_start_ms, effective_end_ms
    )

    if ext_sub["cues"] or sub_covers_window:
        dialogue: dict[str, Any] = {
            "source": "timed_subtitles",
            "status": "observed",
            "cues": ext_sub["cues"],
            "text": "\n".join(c["text"] for c in ext_sub["cues"]),
            "covered_ms": ext_sub["covered_ms"],
            "subtitle_gaps_ms": ext_sub["gaps_ms"],
            "subtitle_track_covered": sub_covers_window,
            "clip_range_ms": None,
        }
    else:
        sub_res = obs_mods.get("subtitles") or {}
        embedded_cues: list[dict[str, Any]] = []
        if sub_res.get("status") == "observed":
            for tr in sub_res.get("tracks") or ():
                if tr.get("status") == "read":
                    embedded_cues.extend(tr.get("cues") or ())
        if embedded_cues:
            emb_slice = slice_timed_cues(embedded_cues, fetch_start_ms, fetch_end_ms)
            dialogue = {
                "source": "embedded_subtitles",
                "status": "observed",
                "cues": emb_slice["cues"],
                "text": "\n".join(c["text"] for c in emb_slice["cues"]),
                "covered_ms": emb_slice["covered_ms"],
                "subtitle_gaps_ms": emb_slice["gaps_ms"],
                "clip_range_ms": None,
            }
        else:
            dialogue = {
                "source": "asr" if tr_status == "observed" else "none",
                "status": tr_status,
                "cues": [],
                "text": "" if asr_suppressed else tr_text,
                "covered_ms": [],
                "subtitle_gaps_ms": [[fetch_start_ms, fetch_end_ms]],
                "clip_range_ms": tr_clip_ms,
            }

    if dialogue["source"] in ("timed_subtitles", "embedded_subtitles") and tr_status == "observed":
        dialogue["asr_clip_range_ms"] = tr_clip_ms or []
        if not asr_suppressed:
            dialogue["asr_text"] = tr_text
    if asr_suppressed:
        # Keep the checked interval and completion status for dialogue coverage.
        dialogue["asr_suppressed_reason"] = "measured_silence"
    elif tr_res.get("asr_skipped_reason"):
        dialogue["asr_skipped_reason"] = tr_res["asr_skipped_reason"]

    aud_status = aud_res.get("status", "not_attempted")
    aud_clip = aud_res.get("clip_range")
    aud_clip_ms = (
        [round(aud_clip[0] * 1000), round(aud_clip[1] * 1000)]
        if isinstance(aud_clip, (list, tuple)) and len(aud_clip) == 2
        else None
    )
    sound = {
        "status": aud_status,
        "observation": omit_model_audio_measurements(aud_res.get("observation") or "") if aud_status == "observed" else "",
        "clip_range_ms": aud_clip_ms,
        "padding_silence_separate": True,
    }
    if waveform:
        sound["waveform"] = waveform

    hard_subtitles = None
    if "hard_subtitles" in modalities and tracks.get("video") != "not_applicable":
        hs = obs_mods.get("hard_subtitles") or {}
        hs_tl = (timeline.get("modalities") or {}).get("hard_subtitles") or {}
        hard_subtitles = {
            "status": hs.get("status", "not_attempted"),
            "text": hs.get("observation") or "" if hs.get("status") == "observed" else "",
            "crop": hs.get("crop") or (hs_tl.get("model_input") or {}).get("crop"),
            "frame_times_ms": (hs_tl.get("model_input") or {}).get("frame_times_ms", []),
        }

    facts: list[dict[str, Any]] = []
    if visual["status"] == "observed":
        facts.append(
            {
                "modality": "frames",
                "range_ms": timeline.get("decoded_range_ms") or [fetch_start_ms, fetch_end_ms],
                "frame_times_ms": visual["frame_times_ms"],
                "text": visual["observation"],
            }
        )
    if dialogue["status"] == "observed" and (dialogue["source"] != "asr" or not asr_suppressed):
        facts.append(
            {
                "modality": dialogue["source"],
                "range_ms": dialogue["clip_range_ms"] or [fetch_start_ms, fetch_end_ms],
                "text": dialogue["text"],
            }
        )
    if dialogue.get("asr_text") and dialogue.get("asr_clip_range_ms"):
        facts.append({
            "modality": "asr",
            "range_ms": dialogue["asr_clip_range_ms"],
            "text": dialogue["asr_text"],
        })
    if sound["observation"]:
        facts.append(
            {
                "modality": "audio",
                "range_ms": sound["clip_range_ms"] or [fetch_start_ms, fetch_end_ms],
                "text": sound["observation"],
            }
        )
    if hard_subtitles and hard_subtitles["status"] == "observed":
        facts.append(
            {
                "modality": "hard_subtitles",
                "range_ms": [fetch_start_ms, fetch_end_ms],
                "text": hard_subtitles["text"],
            }
        )

    pending = []
    for mode in modalities:
        track = {"frames": "video", "hard_subtitles": "video", "subtitles": "subtitle"}.get(mode, "audio")
        status = obs_mods.get(mode, {}).get("status", "not_attempted")
        if tracks.get(track) != "not_applicable" and status in RETRYABLE_MODALITY_STATUS:
            pending.append(mode)

    return {
        "index": int(window_plan["index"]),
        "pending_modalities": pending,
        "attempted_routes": list(
            attempted_routes if attempted_routes is not None else (obs.get("attempted_routes") or ())
        ),
        "planned_range_ms": [fetch_start_ms, fetch_end_ms],
        "decoded_range_ms": timeline.get("decoded_range_ms"),
        "duration_ms": timeline.get("duration_ms"),
        "status": obs.get("status", "unknown"),
        "tracks": tracks,
        "visual": visual,
        "dialogue": dialogue,
        "sound": sound,
        "hard_subtitles": hard_subtitles,
        "facts": facts,
        "raw_observation": obs,
    }


async def observe_media_full_baseline(
    runtime,
    request,
    *,
    item_factory,
    duration_ms: int | None,
    admission_check,
    timed_subtitles: list[dict[str, Any]] | tuple[dict[str, Any], ...] | None = None,
    detect_hard_subtitles: bool = False,
    hard_subtitle_crop: tuple[int, int, int, int] | None = None,
    window_ms: int = BASELINE_WINDOW_MS,
    overlap_ms: int = 0,
    force_asr: bool = False,
    visual_mode: str = "frames",
    video_include_audio: bool = False,
    parallel_modalities: bool | None = None,
    synthesis_done: bool = False,
) -> dict[str, Any]:
    """Execute multimodal observation across every planned baseline window and aggregate coverage."""
    windows = plan_full_baseline_windows(
        duration_ms, window_ms=window_ms, overlap_ms=overlap_ms
    )
    segments: list[dict[str, Any]] = []
    resolved_duration_ms = (
        duration_ms
        if isinstance(duration_ms, int)
        and not isinstance(duration_ms, bool)
        and duration_ms > 0
        else None
    )

    video_unknown = False
    video_app = False
    video_cov: list[list[int]] = []
    video_valid = 0

    audio_unknown = False
    audio_app = False
    audio_cov: list[list[int]] = []
    audio_valid = 0

    dlg_unknown = False
    dlg_app = bool(timed_subtitles)
    dlg_cov: list[list[int]] = []
    dlg_valid = 0

    for win in windows:
        built = item_factory(win)
        item = await built if inspect.isawaitable(built) else built
        seg = await observe_media_segment(
            runtime,
            request,
            item=item,
            window_plan=win,
            admission_check=admission_check,
            timed_subtitles=timed_subtitles,
            detect_hard_subtitles=detect_hard_subtitles,
            hard_subtitle_crop=hard_subtitle_crop,
            force_asr=force_asr,
            visual_mode=visual_mode,
            video_include_audio=video_include_audio,
            parallel_modalities=parallel_modalities,
        )
        segments.append(seg)
        if resolved_duration_ms is None and isinstance(seg.get("duration_ms"), int):
            resolved_duration_ms = seg["duration_ms"]
        tr = seg["tracks"]
        dec = seg.get("decoded_range_ms")

        if tr.get("video") == "unknown":
            video_unknown = True
        elif tr.get("video") == "applicable":
            video_app = True
            if seg["visual"]["status"] == "observed" and dec:
                video_cov.append(dec)
                video_valid += 1

        if tr.get("audio") == "unknown":
            audio_unknown = True
        elif tr.get("audio") == "applicable":
            audio_app = True
            ranges = sound_coverage_ranges_ms(seg["sound"])
            if ranges:
                audio_cov.extend(ranges)
                audio_valid += 1

        if tr.get("audio") == "applicable" or tr.get("subtitle") == "applicable" or (
            detect_hard_subtitles and tr.get("video") == "applicable"
        ):
            dlg_app = True
        if tr.get("audio") == "unknown" and tr.get("subtitle") == "unknown":
            dlg_unknown = True
        dlg = seg["dialogue"]
        hs = seg.get("hard_subtitles")
        if dlg["source"] == "timed_subtitles" and dlg["status"] == "observed":
            if (not dlg["subtitle_gaps_ms"] or seg["sound"]["status"] == "observed") and dec:
                dlg_cov.append(dec)
                dlg_valid += 1
            elif dlg["covered_ms"]:
                dlg_cov.extend(dlg["covered_ms"])
                dlg_valid += 1
        elif dlg["source"] == "embedded_subtitles" and dlg["status"] == "observed":
            if (not dlg["subtitle_gaps_ms"] or seg["sound"]["status"] == "observed") and dec:
                dlg_cov.append(dec)
                dlg_valid += 1
            elif dlg["covered_ms"]:
                dlg_cov.extend(dlg["covered_ms"])
                dlg_valid += 1
        elif dlg["source"] == "asr" and dlg["status"] == "observed" and dlg.get("clip_range_ms"):
            dlg_cov.append(dlg["clip_range_ms"])
            dlg_valid += 1
        elif hs and hs["status"] == "observed" and dec:
            dlg_cov.append(dec)
            dlg_valid += 1

    target_range = (
        TimeRangeMs(0, resolved_duration_ms)
        if resolved_duration_ms is not None and resolved_duration_ms > 0
        else None
    )
    track_specs = {
        "video": {
            "status": (
                "unknown"
                if video_unknown
                else ("applicable" if video_app else "not_applicable")
            ),
            "covered_ms": video_cov,
            "valid_observations": video_valid,
            "failed": any(s["status"] == "media_unreadable" for s in segments),
        },
        "audio": {
            "status": (
                "unknown"
                if audio_unknown
                else ("applicable" if audio_app else "not_applicable")
            ),
            "covered_ms": audio_cov,
            "valid_observations": audio_valid,
            "failed": any(s["status"] == "media_unreadable" for s in segments),
        },
        "dialogue": {
            "status": (
                "unknown"
                if dlg_unknown
                else ("applicable" if dlg_app else "not_applicable")
            ),
            "covered_ms": dlg_cov,
            "valid_observations": dlg_valid,
        },
    }
    coverage = evaluate_coverage(
        duration_ms=resolved_duration_ms,
        target_range_ms=target_range,
        tracks=track_specs,
        mode="full",
        synthesis_done=synthesis_done,
        tolerance_ms=100,
    )
    return {
        "duration_ms": resolved_duration_ms,
        "windows_planned": len(windows),
        "segments": segments,
        "coverage": coverage,
    }
