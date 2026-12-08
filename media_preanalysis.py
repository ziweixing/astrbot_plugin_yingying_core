"""W4 FFmpeg pre-analysis, adaptive keyframe planning, PCM acoustics, and ASR hallucination guards."""

from __future__ import annotations

import math
import re
import subprocess
from pathlib import Path
from statistics import median
from tempfile import TemporaryDirectory
from typing import Any

_INPUT_OPTIONS = (
    "-protocol_whitelist",
    "file",
    "-probesize",
    "10M",
    "-analyzeduration",
    "10M",
)

_FRAME_HEADER_RE = re.compile(r"^frame:\d+\s+pts:-?\d+\s+pts_time:([0-9eE+.-]+)")
_HALLUCINATION_TEMPLATE_RE = re.compile(
    r"(?:请不吝点赞|点赞关注|欢迎订阅|感谢观看|谢谢收看|优优独播|"
    r"字幕由|字幕提供|Amara\.org|Subtitles\s+by|Thank\s+you\s+for\s+watching)",
    re.IGNORECASE,
)
_ASR_STRIP_RE = re.compile(r"[\s，。、！？；：,.!?;:\"'（）()【】「」\-—~`·]+")


def _safe_float(raw: str | None) -> float | None:
    if raw is None:
        return None
    try:
        val = float(raw.strip())
    except ValueError:
        return None
    return val if math.isfinite(val) else None


def parse_ffmpeg_preanalysis_log(
    metadata_text: str,
    *,
    start: float,
    end: float,
    scdet_threshold: float = 10.0,
) -> dict[str, Any]:
    """Parse FFmpeg metadata=mode=print log from scdet + freezedetect + tblend + signalstats."""
    if not metadata_text or end <= start:
        return {
            "status": "unavailable",
            "cuts": [],
            "freezes": [],
            "motion_points": [],
            "frozen_ratio": 0.0,
            "is_mostly_frozen": False,
        }
    span = end - start
    cuts: list[float] = []
    freezes: list[list[float]] = []
    motion_points: list[tuple[float, float, float]] = []
    current_rel_t: float | None = None
    cur_yavg: float | None = None
    cur_ymax: float | None = None
    open_freeze_start: float | None = None
    frame_idx = -1

    def flush_motion() -> None:
        if current_rel_t is None or frame_idx <= 0:
            return
        if cur_yavg is not None or cur_ymax is not None:
            abs_t = round(max(start, min(end - 0.001, start + current_rel_t)), 4)
            motion_points.append(
                (abs_t, float(cur_yavg or 0.0), float(cur_ymax or 0.0))
            )

    for raw_line in metadata_text.splitlines():
        line = raw_line.strip()
        if not line:
            continue
        m_hdr = _FRAME_HEADER_RE.match(line)
        if m_hdr:
            flush_motion()
            rel = _safe_float(m_hdr.group(1))
            if rel is not None and rel >= 0.0 and rel <= span + 1.0:
                current_rel_t = rel
                frame_idx += 1
            else:
                current_rel_t = None
            cur_yavg = None
            cur_ymax = None
            continue
        if "=" not in line or current_rel_t is None:
            continue
        key, val_s = line.split("=", 1)
        val = _safe_float(val_s)
        if val is None:
            continue
        if key == "lavfi.scd.score":
            if frame_idx > 0 and current_rel_t > 0.05 and val >= scdet_threshold:
                abs_cut = round(max(start, min(end - 0.01, start + current_rel_t)), 4)
                if not cuts or abs(abs_cut - cuts[-1]) >= 0.25:
                    cuts.append(abs_cut)
        elif key == "lavfi.freezedetect.freeze_start":
            open_freeze_start = max(start, min(end, start + val))
        elif key == "lavfi.freezedetect.freeze_end":
            f_end = max(start, min(end, start + val))
            f_start = open_freeze_start if open_freeze_start is not None else start
            open_freeze_start = None
            if f_end > f_start:
                freezes.append([round(f_start, 3), round(f_end, 3)])
        elif key == "lavfi.freezedetect.freeze_duration" and open_freeze_start is not None:
            f_end = max(start, min(end, open_freeze_start + val))
            if f_end > open_freeze_start:
                freezes.append([round(open_freeze_start, 3), round(f_end, 3)])
            open_freeze_start = None
        elif key == "lavfi.signalstats.YAVG":
            cur_yavg = val
        elif key == "lavfi.signalstats.YMAX":
            cur_ymax = val

    flush_motion()
    if open_freeze_start is not None and end > open_freeze_start:
        freezes.append([round(open_freeze_start, 3), round(end, 3)])

    # Merge overlapping freeze spans if any
    merged_freezes: list[list[float]] = []
    for fs, fe in sorted(freezes):
        if merged_freezes and fs <= merged_freezes[-1][1] + 0.05:
            merged_freezes[-1][1] = max(merged_freezes[-1][1], fe)
        else:
            merged_freezes.append([fs, fe])

    frozen_total = sum(max(0.0, fe - fs) for fs, fe in merged_freezes)
    frozen_ratio = min(1.0, round(frozen_total / span, 4))
    yavgs = [pt[1] for pt in motion_points]
    ymaxs = [pt[2] for pt in motion_points]
    mean_yavg = (sum(yavgs) / len(yavgs)) if yavgs else 0.0
    max_ymax = max(ymaxs) if ymaxs else 0.0
    is_mostly_frozen = bool(
        frozen_ratio >= 0.75
        or (
            span >= 2.0
            and len(cuts) == 0
            and len(motion_points) >= 3
            and mean_yavg < 0.8
            and max_ymax < 28.0
        )
    )
    return {
        "status": "measured" if frame_idx >= 1 else "unavailable",
        "cuts": cuts,
        "freezes": merged_freezes,
        "motion_points": motion_points,
        "frozen_ratio": frozen_ratio,
        "mean_yavg": round(mean_yavg, 3),
        "max_ymax": round(max_ymax, 3),
        "is_mostly_frozen": is_mostly_frozen,
    }


def probe_video_window(
    ffmpeg_exe: str,
    path: Path | str,
    stream_index: int = 0,
    start_time: float = 0.0,
    start: float = 0.0,
    end: float = 0.0,
    *,
    scdet_threshold: float = 10.0,
    freeze_noise_db: float = -50.0,
    freeze_min_s: float = 1.2,
    timeout: float = 8.0,
) -> dict[str, Any]:
    """Run one zero-token FFmpeg pre-analysis pass over [start, end) to locate cuts and freezes."""
    if not ffmpeg_exe or end <= start:
        return parse_ffmpeg_preanalysis_log("", start=start, end=end)
    media_path = Path(path).resolve()
    seek_at = max(0.0, float(start_time) + float(start))
    dur = max(0.1, float(end) - float(start))
    vf = (
        f"scale=320:-2,scdet=t={scdet_threshold},"
        f"freezedetect=n={freeze_noise_db}dB:d={freeze_min_s},"
        "tblend=all_mode=difference,signalstats,"
        "metadata=mode=print:file=meta.txt"
    )
    with TemporaryDirectory(prefix="yingying-preprobe-") as tmpdir:
        cmd = [
            ffmpeg_exe,
            "-hide_banner",
            "-nostdin",
            "-threads",
            "1",
            "-filter_threads",
            "1",
            *_INPUT_OPTIONS,
            "-ss",
            f"{seek_at:.6f}",
            "-t",
            f"{dur:.6f}",
            "-i",
            str(media_path),
            "-map",
            f"0:{int(stream_index)}",
            "-an",
            "-vf",
            vf,
            "-f",
            "null",
            "-",
        ]
        try:
            subprocess.run(
                cmd,
                cwd=tmpdir,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                timeout=timeout,
                check=False,
            )
        except (subprocess.SubprocessError, OSError):
            return parse_ffmpeg_preanalysis_log("", start=start, end=end)
        meta_path = Path(tmpdir) / "meta.txt"
        if not meta_path.is_file():
            return parse_ffmpeg_preanalysis_log("", start=start, end=end)
        text = meta_path.read_text(encoding="utf-8", errors="replace")
    return parse_ffmpeg_preanalysis_log(
        text, start=start, end=end, scdet_threshold=scdet_threshold
    )


def plan_adaptive_frame_times(
    start: float,
    end: float,
    *,
    max_frames: int,
    analysis: dict[str, Any] | None,
    min_gap_s: float = 0.4,
) -> dict[str, Any]:
    """Choose skeleton + cut/motion keyframes or shrink frozen windows without losing blind-gap bounds."""
    budget = max(1, int(max_frames))
    span = max(0.05, float(end) - float(start))
    edge = min(span * 0.15, 0.12)
    uniform = [round(start + span * i / budget, 4) for i in range(budget)]

    def _max_gap_ms(times: list[float]) -> int:
        if not times:
            return round(span * 1000)
        ordered = sorted(times)
        gaps = [ordered[0] - start, end - ordered[-1]]
        gaps.extend(b - a for a, b in zip(ordered, ordered[1:]))
        return round(max(gaps) * 1000)

    if not analysis or analysis.get("status") != "measured" or budget <= 2:
        return {
            "timestamps": uniform,
            "strategy": "uniform",
            "max_gap_ms": _max_gap_ms(uniform),
            "saved_frames": 0,
        }

    if analysis.get("is_mostly_frozen") and span > 1.0:
        first = round(start + edge, 4)
        last = round(max(first + 0.05, end - edge), 4)
        picked = [first, last] if last < end - 0.001 else [first]
        return {
            "timestamps": picked,
            "strategy": "frozen_reduced",
            "max_gap_ms": _max_gap_ms(picked),
            "saved_frames": max(0, budget - len(picked)),
        }

    # Skeleton anchors bound maximum blind gap across the window.
    skel_count = max(2, min(budget, (budget + 1) // 2))
    picked: list[float] = []
    if skel_count == 2:
        skeleton = [start + edge, max(start + edge, end - edge)]
    else:
        skeleton = [
            start + edge + (span - 2 * edge) * i / (skel_count - 1)
            for i in range(skel_count)
        ]
    for ts in skeleton:
        ts_c = round(max(start, min(end - 0.01, ts)), 4)
        if all(abs(ts_c - p) >= 0.05 for p in picked):
            picked.append(ts_c)

    # Event candidates ordered by scene cuts > high pixel diff > high frame motion.
    events: list[float] = []
    for cut in analysis.get("cuts") or ():
        events.append(float(cut))
        events.append(min(end - edge, float(cut) + 0.35))
    motion = list(analysis.get("motion_points") or ())
    high_ymax = sorted((pt for pt in motion if pt[2] >= 60.0), key=lambda x: -x[2])
    for pt in high_ymax[:6]:
        events.append(float(pt[0]))
    top_yavg = sorted(motion, key=lambda x: -x[1])
    for pt in top_yavg[:6]:
        if pt[1] >= 1.0:
            events.append(float(pt[0]))

    effective_gap = min(min_gap_s, span / max(2, budget * 1.5))
    for ev_t in events:
        if len(picked) >= budget:
            break
        ts_c = round(max(start, min(end - 0.01, ev_t)), 4)
        if all(abs(ts_c - p) >= effective_gap for p in picked):
            picked.append(ts_c)

    # Fill any remaining budget by bisecting the widest uncovered gap.
    while len(picked) < budget:
        ordered = sorted(picked)
        best_gap = -1.0
        best_mid = None
        bounds = [start, *ordered, end]
        for a, b in zip(bounds, bounds[1:]):
            if b - a > best_gap:
                best_gap = b - a
                best_mid = (a + b) / 2.0
        if best_mid is None or best_gap < 0.08:
            break
        ts_c = round(max(start, min(end - 0.01, best_mid)), 4)
        if any(abs(ts_c - p) < 0.02 for p in picked):
            break
        picked.append(ts_c)

    picked.sort()
    return {
        "timestamps": picked,
        "strategy": "adaptive_events",
        "max_gap_ms": _max_gap_ms(picked),
        "saved_frames": max(0, budget - len(picked)),
    }


def classify_pcm_acoustics(
    pcm_samples: list[int] | tuple[int, ...],
    *,
    sample_rate: int = 16000,
    silence_ranges_ms: list[list[int]] | tuple[list[int], ...] = (),
    non_silent_ranges_ms: list[list[int]] | tuple[list[int], ...] = (),
    tones: list[dict[str, Any]] | tuple[dict[str, Any], ...] = (),
) -> dict[str, Any]:
    """Classify decoded mono 16kHz PCM without ASR calls (silence / pure_tone / music_bed_likely / speech_likely)."""
    non_silent_ms = sum(max(0, int(b) - int(a)) for a, b in non_silent_ranges_ms)
    if non_silent_ms <= 0 or not pcm_samples:
        return {
            "acoustic_class": "silence",
            "speech_likely": False,
            "envelope_cv": 0.0,
            "pause_fraction": 1.0,
            "beat_peak": 0.0,
            "zcr_std": 0.0,
        }
    tone_ms = sum(max(0, int(t["end_ms"]) - int(t["start_ms"])) for t in tones)
    if non_silent_ms > 0 and tone_ms / float(non_silent_ms) >= 0.75:
        return {
            "acoustic_class": "pure_tone",
            "speech_likely": False,
            "envelope_cv": 0.0,
            "pause_fraction": 0.0,
            "beat_peak": 0.0,
            "zcr_std": 0.0,
        }

    # Slice into 50ms hops (20 Hz envelope & ZCR) for beat autocorrelation across 0.30s..1.00s.
    hop = max(160, int(sample_rate) // 20)
    n_hops = len(pcm_samples) // hop
    if n_hops < 6:
        return {
            "acoustic_class": "mixed",
            "speech_likely": True,
            "envelope_cv": 0.0,
            "pause_fraction": 0.0,
            "beat_peak": 0.0,
            "zcr_std": 0.0,
        }
    rms_vals: list[float] = []
    zcr_vals: list[float] = []
    for i in range(n_hops):
        seg = pcm_samples[i * hop : (i + 1) * hop]
        sq = sum(s * s for s in seg) / float(hop)
        rms_vals.append(math.sqrt(sq) / 32768.0)
        zc = sum(1 for a, b in zip(seg, seg[1:]) if (a >= 0 > b) or (a < 0 <= b))
        zcr_vals.append(zc / float(max(1, len(seg) - 1)))

    mean_rms = sum(rms_vals) / len(rms_vals)
    active_rms = [r for r in rms_vals if r >= 0.0025]
    med_active = median(active_rms) if active_rms else mean_rms
    pause_thresh = max(0.002, med_active * 0.20)
    pause_fraction = sum(1 for r in rms_vals if r < pause_thresh) / float(len(rms_vals))

    var_rms = sum((r - mean_rms) ** 2 for r in rms_vals) / len(rms_vals)
    envelope_cv = math.sqrt(var_rms) / max(mean_rms, 1e-6)

    mean_zcr = sum(zcr_vals) / len(zcr_vals)
    zcr_std = math.sqrt(sum((z - mean_zcr) ** 2 for z in zcr_vals) / len(zcr_vals))

    # Beat / periodic pulse autocorrelation peak over 60–200 BPM (lags 6..20 hops at 20Hz)
    onset = [max(0.0, rms_vals[i] - rms_vals[i - 1]) for i in range(1, len(rms_vals))]
    mean_on = sum(onset) / len(onset) if onset else 0.0
    centered_on = [o - mean_on for o in onset]
    denom = sum(c * c for c in centered_on)
    beat_peak = 0.0
    if denom > 1e-10 and len(centered_on) > 22:
        for lag in range(6, min(21, len(centered_on) - 2)):
            num = sum(
                centered_on[j] * centered_on[j + lag]
                for j in range(len(centered_on) - lag)
            )
            ac = num / denom
            if ac > beat_peak:
                beat_peak = ac

    silence_ms = sum(max(0, int(b) - int(a)) for a, b in silence_ranges_ms)
    total_ms = silence_ms + non_silent_ms
    if total_ms > 0 and pause_fraction < 0.12 and envelope_cv < 0.28 and (beat_peak >= 0.45 or zcr_std < 0.04):
        acoustic_class = "music_bed_likely"
        speech_likely = False
    elif envelope_cv >= 0.25 or pause_fraction >= 0.15 or zcr_std >= 0.045:
        acoustic_class = "speech_likely"
        speech_likely = True
    else:
        acoustic_class = "mixed"
        speech_likely = True

    return {
        "acoustic_class": acoustic_class,
        "speech_likely": speech_likely,
        "envelope_cv": round(envelope_cv, 3),
        "pause_fraction": round(pause_fraction, 3),
        "beat_peak": round(max(0.0, beat_peak), 3),
        "zcr_std": round(zcr_std, 4),
    }


def _normalize_asr_text(text: str) -> str:
    return _ASR_STRIP_RE.sub("", (text or "").lower())


def detect_asr_hallucinations(
    digests: list[dict[str, Any]],
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Filter ASR outputs that repeat identically across disjoint windows or mimic watermark templates."""
    groups: dict[str, list[dict[str, Any]]] = {}
    for d in digests:
        if d.get("dialogue_source") != "asr":
            continue
        txt = str(d.get("dialogue") or "").strip()
        norm = _normalize_asr_text(txt)
        if len(norm) >= 2:
            groups.setdefault(norm, []).append(d)

    suspect_seg_indices: dict[int, str] = {}
    filtered_records: list[dict[str, Any]] = []
    for norm, items in groups.items():
        if len(items) < 2:
            continue
        # Count mutually disjoint time windows carrying identical ASR text.
        sorted_items = sorted(items, key=lambda x: (x["range_ms"][0], x["range_ms"][1]))
        disjoint: list[dict[str, Any]] = []
        last_end = -1
        for item in sorted_items:
            if item["range_ms"][0] >= last_end:
                disjoint.append(item)
                last_end = item["range_ms"][1]
        if len(disjoint) < 2:
            continue
        sample_raw = str(items[0].get("dialogue") or "")
        non_speech_hits = sum(
            1
            for item in items
            if ((item.get("waveform") or {}).get("acoustics") or {}).get("acoustic_class")
            in ("silence", "pure_tone", "music_bed_likely")
        )
        is_template = bool(_HALLUCINATION_TEMPLATE_RE.search(sample_raw))
        if len(disjoint) >= 3 or is_template or non_speech_hits * 2 >= len(items):
            reason = (
                "template_and_disjoint_repeat"
                if is_template
                else ("non_speech_disjoint_repeat" if non_speech_hits else "disjoint_repeat")
            )
            for item in items:
                suspect_seg_indices[int(item["segment_index"])] = reason
            filtered_records.append(
                {
                    "normalized_text": norm[:80],
                    "segment_indices": [int(item["segment_index"]) for item in items],
                    "reason": reason,
                }
            )

    if not suspect_seg_indices:
        return digests, []

    sanitized: list[dict[str, Any]] = []
    for d in digests:
        idx = int(d["segment_index"])
        if idx not in suspect_seg_indices:
            sanitized.append(d)
            continue
        copy_d = {
            **d,
            "dialogue": "",
            "asr_hallucination_suspected": True,
            "asr_hallucination_reason": suspect_seg_indices[idx],
        }
        copy_d["modalities"] = [m for m in d["modalities"] if m != "dialogue"]
        track_ranges = {k: v for k, v in d["track_ranges"].items() if k != "dialogue"}
        copy_d["track_ranges"] = track_ranges
        parts = []
        for key, label in (("visual", "画面"), ("sound", "声音"), ("hard_subtitles", "硬字幕")):
            val = str(copy_d.get(key) or "").strip()
            if val:
                parts.append(f"[{label}] {val}")
        copy_d["summary"] = "；".join(parts)[:600]
        if copy_d["modalities"]:
            sanitized.append(copy_d)
    return sanitized, filtered_records
