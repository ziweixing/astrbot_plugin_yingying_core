"""Benchmark Gate 3: Media cross-chapter entity continuity, head/tail protection & BGM ASR bypass."""

from __future__ import annotations

import math
from pathlib import Path

from astrbot_plugin_yingying_core.media_preanalysis import (
    classify_pcm_acoustics,
    detect_asr_hallucinations,
)
from astrbot_plugin_yingying_core.media_review_synthesis import (
    _select_final_digests,
    merge_entity_glossary,
)


def _tone_pcm_samples(freq_hz: float, *, duration_s: float = 2.0, sample_rate: int = 16000) -> list[int]:
    return [
        int(12000 * math.sin(2.0 * math.pi * freq_hz * idx / sample_rate))
        for idx in range(int(duration_s * sample_rate))
    ]


def run_media_review_benchmark(_tmp_path: Path | None = None) -> dict:
    """Verify entity glossary continuity, head/tail/reinspect retention, and silence/BGM ASR bypass."""
    # 1. Cross-chapter entity glossary preserves opening character identity into later chapters
    ch1_entities = [
        {
            "name": "小蓝(红衣骑士)",
            "role": "主角",
            "first_seen_ms": 2000,
            "aliases": ["小蓝"],
            "visual_cues": "红白头盔、蓝色披风",
        }
    ]
    ch2_entities = [
        {
            "name": "小蓝(红衣骑士)",
            "role": "主角",
            "first_seen_ms": 180000,
            "aliases": ["红衣"],
            "visual_cues": "摘下头盔",
        },
        {
            "name": "博士",
            "role": "配角",
            "first_seen_ms": 195000,
            "aliases": [],
            "visual_cues": "白大褂",
        },
    ]
    merged = merge_entity_glossary(ch1_entities, ch2_entities)
    entity_names = {item["name"] for item in merged}
    entity_continuity_ok = "小蓝(红衣骑士)" in entity_names and "博士" in entity_names

    # 2. Compact/final digest selection always retains head, tail (ending), and reinspected mid segments
    digests = [
        {
            "segment_index": i,
            "start_ms": i * 20_000,
            "end_ms": (i + 1) * 20_000,
            "summary": f"seg-{i}",
            "important_frames": [],
            "transcript_points": [],
            "sound_events": [],
            "pending_question": None,
        }
        for i in range(20)
    ]
    chapters = [
        {"chapter_index": 0, "segment_indices": [0, 1, 2, 3, 4, 5]},
    ]
    kept = _select_final_digests(digests, chapters, reinspected_indices={9})
    kept_indices = {d["segment_index"] for d in kept}
    head_tail_preserved = {0, 1, 9, 18, 19}.issubset(kept_indices)

    # 3. Acoustic silence & pure-tone detection prevents blind ASR calls + strips repeated hallucination lines
    silence_pcm = [0] * (16000 * 2)
    pure_tone_pcm = _tone_pcm_samples(440.0, duration_s=2.0)
    silence_info = classify_pcm_acoustics(silence_pcm, sample_rate=16000, non_silent_ranges_ms=[])
    tone_info = classify_pcm_acoustics(
        pure_tone_pcm,
        sample_rate=16000,
        non_silent_ranges_ms=[[0, 2000]],
        tones=[{"start_ms": 0, "end_ms": 2000}],
    )
    sanitized_digests, filtered_records = detect_asr_hallucinations(
        [
            {
                "segment_index": idx,
                "range_ms": [idx * 20000, (idx + 1) * 20000],
                "dialogue_source": "asr",
                "dialogue": "感谢大家收看本期视频",
                "visual": f"scene-{idx}",
                "modalities": ["visual", "dialogue"],
                "track_ranges": {"visual": [idx * 20000, (idx + 1) * 20000], "dialogue": [idx * 20000, (idx + 1) * 20000]},
            }
            for idx in range(3)
        ]
    )
    flagged_seg_count = sum(len(rec.get("segment_indices") or []) for rec in filtered_records)

    return {
        "benchmark": "media_review",
        "merged_entity_count": len(merged),
        "entity_continuity_ok": entity_continuity_ok,
        "kept_indices": sorted(kept_indices),
        "head_tail_preserved": head_tail_preserved,
        "silence_label": silence_info["acoustic_class"],
        "silence_skip_asr": not bool(silence_info["speech_likely"]),
        "pure_tone_label": tone_info["acoustic_class"],
        "pure_tone_skip_asr": not bool(tone_info["speech_likely"]),
        "hallucination_flagged_count": flagged_seg_count,
        "sanitized_count": len(sanitized_digests),
        "passed": (
            entity_continuity_ok
            and head_tail_preserved
            and silence_info["speech_likely"] is False
            and tone_info["speech_likely"] is False
            and flagged_seg_count == 3
            and len(sanitized_digests) == 3
        ),
    }
