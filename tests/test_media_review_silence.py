"""Whole-window waveform evidence constrains ASR in media review."""

import asyncio
import shutil
import wave
from io import BytesIO
from types import SimpleNamespace

import pytest

from astrbot_plugin_yingying_core.media_review import observe_media_segment
from astrbot_plugin_yingying_core.temporal_media import ASR_PROFILE, TemporalInput, TemporalMedia


ASR_TEXT = "一只小熊走过来。"
WINDOW = {"index": 187, "fetch_start_ms": 3740000, "fetch_end_ms": 3744500, "frame_count": 4}
SPAN = [3740000, 3744500]
TRANSCRIPT = {"status": "observed", "observation": ASR_TEXT, "clip_range": [3740, 3744.5], "stream": 1}
SILENT = {"status": "measured", "stream": 1, "coverage_ranges_ms": [SPAN], "silence_ranges_ms": [SPAN]}


def _observation(modalities, *, decoded=SPAN):
    return {
        "status": "observed",
        "timeline": {
            "duration_ms": SPAN[1],
            "decoded_range_ms": decoded,
            "tracks": {"video": "applicable", "audio": "applicable", "subtitle": "applicable"},
        },
        "modalities": modalities,
    }


def _review(observer, **kwargs):
    return observe_media_segment(
        SimpleNamespace(media=SimpleNamespace(observe_media=observer)),
        None,
        item=TemporalInput(0, {"media_type": "video"}, None),
        window_plan=WINDOW,
        admission_check=None,
        parallel_modalities=True,
        **kwargs,
    )


def _assert_suppressed(result):
    assert result["dialogue"]["asr_suppressed_reason"] == "measured_silence"
    assert result["dialogue"].get("asr_text", "") == ""
    assert all(fact["modality"] != "asr" for fact in result["facts"])
    assert "transcript" not in result["pending_modalities"]


def test_true_silent_media_tail_does_not_turn_asr_into_dialogue():
    ffmpeg, ffprobe = shutil.which("ffmpeg"), shutil.which("ffprobe")
    if not ffmpeg or not ffprobe:
        pytest.skip("Test requires ffmpeg and ffprobe on PATH")
    data = BytesIO()
    with wave.open(data, "wb") as wav:
        wav.setparams((1, 2, 16000, 0, "NONE", "not compressed"))
        wav.writeframes(bytes(40000))  # 1.25 s of actual source PCM
    media = TemporalMedia(SimpleNamespace(
        repository=None,
        release_profile=SimpleNamespace(ffmpeg_path=ffmpeg, ffprobe_path=ffprobe),
        gateway=SimpleNamespace(adapter=SimpleNamespace(asr_binding=object())),
    ))

    async def hallucinated_transcript(request, identity, options, profile, parts, check):
        assert profile == ASR_PROFILE
        return {"status": "observed", "observation": ASR_TEXT}

    media._model = hallucinated_transcript
    checkpoints = []
    result = asyncio.run(observe_media_segment(
        SimpleNamespace(media=media),
        None,
        item=TemporalInput(0, {"kind": "message", "media_type": "audio"}, data.getvalue(), id="silent-tail"),
        window_plan={"index": 0, "fetch_start_ms": 500, "fetch_end_ms": 1500, "frame_count": 4},
        admission_check=None,
        checkpoint=checkpoints.append,
    ))

    assert result["sound"]["waveform"]["coverage_ranges_ms"] == [[500, 1250]]
    assert result["sound"]["waveform"]["silence_ranges_ms"] == [[500, 1250]]
    assert result["sound"]["waveform"]["unmeasured_ranges_ms"] == [[1250, 1500]]
    assert result["dialogue"]["status"] == "observed"
    assert result["dialogue"]["text"] == ""
    assert result["dialogue"]["clip_range_ms"] == [500, 1250]
    _assert_suppressed(result)
    transcript_checkpoints = [
        snapshot for snapshot in checkpoints
        if "transcript" in snapshot["raw_observation"]["modalities"]
    ]
    assert transcript_checkpoints
    for snapshot in transcript_checkpoints:
        _assert_suppressed(snapshot)
        assert snapshot["dialogue"]["text"] == ""


@pytest.mark.parametrize("subtitle_source", ["timed_subtitles", "embedded_subtitles"])
def test_silence_preserves_subtitle_sources(subtitle_source):
    cue = {"start_ms": 3740500, "end_ms": 3741200, "text": "字幕原文。"}
    embedded = {"status": "observed", "tracks": [{"status": "read", "cues": [cue]}]}

    async def observer(request, *, item, options, admission_check):
        assert "transcript" in options["modalities"]
        return _observation({
            "transcript": TRANSCRIPT,
            "audio": {"status": "observed", "waveform": SILENT},
            "subtitles": embedded if subtitle_source == "embedded_subtitles" else {"status": "no_track"},
            "hard_subtitles": {"status": "observed", "observation": "片尾署名"},
        })

    result = asyncio.run(_review(
        observer,
        timed_subtitles=[cue] if subtitle_source == "timed_subtitles" else None,
        force_asr=True,
        detect_hard_subtitles=True,
    ))

    _assert_suppressed(result)
    assert result["dialogue"]["source"] == subtitle_source
    assert result["dialogue"]["cues"] == [cue]
    assert result["dialogue"]["text"] == cue["text"]
    assert result["dialogue"]["asr_clip_range_ms"] == SPAN
    assert result["hard_subtitles"]["text"] == "片尾署名"
    assert [(fact["modality"], fact["text"]) for fact in result["facts"]] == [
        (subtitle_source, cue["text"]), ("hard_subtitles", "片尾署名"),
    ]


@pytest.mark.parametrize("waveform,clip,decoded", [
    pytest.param(None, [3740, 3744.5], SPAN, id="missing-waveform"),
    pytest.param({**SILENT, "status": "unreadable"}, [3740, 3744.5], SPAN, id="unreadable-waveform"),
    pytest.param(
        {**SILENT, "silence_ranges_ms": [[3742000, 3744500]]},
        [3740, 3744.5], SPAN, id="partial-silence",
    ),
    pytest.param(
        {**SILENT, "coverage_ranges_ms": [[3740000, 3741000], [3742000, 3744500]],
         "silence_ranges_ms": [[3740000, 3741000], [3742000, 3744500]],
         "padding_ranges_ms": [[3741000, 3742000]]},
        [3740, 3744.5], SPAN, id="padding-is-not-silent-source",
    ),
    pytest.param(
        {**SILENT, "coverage_ranges_ms": [[3742000, 3744500]], "silence_ranges_ms": [[3742000, 3744500]]},
        [3742, 3744.5], [3742000, 3744500], id="partial-acquisition-with-shorter-asr-clip",
    ),
    pytest.param({**SILENT, "stream": 2}, [3740, 3744.5], SPAN, id="different-audio-stream"),
])
def test_uncertain_or_partial_waveform_preserves_asr(waveform, clip, decoded):
    async def observer(request, *, item, options, admission_check):
        return _observation({
            "transcript": {**TRANSCRIPT, "clip_range": clip},
            "audio": {"status": "observed", "waveform": waveform},
        }, decoded=decoded)

    result = asyncio.run(_review(observer))

    assert result["dialogue"]["text"] == ASR_TEXT
    assert "asr_suppressed_reason" not in result["dialogue"]
    assert any(fact["modality"] == "asr" and fact["text"] == ASR_TEXT for fact in result["facts"])


def test_retry_applies_saved_and_new_waveform_to_existing_transcript():
    saved = _observation({
        "frames": {"status": "observed"},
        "subtitles": {"status": "no_track"},
        "transcript": TRANSCRIPT,
        "audio": {"status": "model_timeout"},
    })
    checkpoints = []

    async def newly_measured(request, *, item, options, admission_check, checkpoint):
        assert options["modalities"] == ("audio",)
        checkpoint(_observation({"audio": {"status": "not_attempted", "waveform": SILENT}}))
        return _observation({"audio": {"status": "model_timeout", "waveform": SILENT}})

    first_retry = asyncio.run(_review(newly_measured, previous_observation=saved, checkpoint=checkpoints.append))
    assert first_retry["pending_modalities"] == ["audio"]

    async def no_new_waveform(request, *, item, options, admission_check, checkpoint):
        assert options["modalities"] == ("audio",)
        result = _observation({"audio": {"status": "observed", "waveform": {"status": "unreadable"}}})
        checkpoint(result)
        return result

    second_retry = asyncio.run(_review(
        no_new_waveform,
        previous_observation=first_retry["raw_observation"],
        checkpoint=checkpoints.append,
    ))
    assert second_retry["pending_modalities"] == []
    for result in [*checkpoints, first_retry, second_retry]:
        _assert_suppressed(result)
        assert result["dialogue"]["text"] == ""
        assert result["sound"]["waveform"] == SILENT
    assert saved["modalities"]["transcript"]["observation"] == ASR_TEXT
