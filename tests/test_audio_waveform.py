"""Offline waveform contracts using acquired files and the real FFmpeg decoder."""

import asyncio
import base64
import shutil
import subprocess
import wave
from io import BytesIO
from types import SimpleNamespace

import pytest

from astrbot_plugin_yingying_core.temporal_media import (
    ASR_PROFILE,
    AUDIO_PROFILE,
    FFmpeg,
    MediaWindow,
    TemporalInput,
    TemporalMedia,
)


@pytest.fixture
def av_tools():
    ffmpeg, ffprobe = shutil.which("ffmpeg"), shutil.which("ffprobe")
    if not ffmpeg or not ffprobe:
        pytest.skip("Test requires ffmpeg and ffprobe on PATH")

    def run(*args):
        subprocess.run(
            [ffmpeg, "-v", "error", "-y", *map(str, args)],
            check=True,
            capture_output=True,
        )

    return FFmpeg(ffmpeg, ffprobe), run


def observer(decoder, *, models=False):
    adapter = SimpleNamespace()
    if models:
        adapter.audio_binding = adapter.asr_binding = object()
    return TemporalMedia(SimpleNamespace(
        repository=None,
        release_profile=SimpleNamespace(ffmpeg_path=decoder.ffmpeg, ffprobe_path=decoder.ffprobe),
        gateway=SimpleNamespace(adapter=adapter),
    ))


async def inspect(media, path, start, end, *, modes=("audio",), checkpoint=None, window=None, waveform=True):
    result = await media.observe_media(
        None,
        item=TemporalInput(
            0, {"kind": "message"}, path.read_bytes() if path else None,
            id="media", window=window,
        ),
        options={
            "question": "核对声音变化",
            "start": start,
            "end": end,
            "modalities": list(modes),
            "audio_waveform": waveform,
        },
        admission_check=None,
        checkpoint=checkpoint,
    )
    return result, result["modalities"]["audio"]


def test_forty_seconds_separate_both_tones_and_true_silence(tmp_path, av_tools):
    decoder, ffmpeg = av_tools
    path = tmp_path / "reference.wav"
    ffmpeg(
        "-f", "lavfi", "-i",
        "aevalsrc=if(lt(t\\,15)\\,0.3*sin(2*PI*440*t)\\,"
        "if(lt(t\\,25)\\,0\\,0.3*sin(2*PI*880*t))):s=16000:d=40",
        "-c:a", "pcm_s16le", path,
    )
    media = observer(decoder)
    first, first_audio = asyncio.run(inspect(media, path, 0, 40))
    second, second_audio = asyncio.run(inspect(media, path, 20, 40))
    assert first["status"] == second["status"] == "observed"
    assert first_audio["status"] == second_audio["status"] == "model_unavailable"
    early, late = first_audio["waveform"], second_audio["waveform"]
    assert early["coverage_ranges_ms"] == [[0, 20000]]
    assert early["requested_range_ms"] == [0, 40000]
    assert early["analysis_range_ms"] == [0, 20000]
    assert early["unmeasured_ranges_ms"] == [[20000, 40000]]
    assert early["silence_ranges_ms"] == [[15000, 20000]]
    assert early["non_silent_ranges_ms"] == [[0, 15000]]
    assert early["tones"] == [{"start_ms": 0, "end_ms": 15000, "frequency_hz": 440.0}]
    assert late["coverage_ranges_ms"] == [[20000, 40000]]
    assert late["unmeasured_ranges_ms"] == late["padding_ranges_ms"] == []
    assert late["silence_ranges_ms"] == [[20000, 25000]]
    assert late["non_silent_ranges_ms"] == [[25000, 40000]]
    assert late["tones"] == [{"start_ms": 25000, "end_ms": 40000, "frequency_hz": 880.0}]
    assert early["rms_dbfs"] == pytest.approx(-14.72, abs=0.1)
    assert early["peak_dbfs"] == pytest.approx(-10.46, abs=0.1)
    timeline = second["timeline"]["modalities"]["audio"]
    assert timeline["decoded_range_ms"] == [20000, 40000]
    assert timeline["model_input"]["source_sample_ranges_ms"] == [[20000, 40000]]
    assert timeline["model_input"]["clip_range_ms"] is None
    assert timeline["model_result"]["valid"] is False
    _, preview = asyncio.run(inspect(media, path, 0, 1, waveform=False))
    assert preview == {"status": "model_unavailable"}


def test_last_four_seconds_in_sixty_second_video_and_independent_models(tmp_path, av_tools):
    decoder, ffmpeg = av_tools
    path = tmp_path / "late-electronic-tone.mp4"
    ffmpeg(
        "-f", "lavfi", "-i", "color=black:s=16x16:r=4:d=60",
        "-f", "lavfi", "-i",
        "aevalsrc=if(lt(t\\,56)\\,0\\,0.3*sin(2*PI*880*t)):s=44100:d=60",
        "-c:v", "mpeg4", "-c:a", "aac", path,
    )
    media = observer(decoder, models=True)
    checkpoints = []
    started = set()

    async def run():
        transcript_done = asyncio.Event()

        def checkpoint(observation):
            checkpoints.append(observation)
            if observation["modalities"].get("transcript", {}).get("status") == "observed":
                transcript_done.set()

        async def model(request, identity, options, profile, parts, check):
            label = parts[0]["text"]
            started.add(profile)
            with wave.open(BytesIO(base64.b64decode(parts[1]["input_audio"]["data"]))) as clip:
                assert clip.getframerate() == 16000
                samples = clip.readframes(clip.getnframes())
            assert any(samples[-16000:])
            assert "range_s=40.0..60.0" in label
            if profile == ASR_PROFILE:
                assert "ffmpeg_decoded_audio" not in label
                return {"status": "observed", "observation": "没有可辨识言语"}
            assert "ffmpeg_decoded_audio" in label and "880.0" in label
            await asyncio.wait_for(transcript_done.wait(), 2)
            return {"status": "model_failed"}

        media._model = model
        return await inspect(media, path, 40, 60, modes=("audio", "transcript"), checkpoint=checkpoint)

    result, audio = asyncio.run(run())
    assert started == {AUDIO_PROFILE, ASR_PROFILE}
    assert audio["status"] == "model_failed"
    assert result["modalities"]["transcript"]["observation"] == "没有可辨识言语"
    assert "waveform" not in result["modalities"]["transcript"]
    waveform = audio["waveform"]
    assert waveform["coverage_ranges_ms"] == [[40000, 60000]]
    assert waveform["non_silent_ranges_ms"] == [[56000, 60000]]
    assert waveform["silence_ranges_ms"] == [[40000, 56000]]
    assert waveform["tones"] == [{"start_ms": 56000, "end_ms": 60000, "frequency_hz": 880.0}]
    assert checkpoints[0]["modalities"]["audio"]["status"] == "not_attempted"
    assert checkpoints[0]["modalities"]["audio"]["waveform"] == waveform


def test_absolute_fragment_with_delayed_audio_and_timestamp_gap(tmp_path, av_tools):
    decoder, ffmpeg = av_tools
    path = tmp_path / "fragment.mkv"
    ffmpeg(
        "-f", "lavfi", "-i", "color=black:s=16x16:r=4:d=4",
        "-f", "lavfi", "-i", "sine=frequency=660:sample_rate=16000:duration=4",
        "-af", r"aselect=not(between(t\,0\,1)+between(t\,1.5\,2))",
        "-c:v", "mpeg4", "-c:a", "pcm_s16le", "-output_ts_offset", "50", path,
    )
    media = observer(decoder, models=True)

    async def model(request, identity, options, profile, parts, check):
        with wave.open(BytesIO(base64.b64decode(parts[1]["input_audio"]["data"]))) as clip:
            samples = clip.readframes(clip.getnframes())
        assert any(samples[:1000])
        offset = round((51.7 - 51.024) * 16000) * 2
        assert not any(samples[offset : offset + 1000])
        assert any(samples[-1000:])
        return {"status": "observed", "observation": "一段电子音"}

    media._model = model
    window = MediaWindow(60, 54, path.read_bytes(), {"audio": "applicable"})
    result, audio = asyncio.run(inspect(media, None, 50, 53, window=window))
    facts = audio["waveform"]
    assert facts["coverage_ranges_ms"] == [[51024, 51536], [52048, 53000]]
    assert facts["unmeasured_ranges_ms"] == [[50000, 51024], [51536, 52048]]
    assert facts["padding_ranges_ms"] == [[51536, 52048]]
    assert facts["silence_ranges_ms"] == []
    assert facts["non_silent_ranges_ms"] == facts["coverage_ranges_ms"]
    assert {tone["frequency_hz"] for tone in facts["tones"]} == {660.0}
    timeline = result["timeline"]["modalities"]["audio"]
    assert timeline["decoded_range_ms"] == [51024, 53000]
    assert timeline["model_input"]["padding_ranges_ms"] == [[51536, 52048]]

    _, empty = asyncio.run(inspect(media, None, 51.7, 51.9, window=window))
    assert empty["status"] == empty["waveform"]["status"] == "no_samples"
    assert empty["waveform"]["silence_ranges_ms"] == []


@pytest.mark.parametrize(
    "source,frequency",
    [
        ("aevalsrc=0.2*sin(2*PI*440*t)+0.12*sin(2*PI*880*t):s=16000:d=1", None),
        ("aevalsrc=0.2*sin(2*PI*440*t)|0.2*sin(2*PI*880*t):s=16000:d=1", None),
        ("aevalsrc=0.2*sin(2*PI*440*t)|-0.2*sin(2*PI*440*t):s=16000:d=1", 440.0),
        ("aevalsrc=0.2*sin(2*PI*(440*t+25*t*t)):s=16000:d=1", None),
        ("anoisesrc=color=white:amplitude=0.1:r=16000:d=1:seed=123", None),
    ],
)
def test_tone_requires_a_stable_single_sinusoid_in_active_channels(tmp_path, av_tools, source, frequency):
    decoder, ffmpeg = av_tools
    path = tmp_path / "signal.wav"
    ffmpeg("-f", "lavfi", "-i", source, "-c:a", "pcm_s16le", path)
    _, audio = asyncio.run(inspect(observer(decoder), path, 0, 1))
    facts = audio["waveform"]
    assert facts["status"] == "measured"
    assert facts["non_silent_ranges_ms"] == [[0, 1000]]
    assert facts["tones"] == (
        [{"start_ms": 0, "end_ms": 1000, "frequency_hz": frequency}]
        if frequency is not None else []
    )


def test_no_track_unreadable_and_measured_zero_remain_distinct(tmp_path, av_tools):
    decoder, ffmpeg = av_tools
    media = observer(decoder)
    bad, muted, silent = (tmp_path / name for name in ("bad.wav", "muted.mp4", "silent.wav"))
    bad.write_bytes(b"not playable")
    ffmpeg("-f", "lavfi", "-i", "color=black:s=16x16:r=4:d=1", "-c:v", "mpeg4", muted)
    ffmpeg("-f", "lavfi", "-i", "anullsrc=r=16000:cl=mono:d=1", "-c:a", "pcm_s16le", silent)
    for path, expected in ((bad, "unreadable"), (muted, "no_track"), (silent, "measured")):
        _, audio = asyncio.run(inspect(media, path, 0, 1))
        facts = audio["waveform"]
        assert facts["status"] == expected
        assert facts["peak_dbfs"] is facts["rms_dbfs"] is None
        assert facts["silence_ranges_ms"] == ([[0, 1000]] if path == silent else [])
