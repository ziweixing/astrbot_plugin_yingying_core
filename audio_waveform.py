"""Measure source PCM on its media timeline before generating any playback padding."""

import math
import re
import sys
import wave
from array import array
from io import BytesIO
from statistics import median

SAMPLE_RATE = 16000
ANALYSIS_WINDOW_MS = 100
WINDOW_SAMPLES = SAMPLE_RATE * ANALYSIS_WINDOW_MS // 1000
SILENCE_THRESHOLD_DBFS = -50.0
SILENCE_PEAK_THRESHOLD_DBFS = -35.0
FULL_SCALE = 32768
SILENCE_POWER = FULL_SCALE**2 * 10 ** (SILENCE_THRESHOLD_DBFS / 10)
SILENCE_PEAK = FULL_SCALE * 10 ** (SILENCE_PEAK_THRESHOLD_DBFS / 20)
MIN_TONE_HZ = 50
MAX_TONE_HZ = 4000
MIN_TONE_WINDOWS = 3
MIN_TONE_POWER_FRACTION = 0.999

_PCM_FRAME = re.compile(
    rb"\[Parsed_ashowinfo_\d+ @ [^\]]+\] n:\d+ pts:(-?\d+)\s+"
    rb"pts_time:\S+ fmt:s16 channels:(\d+) .*? rate:16000 nb_samples:(\d+)"
)


def _range_ms(start, end):
    return [round(start * 1000), round(end * 1000) if end is not None else None]


def waveform_unavailable(status, start, end, *, stream=None):
    requested = _range_ms(start, end)
    return {
        "version": 1,
        "source": "ffmpeg_decoded_audio",
        "status": status,
        "stream": stream,
        "requested_range_ms": requested,
        "analysis_range_ms": None,
        "coverage_ranges_ms": [],
        "unmeasured_ranges_ms": [requested] if end is None or end > start else [],
        "padding_ranges_ms": [],
        "sample_rate_hz": SAMPLE_RATE,
        "silence_threshold_dbfs": SILENCE_THRESHOLD_DBFS,
        "silence_peak_threshold_dbfs": SILENCE_PEAK_THRESHOLD_DBFS,
        "analysis_window_ms": ANALYSIS_WINDOW_MS,
        "rms_dbfs": None,
        "peak_dbfs": None,
        "silence_ranges_ms": [],
        "non_silent_ranges_ms": [],
        "tones": [],
    }


def _pts_tolerance(stream):
    # A container with millisecond-quantized PTS can round successive packet edges
    # independently. Snap only that quantization error, without inserting samples.
    try:
        numerator, denominator = stream["time_base"].split("/")
        samples = math.ceil(SAMPLE_RATE * int(numerator) / int(denominator))
    except (KeyError, ValueError, ZeroDivisionError):
        samples = 1
    return max(1, min(samples, SAMPLE_RATE // 1000))


def _pcm_spans(data, log, stream, pts_offset, left, right):
    """Return disjoint sample spans and their channel count, without any padding."""
    frames = _PCM_FRAME.finditer(log)
    cursor = 0
    channels = None
    spans = []
    samples = array("h")
    samples.frombytes(data)
    if sys.byteorder != "little":
        samples.byteswap()
    tolerance = _pts_tolerance(stream)
    for frame in frames:
        pts, frame_channels, count = map(int, frame.groups())
        if not frame_channels or channels not in (None, frame_channels):
            raise ValueError("Inconsistent waveform channel count")
        channels = frame_channels
        next_cursor = cursor + count * channels
        if next_cursor > len(samples):
            raise ValueError("PCM is shorter than its decoded frame metadata")
        start = pts + pts_offset
        previous_end = spans[-1][0] + len(spans[-1][1]) // channels if spans else left
        # Snap only after the first frame. Its initial position may represent a real gap.
        if spans and abs(start - previous_end) <= tolerance:
            start = previous_end
        clip_start = max(left, previous_end, start)
        clip_end = min(right, start + count)
        if clip_start < clip_end:
            block = samples[
                cursor + (clip_start - start) * channels :
                cursor + (clip_end - start) * channels
            ]
            if spans and clip_start == previous_end:
                spans[-1][1].extend(block)
            else:
                spans.append((clip_start, block))
        cursor = next_cursor
    if cursor != len(samples):
        raise ValueError("Missing matching audio frame timestamps for decoded PCM")
    return spans, channels


def _append_range(ranges, start, end):
    if end <= start:
        return
    if ranges and start <= ranges[-1][1]:
        ranges[-1][1] = max(end, ranges[-1][1])
    else:
        ranges.append([start, end])


def _sample_ranges_ms(ranges):
    result = []
    for start, end in ranges:
        _append_range(
            result, round(start * 1000 / SAMPLE_RATE), round(end * 1000 / SAMPLE_RATE)
        )
    return result


def _unmeasured_ranges(requested, coverage):
    cursor, end = requested
    gaps = []
    for left, right in coverage:
        if cursor < left:
            gaps.append([cursor, left])
        cursor = right
    if end is not None and cursor < end:
        gaps.append([cursor, end])
    return gaps


def _dbfs(value, *, power):
    return round((10 if power else 20) * math.log10(value), 2) if value else None


def _near_frequency(first, second):
    return abs(first - second) <= max(0.6, first * 0.002)


def _pure_frequency(samples):
    """Return a frequency only when a stationary sinusoid explains the waveform."""
    mean = sum(samples) / len(samples)
    centered = [sample - mean for sample in samples]
    crossings = [
        i - before / (after - before)
        for i, (before, after) in enumerate(zip(centered, centered[1:]))
        if before <= 0 < after
    ]
    if len(crossings) < 4:
        return None
    periods = [second - first for first, second in zip(crossings, crossings[1:])]
    period = median(periods)
    if min(periods) < period * 0.98 or max(periods) > period * 1.02:
        return None
    frequency = SAMPLE_RATE * (len(crossings) - 1) / (crossings[-1] - crossings[0])
    if not MIN_TONE_HZ - 0.1 <= frequency <= MAX_TONE_HZ + 0.1:
        return None

    # Least squares for the sinusoid's sine and cosine components. Remove the
    # bases' means too so a small DC offset or a fractional cycle cannot skew fit.
    phase = math.tau * frequency / SAMPLE_RATE
    cosine_step, sine_step = math.cos(phase), math.sin(phase)
    cosine, sine = 1.0, 0.0
    xx = yy = xy = sx = sy = xc = ys = energy = 0.0
    for sample in centered:
        xx += cosine * cosine
        yy += sine * sine
        xy += cosine * sine
        sx += cosine
        sy += sine
        xc += sample * cosine
        ys += sample * sine
        energy += sample * sample
        cosine, sine = (
            cosine * cosine_step - sine * sine_step,
            sine * cosine_step + cosine * sine_step,
        )
    xx -= sx * sx / len(samples)
    yy -= sy * sy / len(samples)
    xy -= sx * sy / len(samples)
    determinant = xx * yy - xy * xy
    explained = (xc * xc * yy + ys * ys * xx - 2 * xc * ys * xy) / determinant
    return frequency if explained >= energy * MIN_TONE_POWER_FRACTION else None


def _tone_ranges(windows):
    tones = []
    run = []

    def add_tone():
        if len(run) >= MIN_TONE_WINDOWS:
            tones.append({
                "start_ms": round(run[0][0] * 1000 / SAMPLE_RATE),
                "end_ms": round(run[-1][1] * 1000 / SAMPLE_RATE),
                "frequency_hz": round(median(window[2] for window in run), 1),
            })

    for start, end, frequency in windows:
        if run and (
            start != run[-1][1]
            or not _near_frequency(run[0][2], frequency)
        ):
            add_tone()
            run = []
        run.append((start, end, frequency))
    add_tone()
    return tones


def _measure_spans(spans, channels):
    from .media_preanalysis import classify_pcm_acoustics

    silence, non_silent, tones = [], [], []
    mono_samples: list[int] = []
    peak = count = 0
    power_sums = [0] * channels
    for start, samples in spans:
        for offset in range(0, len(samples), WINDOW_SAMPLES * channels):
            block = samples[offset : offset + WINDOW_SAMPLES * channels]
            size = len(block) // channels
            count += size
            left = start + offset // channels
            right = left + size
            active = False
            stable = size == WINDOW_SAMPLES
            frequency = None
            for channel in range(channels):
                channel_samples = block[channel::channels]
                power = sum(sample * sample for sample in channel_samples)
                channel_peak = max(-min(channel_samples), max(channel_samples))
                power_sums[channel] += power
                peak = max(peak, channel_peak)
                if power / size < SILENCE_POWER and channel_peak < SILENCE_PEAK:
                    continue
                active = True
                if stable:
                    candidate = _pure_frequency(channel_samples)
                    stable = candidate is not None and (
                        frequency is None or _near_frequency(frequency, candidate)
                    )
                    frequency = candidate
            if len(mono_samples) < SAMPLE_RATE * 20:
                if channels == 1:
                    mono_samples.extend(block)
                else:
                    for idx in range(size):
                        base = idx * channels
                        mono_samples.append(sum(block[base : base + channels]) // channels)
            _append_range(non_silent if active else silence, left, right)
            if stable and frequency is not None:
                tones.append((left, right, frequency))
    silence_ms = _sample_ranges_ms(silence)
    non_silent_ms = _sample_ranges_ms(non_silent)
    tone_list = _tone_ranges(tones)
    return {
        "rms_dbfs": _dbfs(max(power_sums) / count / FULL_SCALE**2, power=True),
        "peak_dbfs": _dbfs(peak / FULL_SCALE, power=False),
        "silence_ranges_ms": silence_ms,
        "non_silent_ranges_ms": non_silent_ms,
        "tones": tone_list,
        "acoustics": classify_pcm_acoustics(
            mono_samples,
            sample_rate=SAMPLE_RATE,
            silence_ranges_ms=silence_ms,
            non_silent_ranges_ms=non_silent_ms,
            tones=tone_list,
        ),
    }


def _model_wav(spans, channels):
    left = cursor = spans[0][0]
    padding = []
    output = BytesIO()
    with wave.open(output, "wb") as sound:
        sound.setparams((1, 2, SAMPLE_RATE, 0, "NONE", "not compressed"))
        for start, samples in spans:
            if start > cursor:
                sound.writeframesraw(bytes((start - cursor) * 2))
                padding.append((cursor, start))
            cursor = start + len(samples) // channels
            if channels != 1:
                samples = array(
                    "h",
                    (
                        round(sum(samples[i : i + channels]) / channels)
                        for i in range(0, len(samples), channels)
                    ),
                )
            if sys.byteorder != "little":
                samples = samples[:]
                samples.byteswap()
            sound.writeframesraw(samples.tobytes())
    return (
        output.getvalue(),
        [round(left / SAMPLE_RATE, 6), round(cursor / SAMPLE_RATE, 6)],
    ), _sample_ranges_ms(padding)


def measure_decoded_audio(
    data, log, *, stream, pts_offset, requested, analysis, make_model_audio
):
    """Map decoded PCM frames to source time and optionally make their model input."""
    result = waveform_unavailable("no_samples", *requested, stream=stream["index"])
    result["analysis_range_ms"] = _range_ms(*analysis)
    spans, channels = _pcm_spans(
        data,
        log,
        stream,
        round(pts_offset * SAMPLE_RATE),
        round(analysis[0] * SAMPLE_RATE),
        round(analysis[1] * SAMPLE_RATE),
    )
    if not spans:
        return result, None
    coverage = _sample_ranges_ms(
        (start, start + len(samples) // channels) for start, samples in spans
    )
    result.update(
        status="measured",
        channels=channels,
        coverage_ranges_ms=coverage,
        unmeasured_ranges_ms=_unmeasured_ranges(result["requested_range_ms"], coverage),
        **_measure_spans(spans, channels),
    )
    clip = None
    if make_model_audio:
        clip, result["padding_ranges_ms"] = _model_wav(spans, channels)
    return result, clip
