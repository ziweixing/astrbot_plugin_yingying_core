"""Exercise actual timed files and wire payloads through the native QQ and N2 paths."""

import asyncio
import base64
import json
import shutil
import struct
import subprocess
import sys
import wave
from contextlib import asynccontextmanager
from io import BytesIO
from pathlib import Path
from types import SimpleNamespace

import pytest
from PIL import Image

from astrbot_plugin_yingying_core.adapters import plugin_http
from astrbot_plugin_yingying_core.adapters.web_reading import WebReading
from astrbot_plugin_yingying_core.store import StoreError
from astrbot_plugin_yingying_core.temporal_media import FFmpeg
from test_f1_accounts import onebot
from test_f2_memory_tool import scripted_http
from test_images_m1 import assistant, setup
from test_l1_l2_life import add_candidate, decision
from test_m3x_qq_native import drain, event
from test_n1_n2_exploration import _web_ready, reply, tool


@pytest.fixture
def clips(tmp_path, monkeypatch):
    ffmpeg, ffprobe = shutil.which("ffmpeg"), shutil.which("ffprobe")
    if not ffmpeg or not ffprobe:
        pytest.skip("Test requires ffmpeg and ffprobe on PATH")
    video, timed, audio = (
        tmp_path / name for name in ("video.mkv", "timed.mkv", "audio.wav")
    )
    subtitles = tmp_path / "words.srt"
    subtitles.write_text(
        "1\n00:00:00,250 --> 00:00:01,050\nSubtitle from local track\n\n",
        encoding="utf-8",
    )

    def run(*arguments):
        subprocess.run(
            [ffmpeg, "-v", "error", "-y", *map(str, arguments)],
            capture_output=True,
            check=True,
        )

    run(
        "-f",
        "lavfi",
        "-i",
        "color=red:s=64x48:r=8:d=1",
        "-f",
        "lavfi",
        "-i",
        "color=blue:s=64x48:r=8:d=1",
        "-f",
        "lavfi",
        "-i",
        "sine=frequency=660:duration=2",
        "-filter_complex",
        "[0:v][1:v]concat=n=2:v=1:a=0[out]",
        "-map",
        "[out]",
        "-map",
        "2:a",
        "-c:v",
        "mpeg4",
        "-c:a",
        "pcm_s16le",
        video,
    )
    run("-i", video, "-i", subtitles, "-map", "0", "-map", "1", "-c", "copy", timed)
    run("-i", video, "-map", "0:a", "-c:a", "pcm_s16le", audio)

    class LocalResolver:
        def __init__(self, ref, *, media_type):
            assert media_type in {"file", "video"}
            self.ref = ref

        @asynccontextmanager
        async def as_path(self):
            yield SimpleNamespace(path=Path(self.ref))

    monkeypatch.setitem(
        sys.modules,
        "astrbot.core.utils.media_utils",
        SimpleNamespace(
            MediaResolver=LocalResolver,
            DownloadFileHTTPError=type("DownloadFileHTTPError", (RuntimeError,), {}),
        ),
    )
    profile = {"ffmpeg_path": ffmpeg, "ffprobe_path": ffprobe}
    for kind in ("asr", "audio"):
        provider, model = f"{kind}-provider", f"{kind}-fixture"
        connection_path = tmp_path / f"{kind}-connection"
        connection_path.write_text(
            json.dumps(
                {
                    "provider_id": provider,
                    "model": model,
                    "endpoint": "https://fixture.example/v1/chat/completions",
                    "api_key": "fixture-key",
                    "timeout_seconds": 10,
                }
            ),
            encoding="utf-8",
        )
        profile[kind] = {
            "provider_id": provider,
            "model": model,
            "connection_path": str(connection_path),
        }
    return SimpleNamespace(video=video, timed=timed, audio=audio, profile=profile)


def component(name, path):
    return type(name, (), {"file": str(path), "url": None, "path": None})()


def inspect_media(identity, *, call_id="inspect", **options):
    result = tool("inspect_media", "media_id", identity, call_id)
    result["tool_calls"][0]["function"]["arguments"] = json.dumps(
        {"media_id": identity, "question": "请补看实际片段", **options}
    )
    return result


def RGB_frames(payload):
    assert payload["model"] == "vision-fixture"
    parts = payload["messages"][0]["content"]
    images = []
    for label, part in zip(parts[1::2], parts[2::2], strict=True):
        assert part["type"] == "image_url"
        encoded = part["image_url"]["url"].split(",", 1)[1]
        image = Image.open(BytesIO(base64.b64decode(encoded, validate=True))).convert(
            "RGB"
        )
        images.append((label["text"], image.getpixel((0, 0))))
    return images


def assert_sound(payload, model):
    assert payload["model"] == model
    parts = payload["messages"][0]["content"]
    assert [part["type"] for part in parts] == ["text", "input_audio"]
    part = parts[1]["input_audio"]
    assert part["format"] == "wav"
    with wave.open(
        BytesIO(base64.b64decode(part["data"], validate=True)), "rb"
    ) as sound:
        assert sound.getframerate() == 16000
        samples = list(struct.iter_unpack("<h", sound.readframes(sound.getnframes())))
        assert len(samples) >= 4000 and max(abs(sample) for (sample,) in samples) > 500


@pytest.mark.parametrize("use_astrbot", [False, True], ids=["plugin", "astrbot"])
def test_audio_url_binding_transports_extracted_wav(tmp_path, monkeypatch, clips, use_astrbot):
    async def run():
        host_config = {"provider": []}
        expected_models = []
        for kind, variant in (("asr", "Instruct"), ("audio", "Captioner")):
            binding = clips.profile[kind]
            path = Path(binding["connection_path"])
            connection = json.loads(path.read_text(encoding="utf-8"))
            if use_astrbot:
                model = f"siliconflow/Qwen/Qwen3-Omni-30B-A3B-{variant}"
                host_config["provider"].append({
                    "id": binding["provider_id"], "model": model, "enable": True,
                    "type": "openai_chat_completion", "modalities": ["audio"],
                    "api_base": "https://fixture.example/v1", "key": ["fixture-key"],
                    "timeout": 10,
                })
                del binding["connection_path"]
                binding.update(model=model, use_astrbot=True)
                path.unlink()
            else:
                connection["audio_input"] = "audio_url"
                path.write_text(json.dumps(connection), encoding="utf-8")
            expected_models.append(binding["model"])
        runtime, plugin = await setup(
            tmp_path, monkeypatch, profile_extra=clips.profile, host_config=host_config,
        )
        native = event("magpie-audio", [], private=True)
        native.get_messages = lambda: [component("Record", clips.audio)]
        native.get_message_str = lambda: ""
        calls = scripted_http(
            monkeypatch,
            [assistant("转写结果"), assistant("声音结果"), assistant("收到音频")],
        )
        await plugin.ingress_event(native)
        await drain(runtime)
        for request, model in zip(calls[:2], expected_models, strict=True):
            assert request["model"] == model
            _, part = request["messages"][0]["content"]
            assert part["type"] == "audio_url"
            prefix, wav = part["audio_url"]["url"].split(",", 1)
            assert prefix == "data:audio/wav;base64"
            with wave.open(BytesIO(base64.b64decode(wav, validate=True)), "rb") as sound:
                assert sound.getframerate() == 16000
                assert sound.getnframes() >= 4000
        await plugin.terminate()

    asyncio.run(run())


def test_qq_video_audio_uses_actual_media_timestamp_and_same_root(
    tmp_path, monkeypatch, clips
):
    async def run():
        runtime, plugin = await setup(
            tmp_path, monkeypatch, profile_extra=clips.profile
        )
        db = runtime.repository.connection
        native = event("timed", [], private=True)
        native.get_messages = lambda: [component("Video", clips.timed)]
        native.get_message_str = lambda: ""
        native.stop_event = lambda: setattr(native, "stopped", True)
        calls = scripted_http(
            monkeypatch,
            [
                assistant("红色切换为蓝色"),
                assistant("存在稳定音调"),
                assistant("看到了颜色变化"),
            ],
        )
        await plugin.ingress_event(native)
        assert native.stopped
        await drain(runtime)
        frames = RGB_frames(calls[0])
        assert len(frames) == 4 and "1.000000" in frames[2][0]
        assert frames[0][1][0] > 200 and frames[2][1][2] > 200
        assert_sound(calls[1], "audio-fixture")
        packet = json.dumps(calls[2], ensure_ascii=False)
        assert (
            "Subtitle from local track" in packet
            and "1.05" in packet
            and "0.25" in packet
        )
        saved = db.execute(
            "SELECT m.id,e.id,e.scope,e.revision FROM yy_temporal_media m JOIN yy_evidence e ON e.id=m.evidence_id"
        ).fetchone()
        assert (await runtime.send_next())["state"] == "submitted"

        # A video with no captions must send extracted audio to the ASR profile.
        mixed = onebot("mixed", [], text="听这段说了什么")
        parts = mixed.get_messages()
        mixed.get_messages = lambda: [*parts, component("Video", clips.video)]
        calls = scripted_http(
            monkeypatch,
            [
                assistant("看到红蓝切换"),
                assistant("能听到一句台词"),
                assistant("听到稳定音调"),
                assistant("画面红蓝，附有一段声音"),
            ],
        )
        await plugin.ingress_event(mixed)
        assert mixed.stopped
        await drain(runtime)
        assert_sound(calls[1], "asr-fixture")
        assert_sound(calls[2], "audio-fixture")
        assert "no_track" in json.dumps(calls[3], ensure_ascii=False)
        assert (await runtime.send_next())["state"] == "submitted"

        audio = event("pure-audio", [], private=True)
        audio.get_messages = lambda: [component("Record", clips.audio)]
        audio.get_message_str = lambda: ""
        calls = scripted_http(
            monkeypatch,
            [assistant("转写结果"), assistant("声音结果"), assistant("收到音频")],
        )
        await plugin.ingress_event(audio)
        await drain(runtime)
        assert_sound(calls[0], "asr-fixture")
        assert_sound(calls[1], "audio-fixture")
        assert (await runtime.send_next())["state"] == "submitted"

        # Quote after the normal lookback and then add two actual temporal inspections.
        for i in range(8):
            await plugin.ingress_event(event(f"intervening-{i}", [], private=True))
        db.execute("UPDATE yy_jobs SET state='cancelled' WHERE state='pending'")
        follow = event("follow", [], private=True)
        parts = follow.get_messages()
        quote = type("Reply", (), {"id": "timed", "sender_id": "friend-1"})()
        follow.get_messages = lambda: [quote, *parts]
        calls = scripted_http(
            monkeypatch,
            [
                inspect_media(
                    saved[0],
                    modalities=["frames"],
                    start=0.75,
                    end=1.5,
                    frame_count=5,
                    crop=[0, 500, 1000, 1000],
                ),
                assistant("半区从红转蓝"),
                inspect_media(
                    saved[0], call_id="audio", modalities=["audio"], start=1.0, end=1.5
                ),
                assistant("这一段仍有音调"),
                assistant("补看片段得到了变化时间"),
            ],
        )
        await plugin.ingress_event(follow)
        await drain(runtime)
        assert RGB_frames(calls[1])[0][0].startswith("媒体时间 0.750000")
        assert_sound(calls[3], "audio-fixture")
        provenance = json.loads(calls[4]["messages"][-1]["content"])
        assert provenance["modalities"]["audio"]["clip_range"] == [1.0, 1.5]
        assert (
            db.execute(
                "SELECT count(*) FROM yy_projections WHERE input_watermark=?",
                (saved[1],),
            ).fetchone()[0]
            == 1
        )
        assert not db.execute(
            "SELECT 1 FROM yy_run_requests WHERE request_json LIKE '%UklGR%' OR request_json LIKE '%data:image/%'"
        ).fetchone()
        assert (
            db.execute(
                "SELECT count(*) FROM yy_model_calls WHERE profile IN ('m2-media-asr-v1','m2-media-audio-v1') AND usage_json IS NOT NULL"
            ).fetchone()[0]
            == 6
        )
        await runtime.evidence.tombstone_roots(
            command_id="delete-temporal-root",
            scope=saved[2],
            roots=((saved[1], saved[3]),),
        )
        assert not db.execute(
            "SELECT 1 FROM yy_temporal_media WHERE id=?", (saved[0],)
        ).fetchone()
        assert (
            db.execute(
                "SELECT status FROM yy_projections WHERE input_watermark=?", (saved[1],)
            ).fetchone()[0]
            == "redacted"
        )
        assert await runtime.send_next() is None
        await plugin.terminate()

    asyncio.run(run())


def test_unreadable_and_inflight_audio_deletion(tmp_path, monkeypatch, clips):
    async def run():
        runtime, plugin = await setup(
            tmp_path, monkeypatch, profile_extra=clips.profile
        )
        db = runtime.repository.connection
        bad = tmp_path / "bad.wav"
        bad.write_bytes(b"not playable")
        native = event("unreadable", [], private=True)
        parts = native.get_messages()
        native.get_messages = lambda: [*parts, component("Record", bad)]
        native.get_message_str = lambda: "这段能听见吗"
        calls = scripted_http(monkeypatch, [assistant("这段音频无法读取")])
        await plugin.ingress_event(native)
        await drain(runtime)
        content = json.dumps(calls[0], ensure_ascii=False)
        assert "media_unreadable" in content and "这段能听见吗" in content
        assert (await runtime.send_next())["state"] == "submitted"

        audio = event("race-audio", [], private=True)
        audio.get_messages = lambda: [component("Record", clips.audio)]
        audio.get_message_str = lambda: ""
        await plugin.ingress_event(audio)
        source = db.execute(
            "SELECT * FROM yy_evidence WHERE external_id='race-audio'"
        ).fetchone()

        async def delete_during_response(number):
            assert number == 1
            await runtime.evidence.tombstone_roots(
                command_id="delete-audio-in-flight",
                scope=source["scope"],
                roots=((source["id"], source["revision"]),),
            )

        calls = scripted_http(
            monkeypatch,
            [assistant("已失效的录音转写")],
            before_response=delete_during_response,
        )
        with pytest.raises(StoreError):
            await drain(runtime)
        assert (
            len(calls) == 1
            and not db.execute(
                "SELECT 1 FROM yy_temporal_media WHERE evidence_id=?", (source["id"],)
            ).fetchone()
        )
        assert not db.execute(
            "SELECT 1 FROM yy_projections WHERE input_watermark=?", (source["id"],)
        ).fetchone()
        assert await runtime.send_next() is None
        await plugin.terminate()

    asyncio.run(run())


@pytest.mark.parametrize("allows_media", [True, False])
def test_web_temporal_media_and_track_return_through_life_task(
    tmp_path, monkeypatch, clips, allows_media
):
    async def run():
        page_url = "https://example.test/page"
        media_url = "https://example.test/film.mkv"
        track_url = "https://example.test/dialogue.vtt"
        runtime, plugin = await setup(
            tmp_path, monkeypatch, memory=True, profile_extra=clips.profile
        )
        source, _ = await add_candidate(runtime, plugin)

        async def no_text(self, url):
            return {"status": "no_content", "url": url, "read_at": 123}

        async def fetch_page(url, **kwargs):
            assert url == page_url
            return (
                url,
                "text/html",
                b"""<video><source src='/film.mkv'><track src='/dialogue.vtt'
                   kind='captions' srclang='en'></video><a href='/film.mkv'>download</a>
                   <a href='http://[broken'>malformed</a>""",
            )

        acquired = []

        async def fetch_file(url, **kwargs):
            acquired.append(url)
            if url == media_url and allows_media:
                return url, "video/x-matroska", clips.video.read_bytes()
            return None

        async def fetch_track(url, **kwargs):
            assert url == track_url
            return (
                url,
                "text/vtt",
                b"WEBVTT\n\n00:00:00.315 --> 00:00:01.400\nLine from webpage track\n\n",
            )

        monkeypatch.setattr(WebReading, "_read_text", no_text)
        monkeypatch.setattr(
            "astrbot_plugin_yingying_core.life.fetch_web_resource", fetch_file
        )
        runtime.web_reading = WebReading({}, runtime.clock, media_enabled=True)

        # Both discovery and track retrieval are fake HTTP, with distinct content sources.
        async def resource(url, **kwargs):
            return await (
                fetch_page(url, **kwargs)
                if url == page_url
                else fetch_track(url, **kwargs)
            )

        monkeypatch.setattr(
            "astrbot_plugin_yingying_core.temporal_media.fetch_web_resource", resource
        )
        script = [
            reply("网页中的视频内容是什么"),
            _web_ready(),
            tool("web_open", "url", page_url, "open"),
            assistant("placeholder"),
        ]
        script += (
            [
                assistant("颜色先红后蓝"),
                assistant("下一轮补听"),
                assistant("媒体后半段有单一音调"),
                assistant("根据画面与字幕理解了视频"),
                decision("later"),
            ]
            if allows_media
            else [assistant("没有可读的媒体内容")]
        )
        calls = scripted_http(monkeypatch, script)
        post = plugin_http.aiohttp.ClientSession.post

        def propose(self, endpoint, **kwargs):
            result = post(self, endpoint, **kwargs)
            if len(calls) == 4:
                data = json.loads(kwargs["json"]["messages"][-1]["content"])
                ref = data["temporal_references"][0]
                assert (
                    len(data["temporal_references"]) == 1
                    and ref["tracks"][0]["url"] == track_url
                )
                result.message = inspect_media(
                    ref["media_id"], modalities=["frames", "subtitles"]
                )
            if allows_media and len(calls) == 6:
                data = json.loads(kwargs["json"]["messages"][-1]["content"])
                result.message = inspect_media(
                    data["media_id"],
                    call_id="listen",
                    modalities=["audio"],
                    start=1,
                    end=1.5,
                )
            return result

        monkeypatch.setattr(plugin_http.aiohttp.ClientSession, "post", propose)
        assert runtime.life.schedule_exploration()
        assert (
            await runtime.life.run_next()
            and await runtime.life.run_next()
            and await runtime.life.run_next()
        )
        db = runtime.repository.connection
        task = db.execute(
            "SELECT t.state,s.result_ref,s.operation_id FROM yy_tasks t JOIN yy_task_steps s ON s.task_id=t.id"
        ).fetchone()
        assert acquired == [media_url]
        if not allows_media:
            assert task["state"] == "failed" and task["result_ref"] is None
            assert (
                "media_unavailable" in task["operation_id"]
                and "no_content" in task["operation_id"]
            )
        else:
            assert task["state"] == "succeeded"
            assert len(RGB_frames(calls[4])) == 4
            assert_sound(calls[6], "audio-fixture")
            data = json.loads(calls[5]["messages"][-1]["content"])
            tracks = data["modalities"]["subtitles"]["tracks"]
            assert tracks[0]["origin"]["url"] == track_url
            assert tracks[0]["cues"] == [
                {"start": 0.315, "end": 1.4, "text": "Line from webpage track"}
            ]
            media = db.execute("SELECT * FROM yy_temporal_media").fetchone()
            assert media["evidence_id"] == task["result_ref"]
            note = db.execute(
                "SELECT text FROM yy_projections WHERE input_watermark=?",
                (media["evidence_id"],),
            ).fetchone()[0]
            assert (
                "Line from webpage track" in note and "根据画面与字幕理解了视频" in note
            )
            await runtime.evidence.tombstone_roots(
                command_id="delete-web-temporal-root",
                scope=source["scope"],
                roots=((source["id"], source["revision"]),),
            )
            assert not db.execute("SELECT 1 FROM yy_temporal_media").fetchone()
        await plugin.terminate()

    asyncio.run(run())


def test_audio_pts_preserve_delayed_track_and_internal_gap(tmp_path):
    ffmpeg, ffprobe = shutil.which("ffmpeg"), shutil.which("ffprobe")
    if not ffmpeg or not ffprobe:
        pytest.skip("Test requires ffmpeg and ffprobe on PATH")
    media = tmp_path / "gap.mkv"
    subprocess.run(
        (
            ffmpeg,
            "-v",
            "error",
            "-y",
            "-f",
            "lavfi",
            "-i",
            "color=black:s=16x16:r=4:d=4",
            "-f",
            "lavfi",
            "-i",
            "sine=frequency=660:duration=4",
            "-af",
            r"aselect=not(between(t\,0\,1)+between(t\,1.5\,2))",
            "-c:v",
            "mpeg4",
            "-c:a",
            "pcm_s16le",
            str(media),
        ),
        capture_output=True,
        check=True,
    )
    decoder = FFmpeg(ffmpeg, ffprobe)
    origin, _, tracks = decoder.probe(media)
    audio = tracks["audio"][0]
    assert decoder.wav(media, audio, origin, 1.65, 1.9) is None
    data, window = decoder.wav(media, audio, origin, 0, 3)
    assert 1 <= window[0] < 1.05 and window[1] == pytest.approx(3, abs=0.002)
    with wave.open(BytesIO(data), "rb") as input_audio:
        samples = input_audio.readframes(input_audio.getnframes())
    shared_gap = round((1.65 - window[0]) * 16000) * 2
    assert not any(samples[shared_gap : shared_gap + 5000])
    assert any(samples[-5000:])
