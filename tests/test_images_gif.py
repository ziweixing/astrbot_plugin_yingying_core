"""Offline QQ GIF frames, crop, cached re-observation and conversation context."""

import asyncio
import base64
import json
from io import BytesIO
from pathlib import Path

from PIL import Image, ImageDraw

from astrbot_plugin_yingying_core.images import OVERVIEW, _decode_gif, _image_part
from test_f1_accounts import onebot
from test_f2_memory_tool import scripted_http
from test_images_m1 import assistant, image_fixture, inspect, setup
from test_m3x_qq_native import drain


def gif_component(tmp_path, monkeypatch, size, durations, *, disposal=1):
    path = tmp_path / "qq.gif"
    component, _, _ = image_fixture(tmp_path / "resolver.png", monkeypatch)
    component.file = str(path)
    frames = []
    for index in range(len(durations)):
        frame = Image.new("RGB", (size, size), (30, 40, 90))
        movement = abs(index % 8 - 4)
        left = size // 2 + movement * 6
        top = size // 4 - movement * 3
        ImageDraw.Draw(frame).ellipse(
            (left, top, left + 30, top + 30),
            fill=(160, 40 + index, 180),
        )
        frames.append(frame)
    frames[0].save(
        path,
        save_all=True,
        append_images=frames[1:],
        duration=durations,
        disposal=disposal,
        loop=0,
    )
    return component, frames


def wire_frames(payload):
    assert payload["model"] == "vision-fixture"
    content = payload["messages"][0]["content"]
    assert [part["type"] for part in content[1:]] == ["text", "image_url"] * (
        len(content) // 2
    )
    frames = []
    for label, image in zip(content[1::2], content[2::2]):
        url = image["image_url"]["url"]
        assert url.startswith("data:image/png;base64,")
        with Image.open(BytesIO(base64.b64decode(url.split(",", 1)[1]))) as opened:
            frames.append((label["text"], opened.convert("RGB")))
    return content[0]["text"], frames


def image_entry(payload, message_id):
    (entry,) = (
        item
        for message in payload["messages"]
        if isinstance(message.get("content"), str)
        and message["content"].startswith("以下是按原消息位置排列的图片资料")
        for item in json.loads(message["content"].split("\n", 1)[1])
        if item["message_id"] == message_id
    )
    return entry


def assert_frames(wire, overview, originals, durations, *, crop=None):
    indexes = [frame["frame"] - 1 for frame in overview["frames"]]
    assert indexes == sorted(set(indexes))
    assert len(wire) == len(indexes)
    for (label, image), index, meta in zip(wire, indexes, overview["frames"]):
        start = sum(durations[:index])
        delay = durations[index]
        assert meta == {"frame": index + 1, "time_ms": start, "duration_ms": delay}
        assert label == f"第 {index + 1} 帧，起始 {start} 毫秒，持续 {delay} 毫秒"
        reference = originals[index] if crop is None else originals[index].crop(crop)
        assert image.size == reference.size and image.tobytes() == reference.tobytes()
    return indexes


def test_long_qq_gif_resamples_old_cache_and_crops_every_sample(tmp_path, monkeypatch):
    async def run():
        durations = [60] * 48 + [70] * 98
        component, frames = gif_component(tmp_path, monkeypatch, 240, durations)
        runtime, plugin = await setup(tmp_path, monkeypatch)
        native = onebot("long-gif", [], text="看这个挥球动作")
        parts = native.get_messages()
        native.get_messages = lambda: [*parts, component]
        await plugin.ingress_event(native)
        db = runtime.repository.connection
        original = Path(component.file).read_bytes()
        image_id, stored = db.execute("SELECT id,original FROM yy_images").fetchone()
        assert stored == original
        legacy = {
            json.dumps([question, crop], ensure_ascii=False): {
                "status": "observed",
                "observation": "旧的首帧说明",
                "question": question,
                "crop": crop,
            }
            for question, crop in ((OVERVIEW, None), ("旧的局部", [0, 0, 500, 500]))
        }
        db.execute("UPDATE yy_images SET observations_json=?", (json.dumps(legacy),))
        calls = scripted_http(
            monkeypatch,
            [
                inspect(image_id, OVERVIEW),
                assistant("主体挥动物体，像逗趣，身份未知"),
                inspect(image_id, "右上怎么动", [500, 0, 1000, 500]),
                assistant("局部物体来回移动"),
                assistant("看清挥动方向了"),
            ],
        )
        await drain(runtime)
        assert len(calls) == 5
        prompt, wire = wire_frames(calls[1])
        assert all(
            term in prompt
            for term in ("动作及变化", "情绪或聊天用途", "身份及判断把握", "身份未知")
        )
        clue = image_entry(calls[0], "long-gif")
        assert clue["overview"]["status"] == "unobserved"
        assert clue["metadata"]["frame_count"] == 146
        overview = json.loads(calls[2]["messages"][-1]["content"])
        assert overview["media_type"] == "gif"
        assert (overview["frame_count"], overview["duration_ms"], overview["coverage"]) == (
            146, 9740, "sampled_frames"
        )
        indexes = assert_frames(wire, overview, frames, durations)
        assert len(indexes) == 9 and indexes[0] == 0 and indexes[-1] == 145
        assert any(0 < frame["time_ms"] < 500 for frame in overview["frames"])
        assert any(3000 < frame["time_ms"] < 8000 for frame in overview["frames"])
        assert "旧的首帧说明" not in json.dumps(calls[2], ensure_ascii=False)
        _, cropped = wire_frames(calls[3])
        result = json.loads(calls[4]["messages"][-1]["content"])
        assert result["crop"] == [500, 0, 1000, 500]
        assert (
            assert_frames(cropped, result, frames, durations, crop=(120, 0, 240, 120))
            == indexes
        )
        raw = db.execute("SELECT original,observations_json FROM yy_images").fetchone()
        assert raw[0] == original and "旧的首帧说明" not in raw[1]
        assert db.execute(
            "SELECT COUNT(*) FROM yy_model_calls WHERE profile='m1-vision-v1'"
        ).fetchone()[0] == 2
        followup = scripted_http(monkeypatch, [assistant("动作确实重复了")])
        await plugin.ingress_event(onebot("after-gif", [], text="它又做了一次吧"))
        await drain(runtime)
        assert len(followup) == 1
        remembered = image_entry(followup[0], "long-gif")
        assert remembered["overview"]["observation"] == overview["observation"]
        assert remembered["overview"]["frames"] == overview["frames"]
        assert [{"image_id": image_id, **detail} for detail in remembered["details"]] == [
            result
        ]
        await plugin.terminate()

    asyncio.run(run())


def test_short_qq_gif_preserves_all_frames_and_same_author_previous_line(tmp_path, monkeypatch):
    async def run():
        durations = [50] * 9
        component, frames = gif_component(tmp_path, monkeypatch, 300, durations, disposal=2)
        runtime, plugin = await setup(
            tmp_path,
            monkeypatch,
            profile_extra={
                "token_limits_disabled": False,
                "daily_limit": 50_000,
                "m4_batch_enabled": True,
                "m4_batch_window_ms": 250,
            },
        )
        previous = onebot(
            "birthday", [], text="今天才是真生日", actor="sender", directed=False
        )
        neighbor = onebot(
            "neighbor", [], text="我在聊另一件事", actor="other", directed=False
        )
        native = onebot("short-gif", [], text="", actor="sender", directed=False)
        native.get_messages = lambda: [component]
        for event in (previous, neighbor, native):
            await plugin.ingress_event(event)
        short_img_id = runtime.repository.connection.execute(
            "SELECT i.id FROM yy_images i JOIN yy_evidence e ON e.id=i.evidence_id WHERE e.external_id='short-gif'"
        ).fetchone()[0]
        calls = scripted_http(
            monkeypatch,
            [
                inspect(short_img_id, OVERVIEW),
                assistant("紫色主体上蹦下压，可能是兴奋或庆祝，身份未知"),
                assistant(json.dumps({"speak": False, "text": "", "desire": None})),
            ],
        )
        await drain(runtime)
        assert len(calls) == 3
        vision_prompt, wire = wire_frames(calls[1])
        assert "真生日" not in vision_prompt
        conversation = json.dumps(calls[0], ensure_ascii=False)
        assert "相邻对话" in conversation and "不猜是自己或群友" in conversation
        entry = image_entry(calls[0], "short-gif")
        assert entry["metadata"]["frame_count"] == 9
        assert entry["overview"]["status"] == "unobserved"
        overview = json.loads(calls[2]["messages"][-1]["content"])
        assert (overview["frame_count"], overview["duration_ms"], overview["coverage"]) == (
            9, 450, "all_frames"
        )
        assert assert_frames(wire, overview, frames, durations) == list(range(9))
        assert entry["author_id"] == "sender"
        assert "生日" in json.dumps(entry["previous_author_message"], ensure_ascii=False)
        assert "另一件事" not in json.dumps(entry["previous_author_message"], ensure_ascii=False)
        assert "另一件事" in json.dumps(entry["adjacent_message"], ensure_ascii=False)
        assert "身份未知" in overview["observation"]
        birthday = runtime.repository.connection.execute(
            "SELECT id,revision FROM yy_evidence WHERE external_id='birthday'"
        ).fetchone()
        packet = runtime.repository.connection.execute(
            "SELECT request_json FROM yy_run_requests "
            "WHERE request_json LIKE '%previous_author_message%'"
        ).fetchone()
        refs = json.loads(packet[0])["packet"]["evidence_refs"]
        assert {"id": birthday[0], "revision": birthday[1]} in refs
        assert await runtime.send_next() is None
        await plugin.terminate()

    asyncio.run(run())


def test_single_frame_gif_keeps_static_crop_contract():
    stream = BytesIO()
    Image.new("RGB", (19, 17), (30, 40, 90)).save(stream, format="GIF")
    crop = [500, 0, 1000, 500]
    parts, metadata = _decode_gif(stream.getvalue(), crop)
    assert metadata == {} and parts == [_image_part(stream.getvalue(), crop)]
    url = parts[0]["image_url"]["url"]
    with Image.open(BytesIO(base64.b64decode(url.split(",", 1)[1]))) as image:
        assert image.size == (10, 9) and image.getpixel((0, 0)) == (30, 40, 90, 255)


def test_gif_without_encoded_delay_samples_across_frame_order(tmp_path, monkeypatch):
    component, _ = gif_component(tmp_path, monkeypatch, 120, [0] * 17)
    parts, metadata = _decode_gif(Path(component.file).read_bytes(), None)
    assert len(parts) == 9 and metadata["duration_ms"] == 0
    assert [frame["frame"] for frame in metadata["frames"]] == list(range(1, 18, 2))
    assert all(frame["time_ms"] == 0 for frame in metadata["frames"])
