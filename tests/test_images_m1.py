"""Offline native QQ and N2 image acquisition, wire format and evidence lifecycle."""

import asyncio
import base64
import json
import sys
from contextlib import asynccontextmanager
from io import BytesIO
from pathlib import Path
from types import SimpleNamespace

import pytest
from PIL import Image

from astrbot_plugin_yingying_core.assembly_plugin import assemble_plugin_mvp0
from astrbot_plugin_yingying_core.memory.evidence import Evidence
from astrbot_plugin_yingying_core.store import StoreError
from test_f1_accounts import CLIENT, onebot
from test_f2_memory_tool import scripted_http
from test_l1_l2_life import add_candidate, decision
from test_lifecycle import plugin_class
from test_m3x_qq_native import construct, drain, event
from test_n1_n2_exploration import Web, _web_ready, reply, tool


def assistant(content):
    return {"role": "assistant", "content": content}


def inspect(image_id, question="查看右上细节", crop=None):
    proposal = tool("inspect_image", "image_id", image_id, "visual-detail")
    arguments = {"image_id": image_id, "question": question}
    if crop is not None:
        arguments["crop"] = crop
    proposal["tool_calls"][0]["function"]["arguments"] = json.dumps(arguments)
    return proposal


def image_fixture(path, monkeypatch):
    left, right = (193, 30, 42), (26, 48, 225)
    image = Image.new("RGB", (10, 6), left)
    image.paste(right, (5, 0, 10, 6))
    image.save(path)
    component = type("Image", (), {"file": str(path), "url": None})()

    class LocalResolver:
        def __init__(self, ref, *, media_type):
            assert media_type == "image"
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
    return component, left, right


async def setup(
    tmp_path, monkeypatch, *, vision=True, memory=False, profile_extra=None, host_config=None
):
    runtime, _, _, _, official = construct(
        tmp_path, monkeypatch, m4_groups=("group-456",), unlimited=True
    )
    await runtime.close()
    profile_path = tmp_path / "profile.json"
    data = json.loads(profile_path.read_text(encoding="utf-8"))
    data["memory_enabled"] = memory
    data["memory_maintenance_limit"] = 10000 if memory else 0
    data["additional_qq_accounts"] = [
        {
            "platform_instance": "napcat",
            "self_account": "bot-2",
            "groups": ["group-456"],
            "m4_groups": ["group-456"],
        }
    ]
    if vision:
        connection = json.loads((tmp_path / "connection").read_text(encoding="utf-8"))
        connection.update(provider_id="vision-provider", model="vision-fixture")
        vision_path = tmp_path / "vision"
        vision_path.write_text(json.dumps(connection), encoding="utf-8")
        data["vision"] = {
            "provider_id": "vision-provider",
            "model": "vision-fixture",
            "connection_path": str(vision_path),
        }
    if profile_extra:
        data.update(profile_extra)
    profile_path.write_text(json.dumps(data), encoding="utf-8")
    platform = type(
        "AiocqhttpAdapter",
        (),
        {
            "__module__": "astrbot.core.platform.sources.aiocqhttp.aiocqhttp_platform_adapter",
            "get_client": lambda s: CLIENT,
            "meta": lambda s: SimpleNamespace(id="napcat"),
        },
    )()
    context = SimpleNamespace(
        get_platform_inst=lambda name: {"official": official, "napcat": platform}.get(
            name
        ),
        send_message=lambda *args: pytest.fail("A silent observation must not send"),
        get_config=lambda: host_config or {},
    )
    runtime, binding, deletions, probe = assemble_plugin_mvp0(context, profile_path)
    runtime.transport.chain_factory = lambda text: text
    plugin = plugin_class()(context, {"enabled": True})
    plugin.bind_runtime(
        runtime, binding, deletion_manifest=deletions, legacy_writer_probe=probe
    )
    await plugin.initialize()
    runtime.background.cancel()
    await asyncio.gather(runtime.background, return_exceptions=True)
    return runtime, plugin


def wire_image(payload):
    assert payload["model"] == "vision-fixture"
    parts = payload["messages"][0]["content"]
    assert [part["type"] for part in parts] == ["text", "image_url"]
    encoded = parts[1]["image_url"]["url"]
    assert encoded.startswith("data:image/png;base64,")
    decoded = base64.b64decode(encoded.split(",", 1)[1], validate=True)
    return decoded, Image.open(BytesIO(decoded)).convert("RGB")


def test_qq_picture_only_ordered_cropping_retention_and_deletion(tmp_path, monkeypatch):
    async def run():
        first, left, right = image_fixture(tmp_path / "split.png", monkeypatch)
        second = type(first)()
        second.file = str(tmp_path / "second.png")
        Image.new("RGB", (4, 5), right).save(second.file)
        runtime, plugin = await setup(tmp_path, monkeypatch)
        sends = []
        native = event("pure", sends, private=True)
        native.get_messages = lambda: [first]
        native.get_message_str = lambda: ""
        native.stop_event = lambda: setattr(native, "stopped", True)
        initial = scripted_http(
            monkeypatch, [assistant("placeholder"), assistant("红蓝图案"), assistant("看到了")]
        )
        await plugin.ingress_event(native)
        assert native.stopped
        pure_img_id = runtime.repository.connection.execute(
            "SELECT i.id FROM yy_images i JOIN yy_evidence e ON e.id=i.evidence_id WHERE e.external_id='pure'"
        ).fetchone()[0]
        from astrbot_plugin_yingying_core.images import OVERVIEW

        initial[:] = []
        initial = scripted_http(
            monkeypatch,
            [
                inspect(pure_img_id, question=OVERVIEW),
                assistant("红蓝图案"),
                assistant("看到了"),
            ],
        )
        await drain(runtime)
        assert (await runtime.send_next())["state"] == "submitted"
        assert initial[0]["tools"][0]["function"]["name"] == "inspect_image"
        original, image = wire_image(initial[1])
        assert (
            original == Path(first.file).read_bytes() and image.getpixel((1, 1)) == left
        )
        assert "红蓝图案" in json.dumps(initial[2], ensure_ascii=False)
        db = runtime.repository.connection
        row = db.execute(
            "SELECT * FROM yy_evidence WHERE external_id='pure'"
        ).fetchone()
        assert runtime.payloads.read(row["payload_ref"], scope=row["scope"]) == ""
        assert db.execute(
            "SELECT provider_id,model_requested,usage_json FROM yy_model_calls WHERE profile='m1-vision-v1'"
        ).fetchone()[:2] == ("vision-provider", "vision-fixture")
        assert (
            json.loads(
                db.execute(
                    "SELECT usage_json FROM yy_model_calls WHERE profile='m1-vision-v1'"
                ).fetchone()[0]
            )["total_tokens"]
            == 25
        )

        mixed = onebot("mixed", sends, text="对比这两张图", actor="author-napcat")
        plain, at = mixed.get_messages()
        mixed.get_messages = lambda: [at, first, plain, second]
        await plugin.ingress_event(mixed)
        assert mixed.stopped
        first_row, second_row = db.execute(
            "SELECT i.id,i.position,e.id,e.scope,e.revision FROM yy_images i "
            "JOIN yy_evidence e ON e.id=i.evidence_id WHERE e.external_id='mixed' ORDER BY i.position"
        ).fetchall()
        photos = scripted_http(
            monkeypatch,
            [
                inspect(first_row[0], question=OVERVIEW),
                assistant("第一张有两种颜色"),
                inspect(second_row[0], question=OVERVIEW),
                assistant("第二张全蓝"),
                assistant("看到不同了"),
            ],
        )
        await drain(runtime)
        assert (await runtime.send_next())["state"] == "submitted"
        assert wire_image(photos[1])[1].size == (10, 6)
        assert wire_image(photos[3])[1].size == (4, 5)
        note = json.dumps(photos[4], ensure_ascii=False)
        assert note.index("第一张有两种颜色") < note.index("第二张全蓝")
        assert (
            "author-napcat" in note
            and "对比这两张图" in note
            and "红蓝图案" not in note
        )
        assert (first_row[1], second_row[1]) == (1, 3)

        # Move the quoted photo beyond the normal eight-message listing.
        for index in range(8):
            await plugin.ingress_event(onebot(f"intervening-{index}", sends))
        db.execute("UPDATE yy_jobs SET state='cancelled' WHERE state='pending'")
        quote = type("Reply", (), {"id": "mixed", "sender_id": "author-napcat"})()
        follow = onebot("follow", sends, text="原图右上是什么？")
        parts = follow.get_messages()
        follow.get_messages = lambda: [quote, *parts]
        calls = scripted_http(
            monkeypatch,
            [
                inspect(first_row[0], crop=[500, 0, 1000, 500]),
                assistant("右上是纯蓝块"),
                assistant("右上看清了"),
            ],
        )
        await plugin.ingress_event(follow)
        await drain(runtime)
        assert calls[0]["tools"][0]["function"]["name"] == "inspect_image"
        cropped = wire_image(calls[1])[1]
        assert cropped.size == (5, 3) and cropped.getpixel((0, 0)) == right
        assert calls[2]["messages"][-1]["role"] == "tool"
        assert "右上是纯蓝块" in calls[2]["messages"][-1]["content"]
        assert not db.execute(
            "SELECT 1 FROM yy_run_requests WHERE request_json LIKE '%data:image/%'"
        ).fetchone()
        assert db.execute(
            "SELECT 1 FROM yy_projections WHERE input_watermark=? AND text LIKE '%右上是纯蓝块%'",
            (first_row[2],),
        ).fetchone()
        await Evidence(runtime.repository, runtime.clock).tombstone_roots(
            command_id="delete-qq-photo",
            scope=first_row[3],
            roots=((first_row[2], first_row[4]),),
        )
        assert not db.execute(
            "SELECT 1 FROM yy_images WHERE id=?", (first_row[0],)
        ).fetchone()
        assert await runtime.send_next() is None
        assert db.execute(
            "SELECT status,text FROM yy_projections WHERE input_watermark=?",
            (first_row[2],),
        ).fetchone()[:] == ("redacted", "")
        after = onebot("after-delete", sends, text="再看看")
        parts = after.get_messages()
        after.get_messages = lambda: [quote, *parts]
        after_calls = scripted_http(monkeypatch, [assistant("原图已不可用")])
        await plugin.ingress_event(after)
        await drain(runtime)
        assert len(after_calls) == 1 and "tools" not in after_calls[0]
        assert "右上是纯蓝块" not in json.dumps(after_calls[0], ensure_ascii=False)
        await plugin.terminate()

    asyncio.run(run())


def test_missing_picture_retains_text_and_coalesced_photo_can_remain_silent(
    tmp_path, monkeypatch
):
    async def run():
        component, _, _ = image_fixture(tmp_path / "valid.png", monkeypatch)
        runtime, plugin = await setup(
            tmp_path,
            monkeypatch,
            profile_extra={"m4_batch_enabled": True, "m4_batch_window_ms": 250},
        )
        silent = assistant(json.dumps({"speak": False, "text": "", "desire": None}))
        invalid = event("missing", [], private=True)
        invalid.get_message_str = lambda: "附件打不开时仍要读到这句话"
        invalid.stop_event = lambda: setattr(invalid, "stopped", True)
        missing = type(component)()
        missing.file = str(tmp_path / "missing.png")
        parts = invalid.get_messages()
        invalid.get_messages = lambda: [*parts, missing]
        failure = scripted_http(monkeypatch, [assistant("我读到了文字")])
        await plugin.ingress_event(invalid)
        assert invalid.stopped
        await drain(runtime)
        assert len(failure) == 1
        failed_packet = json.dumps(failure[0], ensure_ascii=False)
        assert (
            "image_unavailable" in failed_packet and "仍要读到这句话" in failed_packet
        )
        assert (await runtime.send_next())["state"] == "submitted"

        photo = onebot("ambient-photo", [], text="", directed=False)
        photo.get_messages = lambda: [component]
        next_text = onebot("ambient-text", [], text="你们继续", directed=False)
        chatter = scripted_http(monkeypatch, [silent])
        await plugin.ingress_event(photo)
        await plugin.ingress_event(next_text)
        assert photo.stopped and next_text.stopped
        await drain(runtime)
        assert len(chatter) == 1, [
            tuple(row)
            for row in runtime.repository.connection.execute(
                "SELECT kind,scope,state,reason_code FROM yy_jobs"
            )
        ]
        assert (
            runtime.repository.connection.execute(
                "SELECT COUNT(*) FROM yy_model_calls WHERE profile='m1-vision-v1'"
            ).fetchone()[0]
            == 1  # only from initial fixture if any? actually 0 in this test
            if False
            else runtime.repository.connection.execute(
                "SELECT COUNT(*) FROM yy_model_calls WHERE profile='m1-vision-v1'"
            ).fetchone()[0]
            == 0
        )
        assert await runtime.send_next() is None
        assert "unobserved" in json.dumps(chatter[0], ensure_ascii=False)
        await plugin.terminate()

    asyncio.run(run())


def test_web_open_registered_image_uses_same_wire_and_cascades(tmp_path, monkeypatch):
    class IllustratedWeb(Web):
        async def read(self, url):
            return {
                "status": "ok",
                "url": url,
                "read_at": 124,
                "range": "extracted text",
                "content": "一段正文",
                "images": ["https://example.test/image.png"],
            }

    async def run():
        fixture, _, _ = image_fixture(tmp_path / "web.png", monkeypatch)
        runtime, plugin = await setup(tmp_path, monkeypatch, memory=True)
        source, _ = await add_candidate(runtime, plugin)
        runtime.web_reading = IllustratedWeb()
        fetched = []

        async def fetch(url):
            fetched.append(url)
            return Path(fixture.file).read_bytes()

        monkeypatch.setattr("astrbot_plugin_yingying_core.life.fetch_web_image", fetch)
        calls = scripted_http(
            monkeypatch,
            [
                reply("边关史料的配图是什么？"),
                _web_ready(),
                tool("web_search", "query", "边关贸易", "s1"),
                tool("web_open", "url", "https://example.test/a", "r1"),
                assistant("placeholder"),
                assistant("红蓝相邻"),
                assistant("配图是两块颜色"),
                decision("later"),
            ],
        )
        # Derive the model's tool argument from the actual registered tool response.
        from astrbot_plugin_yingying_core.adapters import plugin_http

        post = plugin_http.aiohttp.ClientSession.post

        def propose(self, endpoint, **kwargs):
            if len(calls) == 4:
                data = json.loads(kwargs["json"]["messages"][-1]["content"])
                result = post(self, endpoint, **kwargs)
                result.message = inspect(data["image_references"][0]["image_id"])
                return result
            return post(self, endpoint, **kwargs)

        monkeypatch.setattr(plugin_http.aiohttp.ClientSession, "post", propose)
        assert runtime.life.schedule_exploration()
        assert (
            await runtime.life.run_next()
            and await runtime.life.run_next()
            and await runtime.life.run_next()
        )
        assert fetched == ["https://example.test/image.png"]
        assert wire_image(calls[5])[0] == Path(fixture.file).read_bytes()
        db = runtime.repository.connection
        image = db.execute("SELECT * FROM yy_images").fetchone()
        origin = json.loads(image["origin_json"])
        assert (
            origin["page_url"] == "https://example.test/a" and origin["title"] == "史料"
        )
        assert "红蓝相邻" in image["observations_json"]
        projection = db.execute(
            "SELECT id,text FROM yy_projections WHERE input_watermark=?",
            (image["evidence_id"],),
        ).fetchone()
        assert (
            "红蓝相邻" in projection["text"] and "配图是两块颜色" in projection["text"]
        )
        await Evidence(runtime.repository, runtime.clock).tombstone_roots(
            command_id="delete-web-source",
            scope=source["scope"],
            roots=((source["id"], source["revision"]),),
        )
        assert not db.execute("SELECT 1 FROM yy_images").fetchone()
        assert (
            db.execute(
                "SELECT status FROM yy_projections WHERE id=?", (projection["id"],)
            ).fetchone()[0]
            == "redacted"
        )
        await plugin.terminate()

    asyncio.run(run())


def test_inflight_source_deletion_discards_visual_derivative(tmp_path, monkeypatch):
    async def run():
        component, _, _ = image_fixture(tmp_path / "race.png", monkeypatch)
        runtime, plugin = await setup(tmp_path, monkeypatch)
        native = event("race", [], private=True)
        native.get_messages = lambda: [component]
        native.get_message_str = lambda: ""
        await plugin.ingress_event(native)
        db = runtime.repository.connection
        race_img_id = db.execute(
            "SELECT i.id FROM yy_images i JOIN yy_evidence e ON e.id=i.evidence_id WHERE e.external_id='race'"
        ).fetchone()[0]
        source = db.execute(
            "SELECT * FROM yy_evidence WHERE external_id='race'"
        ).fetchone()

        async def delete_during_response(number):
            if number == 2:
                await runtime.evidence.tombstone_roots(
                    command_id="delete-in-flight",
                    scope=source["scope"],
                    roots=((source["id"], source["revision"]),),
                )

        from astrbot_plugin_yingying_core.images import OVERVIEW

        calls = scripted_http(
            monkeypatch,
            [inspect(race_img_id, question=OVERVIEW), assistant("不得返回已删除观察")],
            before_response=delete_during_response,
        )
        with pytest.raises(StoreError):
            await drain(runtime)
        assert len(calls) == 2 and not db.execute("SELECT 1 FROM yy_images").fetchone()
        assert not db.execute("SELECT 1 FROM yy_projections").fetchone()
        assert not db.execute(
            "SELECT result_json FROM yy_model_calls WHERE result_json IS NOT NULL"
        ).fetchone()
        assert await runtime.send_next() is None
        await plugin.terminate()

    asyncio.run(run())


def test_unconfigured_vision_still_admits_text_and_marks_image_unavailable(
    tmp_path, monkeypatch
):
    async def run():
        component, _, _ = image_fixture(tmp_path / "no-vision.png", monkeypatch)
        runtime, plugin = await setup(tmp_path, monkeypatch, vision=False)
        native = event("no-vision", [], private=True)
        parts = native.get_messages()
        native.get_messages = lambda: [*parts, component]
        native.get_message_str = lambda: "先看随图的这句话"
        calls = scripted_http(monkeypatch, [assistant("看到了文字")])
        await plugin.ingress_event(native)
        await drain(runtime)
        assert len(calls) == 1 and "tools" not in calls[0]
        text = json.dumps(calls[0], ensure_ascii=False)
        assert "先看随图的这句话" in text and "vision_unavailable" in text
        assert (await runtime.send_next())["state"] == "submitted"
        await plugin.terminate()

    asyncio.run(run())


def test_older_failed_overview_does_not_retry_during_ordinary_text(
    tmp_path, monkeypatch
):
    from astrbot_plugin_yingying_core.adapters import plugin_http

    async def run():
        component, _, _ = image_fixture(tmp_path / "failed-overview.png", monkeypatch)
        runtime, plugin = await setup(tmp_path, monkeypatch)
        native = event("failed-overview", [], private=True)
        parts = native.get_messages()
        native.get_messages = lambda: [*parts, component]
        native.get_message_str = lambda: "随图发送的文字"
        await plugin.ingress_event(native)
        failed_img_id = runtime.repository.connection.execute(
            "SELECT i.id FROM yy_images i JOIN yy_evidence e ON e.id=i.evidence_id WHERE e.external_id='failed-overview'"
        ).fetchone()[0]
        from astrbot_plugin_yingying_core.images import OVERVIEW

        calls = scripted_http(
            monkeypatch,
            [
                inspect(failed_img_id, question=OVERVIEW),
                assistant("未返回"),
                assistant("继续聊文字"),
                assistant("还是普通文字"),
            ],
        )
        post = plugin_http.aiohttp.ClientSession.post

        def reject_second(self, endpoint, **kwargs):
            result = post(self, endpoint, **kwargs)
            if len(calls) == 2:
                result.status = 503
            return result

        monkeypatch.setattr(plugin_http.aiohttp.ClientSession, "post", reject_second)
        await drain(runtime)
        assert len(calls) == 3 and await runtime.send_next()
        assert "随图发送的文字" in json.dumps(calls[2], ensure_ascii=False)
        assert "vision_failed" in json.dumps(calls[2], ensure_ascii=False)
        await plugin.ingress_event(event("text-after-failure", [], private=True))
        await drain(runtime)
        assert len(calls) == 4
        assert calls[3]["model"] == "deepseek-flash"
        assert "vision_failed" in json.dumps(calls[3], ensure_ascii=False)
        assert await runtime.send_next()
        await plugin.terminate()

    asyncio.run(run())
