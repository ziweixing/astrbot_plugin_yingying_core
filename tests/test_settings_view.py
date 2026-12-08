"""Exercise the AstrBot settings handlers using only temporary profiles."""

import asyncio
import json
from html.parser import HTMLParser
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from astrbot_plugin_yingying_core.assembly_plugin import assemble_plugin_mvp0
from astrbot_plugin_yingying_core.contracts import ContextPacket, ModelRequest
from astrbot_plugin_yingying_core.model_gateway import EXPRESSION_PROFILE
from astrbot_plugin_yingying_core.mvp0 import MVP0Profile
from astrbot_plugin_yingying_core.scene_prompts import SCENE_KEYS
from astrbot_plugin_yingying_core.settings_view import FIELDS
from astrbot_plugin_yingying_core.store import StoreError
from test_lifecycle import plugin_class
from test_m2_plugin_memory import profile
from test_m3x_qq_native import construct, drain, event, ready, receive
from test_plugin_mvp0 import fake_http

ROUTE = "/astrbot_plugin_yingying_core/settings"


def setup_view(path, **config):
    handlers = {}
    context = SimpleNamespace(
        register_web_api=lambda route, handler, methods, _: handlers.update(
            {(route, methods[0]): handler}
        ),
        get_platform_inst=lambda _: object(),
        get_config=lambda: {
            "provider_settings": {
                "web_search": True,
                "websearch_provider": "tavily",
                "websearch_tavily_key": ["protected-tavily-key"],
            },
            "provider": [
                {
                    "provider_source_id": "provider",
                    "model": "host-suggested-model",
                    "api_key": "protected-host-key",
                }
            ],
        },
    )
    core = plugin_class()(context, {"mvp0_profile_path": str(path), **config})
    load = handlers[(ROUTE, "GET")]
    activity_route = ROUTE.removesuffix("settings") + "activity"
    assert (activity_route, "GET") in handlers
    assert (activity_route, "POST") not in handlers
    return core, lambda: asyncio.run(load())["data"], load.__self__.update


def test_settings_update_keeps_live_profile_and_reassembles_from_disk(
    tmp_path, monkeypatch
):
    active, _, _, _, platform = construct(tmp_path, monkeypatch)
    path = tmp_path / "profile.json"
    before = json.loads(path.read_bytes())
    core, load, save = setup_view(path, enabled=True)
    core.context.get_platform_inst = lambda _: platform
    # The database used for the read-only status query is the fixture runtime's.
    active.state = "ready"
    core.runtime = active
    snapshot = load()
    assert snapshot["state"] == "ready"
    assert snapshot["qq"][0]["registered"] and snapshot["qq"][0]["loaded"]
    assert snapshot["tavily"] == {
        "enabled": True,
        "selected": True,
        "configured": True,
        "loaded": False,
    }
    source = snapshot["models"]["text"]["source"]
    assert snapshot["sources"][0]["models"] == [
        "deepseek-flash",
        "host-suggested-model",
    ]
    public = json.dumps(snapshot)
    for secret in (
        "fixture-key",
        "fixture.example",
        "protected-tavily-key",
        "protected-host-key",
        "connection_path",
    ):
        assert secret not in public
    result = save(
        {
            "revision": snapshot["revision"],
            "models": {"text": {"source": source, "model": "manual-model-id"}},
            "m4_enabled": True,
            "m4_groups": ["group-456"],
        }
    )
    assert result["status"] == "success"
    saved = load()
    assert saved["revision"] != snapshot["revision"]
    assert saved["models"]["text"]["model"] == "manual-model-id"
    assert saved["loaded_models"]["text"]["model"] == "deepseek-flash"
    assert saved["pending"]
    assert json.loads(path.read_bytes()) == {
        **before,
        "model": "manual-model-id",
        "m4_enabled": True,
        "m4_groups": ["group-456"],
    }
    active.repository.close()
    reloaded, *_ = assemble_plugin_mvp0(core.context, path)
    try:
        reloaded.state = "ready"
        core.runtime = reloaded
        applied = load()
        assert applied["loaded_models"]["text"]["model"] == "manual-model-id"
        assert applied["loaded_settings"]["m4_groups"] == ("group-456",)
        assert applied["tavily"]["loaded"]
        assert not applied["pending"]
    finally:
        reloaded.repository.close()


def test_astrbot_model_selection_applies_to_a_real_runtime_turn(tmp_path, monkeypatch):
    async def run():
        active, _, _, _, platform = construct(tmp_path, monkeypatch)
        path = tmp_path / "profile.json"
        core, _, save = setup_view(path, enabled=True)
        core.context.get_platform_inst = lambda _: platform
        source = {
            "id": "source",
            "type": "openai_chat_completion",
            "api_base": "https://fixture.example/v1/",
            "key": ["${YINGYING_TEST_HOST_KEY}"],
            "timeout": 10,
        }
        monkeypatch.setenv("YINGYING_TEST_HOST_KEY", "fixture-key")
        chat = {"id": "source/chat", "model": "host-chat", "enable": True}
        vision = {
            "id": "source/vision", "model": "host-vision", "enable": True,
            "modalities": ["text", "image"],
        }
        models = [chat, vision, {"id": "disabled", "model": "hidden", "enable": False}]
        core.context.get_config = lambda: {
            "provider_sources": [source],
            "provider": [{"provider_source_id": "source", **model} for model in models],
        }
        view = save.__self__
        core.runtime = active
        active.state = "ready"
        initial = (await view.load())["data"]
        by_provider = {
            item["provider"]: (identity, item)
            for identity, item in initial["astrbot_models"].items()
        }
        assert set(by_provider) == {"source/chat", "source/vision"}
        assert by_provider["source/chat"][1]["roles"] == ("text",)
        assert by_provider["source/vision"][1]["roles"] == ("text", "vision")
        assert "fixture-key" not in json.dumps(initial)
        assert "fixture.example" not in json.dumps(initial)
        chat_choice = {"source": by_provider["source/chat"][0], "model": chat["model"]}
        vision_choice = {
            "source": by_provider["source/vision"][0], "model": vision["model"],
        }
        revision = initial["revision"]
        before = path.read_bytes()
        for patch in (
            {"asr": chat_choice},
            {"text": {**chat_choice, "model": "forged"}},
        ):
            assert save({"revision": revision, "models": patch})["message"].startswith(
                "ASTRBOT_MODEL_UNAVAILABLE"
            )
            assert path.read_bytes() == before
        saved = save({"revision": revision, "models": {"text": chat_choice, "vision": vision_choice}})
        assert saved["status"] == "success"
        assert saved["data"]["pending"]
        assert saved["data"]["loaded_models"]["text"]["model"] == "deepseek-flash"
        document = json.loads(path.read_bytes())
        assert document["use_astrbot"] and document["connection_path"] is None
        assert document["provider_id"] == "source/chat"
        assert document["vision"]["provider_id"] == "source/vision"
        assert "fixture-key" not in json.dumps(document)
        active.repository.close()
        core.runtime = None
        saved_only = (await view.load())["data"]
        old_text = initial["models"]["text"]
        assert saved_only["legacy_models"]["text"] == {
            "source": old_text["source"], "model": old_text["model"],
        }
        assert saved_only["sources"] == initial["sources"]

        runtime, binding, deletions, _ = assemble_plugin_mvp0(core.context, path)
        runtime.transport.chain_factory = lambda text: text
        await ready(runtime, binding, deletions)
        try:
            core.runtime = runtime
            applied = (await view.load())["data"]
            assert not applied["pending"]
            assert applied["loaded_models"]["vision"]["model"] == "host-vision"
            calls = fake_http(monkeypatch)
            await receive(runtime, binding, event("using-astrbot-model", []))
            await drain(runtime)
            assert [call["model"] for call in calls] == ["host-chat"]
            assert (await runtime.send_next())["state"] == "submitted"
            chat["enable"] = False
            unavailable = (await view.load())["data"]
            assert unavailable["models"]["text"]["error"] == "ASTRBOT_MODEL_UNAVAILABLE"
            rejected = save({"revision": unavailable["revision"], "models": {"text": chat_choice}})
            assert rejected["message"] == "ASTRBOT_MODEL_UNAVAILABLE: text"
            reverted = save({
                "revision": unavailable["revision"],
                "models": {"text": unavailable["legacy_models"]["text"]},
            })
            assert reverted["status"] == "success"
            assert reverted["data"]["models"]["text"] == old_text
            assert not MVP0Profile.model_validate_json(path.read_bytes()).use_astrbot
        finally:
            await runtime.close()

    asyncio.run(run())


def test_optional_expression_provider_settings_and_gateway(tmp_path, monkeypatch):
    async def run():
        active, _, _, _, platform = construct(tmp_path, monkeypatch, unlimited=True)
        path = tmp_path / "profile.json"
        document = json.loads(path.read_bytes())
        del document["expression"]
        document["token_limits_disabled"] = False
        path.write_text(json.dumps(document), encoding="utf-8")
        core, _, save = setup_view(path, enabled=True)
        core.context.get_platform_inst = lambda _: platform
        host = {
            "id": "expression-source",
            "model": "fixture-expression",
            "type": "openai_chat_completion",
            "enable": True,
            "api_base": "https://fixture.example/v1",
            "key": ["fixture-key"],
        }
        vision_only = {**host, "id": "vision-only", "modalities": ["image"]}
        core.context.get_config = lambda: {"provider": [host, vision_only]}
        core.runtime = active
        active.state = "ready"
        view = save.__self__
        initial = (await view.load())["data"]
        assert initial["models"]["expression"] is None
        assert initial["loaded_models"]["expression"] is None
        assert active.gateway.adapter.expression_binding is None
        assert MVP0Profile.model_validate_json(path.read_bytes()).expression is None
        choices = {
            item["provider"]: {"source": identity, "model": item["model"]}
            for identity, item in initial["astrbot_models"].items()
        }
        choice = choices[host["id"]]
        local_choice = {**choice, "source": initial["models"]["text"]["source"]}
        revision = initial["revision"]
        before = path.read_bytes()
        for rejected, code in (
            (choices[vision_only["id"]], "ASTRBOT_MODEL_UNAVAILABLE"),
            ({**choice, "model": "different-model"}, "ASTRBOT_MODEL_UNAVAILABLE"),
            (local_choice, "INVALID_MODEL_SELECTION"),
        ):
            response = save({"revision": revision, "models": {"expression": rejected}})
            assert response["message"] == code + ": expression"
            assert path.read_bytes() == before
        saved = save({"revision": revision, "models": {"expression": choice}})
        assert saved["status"] == "success"
        assert saved["data"]["pending"]
        assert saved["data"]["loaded_models"]["expression"] is None
        assert json.loads(path.read_bytes())["expression"] == {
            "provider_id": host["id"],
            "model": host["model"],
        }
        active.repository.close()

        runtime, binding, deletions, _ = assemble_plugin_mvp0(core.context, path)
        await ready(runtime, binding, deletions)
        try:
            core.runtime = runtime
            applied = (await view.load())["data"]
            assert not applied["pending"]
            assert applied["loaded_models"]["expression"] == applied["models"]["expression"]
            adapter = runtime.gateway.adapter
            assert adapter.binding.model == "deepseek-flash"
            assert adapter.expression_binding.provider_id == host["id"]
            gateway = runtime.gateway
            gateway.configure_bucket(period="split-turn", category="task", limit=1000)
            calls = fake_http(monkeypatch)
            packet = ContextPacket(
                scope=runtime.release_profile.owned_scope,
                actor_id="fixture/member",
                persona_version="fixture-v1",
                state_revision=0,
                kb_revision="none",
                messages=({"role": "user", "content": "fixture"},),
                token_estimate=10,
            )
            decision = ModelRequest(
                command_id="decision-request",
                root_task="split-turn",
                purpose="chat",
                profile="m2-chat-v1",
                provider_id=adapter.binding.provider_id,
                model=adapter.binding.model,
                packet=packet,
                output_cap=40,
                deadline=runtime.clock() + 60000,
            )
            expression = decision.model_copy(
                update={
                    "command_id": "expression-request",
                    "profile": EXPRESSION_PROFILE,
                    "provider_id": host["id"],
                    "model": host["model"],
                }
            )
            remaining = gateway.remaining_http_attempts()
            await gateway.invoke(decision)
            tool_packet = packet.model_copy(update={"tools": ({"type": "function"},)})
            media_messages = ({"role": "user", "content": [{"type": "image_url"}]},)
            media_packet = packet.model_copy(update={"messages": media_messages})
            for update in (
                {"command_id": "wrong-provider", "provider_id": decision.provider_id},
                {"command_id": "tool-input", "packet": tool_packet},
                {"command_id": "media-input", "packet": media_packet},
            ):
                with pytest.raises(StoreError, match="MVP0_MODEL_REQUEST_DISABLED"):
                    await gateway.invoke(expression.model_copy(update=update))
            result = await gateway.invoke(expression)
            assert result.content == "hello" and len(result.attempt_ids) == 1
            assert await gateway.invoke(expression) == result
            assert [call["model"] for call in calls] == ["deepseek-flash", host["model"]]
            assert "tools" not in calls[-1]
            assert gateway.remaining_http_attempts() == remaining - 2
            spent = dict(runtime.repository.connection.execute(
                "SELECT category, settled FROM yy_budget_buckets "
                "WHERE category IN ('total', 'purpose:chat') OR period_key='split-turn'"
            ))
            assert spent == {"total": 50, "purpose:chat": 50, "task": 50}

            host["enable"] = False
            unavailable = (await view.load())["data"]
            assert unavailable["models"]["expression"]["error"] == "ASTRBOT_MODEL_UNAVAILABLE"
            with pytest.raises(StoreError, match="ASTRBOT_MODEL_UNAVAILABLE"):
                assemble_plugin_mvp0(core.context, path)
            cleared = save({"revision": unavailable["revision"], "models": {"expression": None}})
            assert cleared["status"] == "success"
            assert cleared["data"]["pending"]
            assert cleared["data"]["models"]["expression"] is None
            assert cleared["data"]["loaded_models"]["expression"]["model"] == host["model"]
        finally:
            await runtime.close()

    asyncio.run(run())


@pytest.mark.parametrize(
    ("patch", "code"),
    [
        ({"revision": "stale"}, "PROFILE_CHANGED"),
        ({"m4_enabled": True}, "M4_GROUPS_REQUIRED"),
        ({"memory_enabled": True}, "M2_MEMORY_BUDGET_REQUIRED"),
        ({"ffmpeg_path": "relative"}, "INVALID_FFMPEG_PATHS"),
        (
            {"models": {"text": {"source": "unknown", "model": "x"}}},
            "INVALID_MODEL_SELECTION",
        ),
        ({"n5_bilibili": {"bvid": "BV0000000000"}}, "INVALID_SETTINGS"),
    ],
)
def test_invalid_patch_preserves_exact_file(tmp_path, patch, code):
    path = tmp_path / "profile.json"
    fixture = profile(tmp_path, version="mvp0-plugin-qq-v1")
    path.write_text(fixture.model_dump_json(), encoding="utf-8")
    _, load, save = setup_view(path)
    before = path.read_bytes()
    timestamp = path.stat().st_mtime_ns
    result = save({"revision": load()["revision"], **patch})
    assert result["status"] == "error"
    assert result["message"].split(": ")[0] == code
    assert path.read_bytes() == before
    assert path.stat().st_mtime_ns == timestamp


def test_failed_startup_keeps_settings_reachable(tmp_path):
    core, load, save = setup_view("relative", enabled=True)
    asyncio.run(core.initialize())
    status = load()
    assert status["state"] == "failed"
    assert status["error"] == "MVP0_PROFILE_REQUIRED"
    activity = asyncio.run(save.__self__.activity())["data"]
    assert activity == {
        "enabled": True, "state": "failed", "error": "MVP0_PROFILE_REQUIRED",
        "activity": None, "issue": None,
    }
    assert status["profile_issue"]["message"] == "PROFILE_REQUIRED"
    path = tmp_path / "profile.json"
    path.write_text(
        profile(tmp_path, version="mvp0-plugin-qq-v1").model_dump_json(),
        encoding="utf-8",
    )
    core.config["mvp0_profile_path"] = str(path)
    assert load()["editable"]


@pytest.mark.parametrize("bvid", ["BV1234567890", None])
def test_save_does_not_schedule_bilibili_or_modify_connection(tmp_path, bvid):
    path = tmp_path / "profile.json"
    fixture = profile(
        tmp_path,
        version="mvp0-plugin-qq-v1",
        memory_enabled=True,
        memory_maintenance_limit=3,
        n5_bilibili={
            "cookie_path": str(tmp_path / "secret-cookie"),
            "expected_uid": "123",
            **({"bvid": bvid} if bvid else {}),
            "read_only": True,
        },
    )
    path.write_text(fixture.model_dump_json(), encoding="utf-8")
    core, load, save = setup_view(path, enabled=True)
    core.startup = None
    core.initialize = Mock(side_effect=AssertionError("save cannot restart core"))
    status = load()
    assert status["bilibili"] == {
        "bvid": bvid,
        "read_only": True,
        "task": None,
    }
    result = save({"revision": status["revision"], "m5_enabled": True})
    assert result["status"] == "success"
    assert result["data"]["pending"]
    assert MVP0Profile.model_validate_json(path.read_bytes()) == fixture.model_copy(
        update={"m5_enabled": True}
    )
    assert sorted(file.name for file in tmp_path.iterdir()) == [path.name]


@pytest.mark.parametrize("peer_profile", [False, True])
def test_settings_save_active_groups_to_the_selected_qq_account(tmp_path, peer_profile):
    path = tmp_path / "profile.json"
    base = profile(tmp_path, version="mvp0-plugin-qq-v1").model_dump(mode="json")
    official = {
        "platform_instance": "official", "self_account": "app-123",
        "groups": ["group-456", "shared"], "m4_groups": ["group-456"],
    }
    napcat = {
        "platform_instance": "napcat", "self_account": "bot-2",
        "groups": ["shared", "group-789"], "m4_groups": ["group-789"],
    }
    if peer_profile:
        base.update(owned_scope=None, accounts=[
            {**official, "adapter": "qq_official"},
            {**napcat, "adapter": "aiocqhttp", "active_send": True},
        ])
    else:
        base.update(
            owned_scope="official/app-123/group/group-456",
            qq_group_allowlist=official["groups"], m4_groups=official["m4_groups"],
            additional_qq_accounts=[napcat],
        )
    base["m4_enabled"] = True
    raw = json.dumps(base).encode()
    path.write_bytes(raw)
    _, load, save = setup_view(path, enabled=True)
    snapshot = load()
    assert [item["m4_groups"] for item in snapshot["accounts"]] == [("group-456",), ("group-789",)]

    selection = {"platform_instance": "napcat", "self_account": "bot-2"}
    rejected = save({
        "revision": snapshot["revision"],
        "qq_m4_groups": [{**selection, "m4_groups": ["group-456"]}],
    })
    assert rejected["status"] == "error"
    assert "M4_ACCOUNT_GROUPS_INVALID" in rejected["message"]
    assert path.read_bytes() == raw

    result = save({
        "revision": snapshot["revision"],
        "qq_m4_groups": [{**selection, "m4_groups": ["shared", "group-789"]}],
    })
    assert result["status"] == "success"
    assert [item["m4_groups"] for item in load()["accounts"]] == [
        ("group-456",), ("shared", "group-789"),
    ]
    expected = json.loads(raw)
    entries = expected["accounts"] if peer_profile else expected["additional_qq_accounts"]
    entries[-1]["m4_groups"] = ["shared", "group-789"]
    assert json.loads(path.read_bytes()) == expected

    cleared = save({
        "revision": result["data"]["revision"],
        "qq_m4_groups": [{"platform_instance": "official", "self_account": "app-123", "m4_groups": []}],
    })
    assert cleared["status"] == "success"
    assert [item["m4_groups"] for item in cleared["data"]["accounts"]] == [(), ("shared", "group-789")]
    if peer_profile:
        entries[0]["m4_groups"] = []
    else:
        expected["m4_groups"] = []
    assert json.loads(path.read_bytes()) == expected


class _IdCollector(HTMLParser):
    def __init__(self):
        super().__init__()
        self.ids = set()

    def handle_starttag(self, tag, attrs):
        for name, value in attrs:
            if name == "id" and value:
                self.ids.add(value)


def test_settings_frontend_assets_cover_all_backend_fields_and_opt_in_save(tmp_path):
    view_dir = Path(__file__).resolve().parents[1] / "views" / "盈盈面板"
    html_text = (view_dir / "index.html").read_text(encoding="utf-8")
    js_text = (view_dir / "settings.js").read_text(encoding="utf-8")

    parser = _IdCollector()
    parser.feed(html_text)
    for field in FIELDS:
        assert field in parser.ids, f"missing HTML control for {field}"
        assert field in js_text, f"missing JS wiring for {field}"
    for scene in SCENE_KEYS:
        scene_id = f"scene_prompts.{scene}"
        assert scene_id in parser.ids, f"missing scene textarea for {scene_id}"
        assert f'data-reset-scene="{scene}"' in html_text

    assert "multi_segment_delivery_enabled" in html_text
    assert "audience_isolation_enabled" in html_text
    assert "默认关闭" in html_text
    for required_symbol in (
        "syncCascade",
        "syncVisibility",
        "scene_prompts_schema",
        "scene_prompts_status",
        "SCENE_KEYS",
    ):
        assert required_symbol in js_text

    # Confirm default legacy profile keeps Batch 4/5/6 flags off and can explicitly opt in via SettingsView.
    path = tmp_path / "profile.json"
    fixture = profile(
        tmp_path,
        version="mvp0-plugin-qq-v1",
        qq_group_allowlist=("group-456",),
        memory_enabled=True,
        memory_maintenance_limit=3,
        m4_enabled=True,
        m4_groups=("group-456",),
        m5_enabled=True,
    )
    path.write_text(fixture.model_dump_json(), encoding="utf-8")
    _, load, save = setup_view(path, enabled=True)
    snap = load()
    assert snap["settings"]["multi_segment_delivery_enabled"] is False
    assert snap["settings"]["audience_isolation_enabled"] is False

    res = save(
        {
            "revision": snap["revision"],
            "scene_prompts_enabled": True,
            "scene_prompts": {"group": "欢迎 {speaker_name} 进群聊天"},
            "m4_batch_enabled": True,
            "memory_extraction_v2_enabled": True,
            "multi_segment_delivery_enabled": True,
            "casual_bubble_split_enabled": True,
            "audience_isolation_enabled": True,
            "autonomous_share_mode": "gated",
            "autonomous_share_allowed_scopes": ["official/app-123/group/group-456"],
            "group_expression_enabled": True,
            "reminder_confirm_card_enabled": True,
            "memory_management_view_enabled": True,
        }
    )
    assert res["status"] == "success"
    updated = res["data"]["settings"]
    assert updated["multi_segment_delivery_enabled"] is True
    assert updated["audience_isolation_enabled"] is True
    assert updated["memory_management_view_enabled"] is True
    assert updated["scene_prompts"] == {"group": "欢迎 {speaker_name} 进群聊天"}
    # Reset custom scene back to built-in default using null as frontend reset button triggers.
    reset_res = save(
        {
            "revision": res["data"]["revision"],
            "scene_prompts": {"group": None},
        }
    )
    assert reset_res["status"] == "success"
    assert reset_res["data"]["settings"]["scene_prompts"] == {}
