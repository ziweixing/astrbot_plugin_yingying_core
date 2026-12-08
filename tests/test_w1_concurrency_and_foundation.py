"""W1 offline contract tests: pump isolation, Attention reply-to reset, tool_schema, and coordinators."""

import asyncio
import json
import threading
from pathlib import Path
from types import SimpleNamespace

from astrbot_plugin_yingying_core.adapters import plugin_http
from astrbot_plugin_yingying_core.adapters.plugin_http import HTTPBinding, PluginHTTPAdapter
from astrbot_plugin_yingying_core.contracts import (
    ContextPacket,
    EvidenceRef,
    ModelRequest,
)
from astrbot_plugin_yingying_core.conversation_coordinator import ConversationCoordinator
from astrbot_plugin_yingying_core.maintenance_coordinator import MaintenanceCoordinator
from astrbot_plugin_yingying_core.media_context_coordinator import MediaContextCoordinator
from astrbot_plugin_yingying_core.model_gateway import ModelGateway
from astrbot_plugin_yingying_core.store import Repository
from astrbot_plugin_yingying_core.tool_schema import project_tool_schema, project_tools
from test_attention import ACTOR as ATT_ACTOR, SCOPE as ATT_SCOPE, policy as policy
from test_model_invocation import invocation as invocation
from test_runtime_integration import ACTOR, SCOPE, configured as configured
from test_settings_view import setup_view


def test_activity_read_does_not_block_interactive_delivery_or_lease(configured, tmp_path, monkeypatch):
    from astrbot_plugin_yingying_core import settings_view

    async def run():
        runtime = configured.create(lease_ms=900)
        await runtime.start(deletion_manifest=(), legacy_writers_stopped=True, background=True)
        initial_gen = runtime.generation
        wait_until = configured.provider.clock[0] + runtime.lease_ms
        core, _, save = setup_view(tmp_path / "profile.json", enabled=True)
        core.runtime = runtime
        loop = asyncio.get_running_loop()
        entered = asyncio.Event()
        release = threading.Event()
        now = configured.provider.clock[0]
        started = loop.time()

        async def advance_fixture_clock():
            while True:
                configured.provider.clock[0] = now + int((loop.time() - started) * 1000)
                await asyncio.sleep(0.01)

        def blocked_read(snapshot):
            loop.call_soon_threadsafe(entered.set)
            assert release.wait(5)
            return {"lease_test": True}

        async def wait_for_progress():
            while (not configured.platform.sent
                   or configured.provider.clock[0] <= wait_until):
                await asyncio.sleep(0.01)

        monkeypatch.setattr(settings_view, "read_activity", blocked_read)
        clock = asyncio.create_task(advance_fixture_clock())
        activity = asyncio.create_task(save.__self__.activity())
        try:
            await asyncio.wait_for(entered.wait(), timeout=2)
            await runtime.accept(
                directed=True, scope=SCOPE, actor=ACTOR,
                external_id="diagnostics-direct-1", text="ping during diagnostics",
            )
            await asyncio.wait_for(wait_for_progress(), timeout=2)
            assert not activity.done()
            assert runtime.generation == initial_gen
            runtime.require_writer()
            assert configured.platform.sent[0][1] == "fixture reply"
            speech = runtime.repository.connection.execute(
                "SELECT state FROM yy_speeches WHERE scope=?", (SCOPE,)
            ).fetchone()
            assert speech["state"] == "confirmed"
        finally:
            release.set()
            await asyncio.gather(activity, return_exceptions=True)
            clock.cancel()
            await asyncio.gather(clock, return_exceptions=True)
            await runtime.close()

    asyncio.run(run())


def test_w1_interactive_pump_not_starved_by_blocked_background_task(configured):
    async def run():
        runtime = configured.create()
        await runtime.start(deletion_manifest=(), legacy_writers_stopped=True)
        bg_entered = asyncio.Event()
        bg_release = asyncio.Event()

        class SlowBackgroundVisit:
            async def run_next(self):
                bg_entered.set()
                await bg_release.wait()
                return False

        runtime.n5 = SlowBackgroundVisit()
        runtime.background = asyncio.create_task(runtime._serve())
        try:
            await asyncio.wait_for(bg_entered.wait(), timeout=2.0)
            await runtime.accept(
                directed=True,
                scope=SCOPE,
                actor=ACTOR,
                external_id="w1-direct-1",
                text="ping during slow background",
            )
            for _ in range(200):
                if configured.platform.sent:
                    break
                await asyncio.sleep(0.01)
            assert len(configured.platform.sent) == 1
            assert configured.platform.sent[0][1] == "fixture reply"
            assert not bg_release.is_set()
            state = runtime.repository.connection.execute(
                "SELECT state FROM yy_speeches WHERE scope=?",
                (SCOPE,),
            ).fetchone()[0]
            assert state == "confirmed"
        finally:
            bg_release.set()
            await runtime.close()

    asyncio.run(run())


def test_w1_attention_reply_to_resets_backoff_and_055_indexes_exist(policy):
    async def run():
        p = policy
        gate = p.delivery.attention

        # Verify all 4 indexes from migration 055 exist
        indexes = {
            row[0]
            for row in p.repo.connection.execute(
                "SELECT name FROM sqlite_master WHERE type='index'"
            ).fetchall()
        }
        assert {
            "yy_evidence_scope_status_seq",
            "yy_input_routes_directed_evidence",
            "yy_message_observations_reply_self",
            "yy_message_observations_reply_to",
        } <= indexes

        # Case A & B: consecutive proactive sends are NOT socially throttled; yy_message_observations records reply_to / reply_to_self cleanly
        await p.send("p1")
        await p.send("p2")
        assert gate.reason(ATT_SCOPE, "proactive") is None

        ambient = await p.reply("ambient-no-reply", directed=False)
        assert gate.reason(ATT_SCOPE, "proactive") is None

        reply_self = await p.reply("ambient-reply-self", directed=False)
        with p.repo.transaction() as conn:
            conn.execute(
                "INSERT INTO yy_message_observations(evidence_id,platform,adapter,display_name,reply_to,reply_to_self) VALUES(?,?,?,?,?,?)",
                (reply_self.evidence_id, "onebot", "aiocqhttp", "User", None, 1),
            )
        assert ambient.evidence_id != reply_self.evidence_id
        assert gate.reason(ATT_SCOPE, "proactive") is None

        speech_b2, _ = await p.send("p4")
        speech_msg_id = p.repo.connection.execute(
            "SELECT message_id FROM yy_speeches WHERE id=?",
            (speech_b2["id"],),
        ).fetchone()[0]
        assert speech_msg_id
        reply_quote = await p.reply("ambient-reply-id", directed=False)
        with p.repo.transaction() as conn:
            conn.execute(
                "INSERT INTO yy_message_observations(evidence_id,platform,adapter,display_name,reply_to,reply_to_self) VALUES(?,?,?,?,?,?)",
                (reply_quote.evidence_id, "onebot", "aiocqhttp", "User", speech_msg_id, 0),
            )
        assert gate.reason(ATT_SCOPE, "proactive") is None

    asyncio.run(run())


def test_w1_tool_schema_projection_and_http_adapter_integration(tmp_path, monkeypatch):
    original = {
        "type": "object",
        "properties": {
            "nullable_str": {"type": ["string", "null"], "description": "text"},
            "empty_const": {"const": ""},
            "mode_const": {"const": "fast"},
            "bad_enum": {"type": "integer", "enum": [1, 2]},
            "union_field": {
                "anyOf": [
                    {"type": "string", "enum": ["a", "", None]},
                    {"type": "null"},
                ]
            },
            "tags": {"type": "array"},
        },
        "required": ["nullable_str", "tags"],
    }
    snapshot_before = json.dumps(original, sort_keys=True)
    projected = project_tool_schema(original)
    assert json.dumps(original, sort_keys=True) == snapshot_before
    props = projected["properties"]
    assert props["nullable_str"] == {"type": "string", "description": "text"}
    assert props["empty_const"] == {"type": "string", "pattern": "^$"}
    assert props["mode_const"] == {"type": "string", "enum": ["fast"]}
    assert props["bad_enum"] == {"type": "integer"}
    assert props["union_field"] == {"type": "string", "enum": ["a"]}
    assert props["tags"] == {"type": "array", "items": {"type": "string"}}

    tools = project_tools(
        [
            {
                "type": "function",
                "function": {
                    "name": "strict_probe",
                    "description": "test",
                    "parameters": original,
                },
            }
        ]
    )
    assert tools[0]["function"]["parameters"]["properties"]["tags"]["items"] == {
        "type": "string"
    }

    # Verify PluginHTTPAdapter sends projected tools on the wire
    conn_path = tmp_path / "conn.json"
    conn_path.write_text(
        json.dumps(
            {
                "provider_id": "provider",
                "model": "deepseek-flash",
                "endpoint": "https://fixture.example/v1/chat/completions",
                "api_key": "fixture-key",
                "timeout_seconds": 10,
            }
        ),
        encoding="utf-8",
    )
    binding = HTTPBinding.load(
        conn_path, provider_id="provider", model="deepseek-flash"
    )
    adapter = PluginHTTPAdapter(binding, memory_enabled=True, max_http_attempts=5)

    captured_payloads = []

    class FakeResponse:
        status = 200
        content = None

        def __init__(self):
            self.content = self

        async def __aenter__(self):
            return self

        async def __aexit__(self, *_):
            return False

        async def read(self, _limit):
            return json.dumps(
                {
                    "model": "deepseek-flash",
                    "usage": {"total_tokens": 12},
                    "choices": [{"message": {"role": "assistant", "content": "ok"}}],
                }
            ).encode()

    class FakeClient:
        def __init__(self, **_kwargs):
            pass

        async def __aenter__(self):
            return self

        async def __aexit__(self, *_):
            return False

        def post(self, _endpoint, *, json, **_kwargs):
            captured_payloads.append(json)
            return FakeResponse()

    monkeypatch.setattr(plugin_http.aiohttp, "ClientSession", FakeClient)

    repo = Repository(tmp_path / "http.db")
    repo.migrate(now_ms=1000)
    with repo.transaction() as conn:
        conn.execute(
            "INSERT INTO yy_evidence VALUES('ev-1',1,1000,1000,'message','fixture/bot/group/A',"
            "'scope','fixture:member',1000,'ext-1',NULL,'ref-1','dig','active','adapter',1,'{}','[]',0)"
        )
    gateway = ModelGateway(repo, lambda: 1000, max_pending_tokens=10000, adapter=adapter)
    gateway.configure_bucket(period="1970-01-01", category="total", limit=10000)
    gateway.configure_bucket(period="1970-01-01", category="purpose:chat", limit=10000)
    gateway.configure_bucket(period="task-1", category="task", limit=10000)
    packet = ContextPacket(
        scope="fixture/bot/group/A",
        actor_id="fixture:member",
        state_revision=1,
        persona_version="v1",
        kb_revision="none",
        messages=({"role": "user", "content": "hi"},),
        tools=(
            {
                "type": "function",
                "function": {
                    "name": "strict_probe",
                    "description": "test",
                    "parameters": original,
                },
            },
        ),
        evidence_refs=(EvidenceRef(id="ev-1", revision=1),),
        token_estimate=50,
        token_breakdown={"total": 50},
    )
    request = ModelRequest(
        command_id="cmd-1",
        root_task="task-1",
        purpose="chat",
        profile="m2-chat-v1",
        provider_id="provider",
        model="deepseek-flash",
        deadline=60000,
        output_cap=256,
        packet=packet,
    )
    asyncio.run(gateway.invoke(request))
    repo.close()

    assert len(captured_payloads) == 1
    sent_params = captured_payloads[0]["tools"][0]["function"]["parameters"]
    assert sent_params["properties"]["nullable_str"] == {
        "type": "string",
        "description": "text",
    }
    assert sent_params["properties"]["tags"] == {
        "type": "array",
        "items": {"type": "string"},
    }
    assert "anyOf" not in sent_params["properties"]["union_field"]


def test_w1_coordinators_wired_and_runtime_thinned(configured):
    runtime = configured.create()
    assert isinstance(runtime.conversation_coordinator, ConversationCoordinator)
    assert isinstance(runtime.maintenance_coordinator, MaintenanceCoordinator)
    assert isinstance(runtime.media_context_coordinator, MediaContextCoordinator)
    runtime_path = Path(__file__).resolve().parent.parent / "runtime.py"
    assert len(runtime_path.read_text(encoding="utf-8").splitlines()) < 4000
