"""Verify the pure-plugin model and delivery boundary without network access."""

import asyncio
import hashlib
import json
import time
from types import SimpleNamespace

import pytest
from astrbot_plugin_yingying_core.adapters.plugin_http import (
    HTTPBinding,
    PluginHTTPAdapter,
)
from astrbot_plugin_yingying_core.adapters.plugin_runner import (
    DurableEventRegistry,
    PluginConversationRunner,
)
from astrbot_plugin_yingying_core.adapters.plugin_transport import PluginTextTransport
from astrbot_plugin_yingying_core.assembly_plugin import assemble_plugin_mvp0
from astrbot_plugin_yingying_core.mvp0 import MVP0Profile
from astrbot_plugin_yingying_core.store import StoreError
from test_model_invocation import invocation as invocation
from test_runtime_integration import ACTOR, SCOPE
from test_runtime_integration import configured as configured


def plugin_runtime(configured, tmp_path, adapter, *, http_limit=5):
    """Compose production services with a fake network and simulated platform."""
    adapter.global_attempt_limit = http_limit
    profile = MVP0Profile(
        version="mvp0-plugin-v1",
        owned_scope=SCOPE,
        database_path=str(tmp_path / "runtime.db"),
        provider_id="provider",
        model="deepseek-flash",
        persona_path=str(tmp_path / "persona.txt"),
        persona_sha256=hashlib.sha256(b"trusted fixture persona").hexdigest(),
        deletion_manifest_path=str(tmp_path / "deletions.json"),
        cutover_manifest_path=str(tmp_path / "cutover.json"),
        connection_path=str(tmp_path / "connection.json"),
        daily_limit=20000,
        max_http_attempts=http_limit,
    )
    return configured.create(
        model_adapter=adapter,
        conversation_runner=PluginConversationRunner(http_limit),
        release_profile=profile,
        maintenance_limit=0,
        segment_size=4096,
        event_registry=DurableEventRegistry(),
    )


def fake_http(
    monkeypatch,
    *,
    timeout=False,
    extra_message=None,
    response_content="hello",
    responses=None,
):
    """Replace the HTTP client at the network boundary and count submissions."""
    from astrbot_plugin_yingying_core.adapters import plugin_http

    requests = []

    class Response:
        status = 200

        def __init__(self, content=None, extra=None):
            self._content = response_content if content is None else content
            self._extra = extra_message if extra is None else extra
            self.content = self

        async def __aenter__(self):
            return self

        async def __aexit__(self, *_):
            return False

        async def read(self, _limit):
            return json.dumps(
                {
                    "model": "deepseek-flash",
                    "usage": {"total_tokens": 25},
                    "choices": [
                        {
                            "message": {
                                "role": "assistant",
                                "content": self._content,
                                **(self._extra or {}),
                            }
                        }
                    ],
                }
            ).encode()

    class Client:
        def __init__(self, **kwargs):
            assert kwargs["trust_env"] is False

        async def __aenter__(self):
            return self

        async def __aexit__(self, *_):
            return False

        def post(self, endpoint, *, json, headers, allow_redirects):
            assert endpoint == "https://fixture.example/v1/chat/completions"
            assert headers == {"Authorization": "Bearer fixture-key"}
            assert allow_redirects is False
            assert json["stream"] is False
            if "tools" in json:
                names = [t["function"]["name"] for t in json["tools"]]
                assert set(names) <= {
                    "recall_memory",
                    "search_knowledge",
                    "send_work_full_text",
                }
            requests.append(json)
            if timeout:
                raise TimeoutError("fixture timeout")
            if responses:
                item = responses.pop(0)
                return Response(item.get("content"), item.get("extra_message"))
            return Response()

    monkeypatch.setattr(plugin_http.aiohttp, "ClientSession", Client)
    return requests


def test_plugin_profile_requires_no_framework_patch(tmp_path):
    profile = MVP0Profile(
        version="mvp0-plugin-v1",
        owned_scope=SCOPE,
        database_path=str(tmp_path / "db"),
        provider_id="provider",
        model="deepseek-flash",
        persona_path=str(tmp_path / "persona"),
        persona_sha256="0" * 64,
        deletion_manifest_path=str(tmp_path / "deletions"),
        cutover_manifest_path=str(tmp_path / "cutover"),
        connection_path=str(tmp_path / "connection"),
        daily_limit=1000,
    )
    assert profile.framework_manifest_path is None


def test_http_binding_rejects_untrusted_endpoint_and_keeps_key_private(tmp_path):
    path = tmp_path / "connection.json"
    data = {
        "provider_id": "provider",
        "model": "deepseek-flash",
        "endpoint": "https://fixture.example/v1/chat/completions",
        "api_key": "fixture-key",
        "timeout_seconds": 10,
    }
    path.write_text(json.dumps(data), encoding="utf-8")
    assert (
        HTTPBinding.load(path, provider_id="provider", model="deepseek-flash").model
        == "deepseek-flash"
    )
    data["endpoint"] = "http://127.0.0.1:3425/v1/chat/completions"
    data["audio_input"] = "audio_url"
    path.write_text(json.dumps(data), encoding="utf-8")
    assert (
        HTTPBinding.load(path, provider_id="provider", model="deepseek-flash").audio_input
        == "audio_url"
    )
    data["endpoint"] = "http://fixture.example/v1/chat/completions"
    path.write_text(json.dumps(data), encoding="utf-8")
    with pytest.raises(StoreError, match="MVP0_CONNECTION_INVALID"):
        HTTPBinding.load(path, provider_id="provider", model="deepseek-flash")


def test_pure_plugin_closed_loop_restarts_from_committed_input(
    configured, tmp_path, monkeypatch
):
    async def run():
        calls = fake_http(monkeypatch)
        adapter = PluginHTTPAdapter(
            HTTPBinding(
                "provider",
                "deepseek-flash",
                "https://fixture.example/v1/chat/completions",
                "fixture-key",
                10,
            )
        )
        old = plugin_runtime(configured, tmp_path, adapter)
        await old.start(deletion_manifest=(), legacy_writers_stopped=True)
        await old.accept(
            scope=SCOPE,
            actor=ACTOR,
            external_id="first",
            text="question",
            directed=True,
        )
        await old.close()
        runtime = plugin_runtime(configured, tmp_path, adapter)
        await runtime.start(deletion_manifest=(), legacy_writers_stopped=True)
        assert await runtime.run_next()
        assert len(calls) == 1
        configured.platform.outcomes.append(True)
        assert await runtime.send_next()
        assert len(configured.platform.sent) == 1
        duplicate = await runtime.accept(
            scope=SCOPE,
            actor=ACTOR,
            external_id="first",
            text="question",
            directed=True,
        )
        assert duplicate["duplicate"]
        while await runtime.run_next():
            pass
        assert len(calls) == 1
        row = runtime.repository.connection.execute(
            "SELECT state FROM yy_speeches"
        ).fetchone()
        assert row[0] == "submitted"

    asyncio.run(run())


def test_unknown_model_attempt_is_never_retried(configured, tmp_path, monkeypatch):
    async def run():
        calls = fake_http(monkeypatch, timeout=True)
        adapter = PluginHTTPAdapter(
            HTTPBinding(
                "provider",
                "deepseek-flash",
                "https://fixture.example/v1/chat/completions",
                "fixture-key",
                10,
            )
        )
        runtime = plugin_runtime(configured, tmp_path, adapter)
        await runtime.start(deletion_manifest=(), legacy_writers_stopped=True)
        await runtime.accept(
            scope=SCOPE,
            actor=ACTOR,
            external_id="first",
            text="question",
            directed=True,
        )
        with pytest.raises((StoreError, TimeoutError)):
            await runtime.run_next()
        assert len(calls) == 1
        row = runtime.repository.connection.execute(
            "SELECT state FROM yy_call_attempts"
        ).fetchone()
        assert row[0] == "unknown"
        assert not await runtime.run_next()
        assert len(calls) == 1

    asyncio.run(run())


def test_persisted_http_ceiling_blocks_second_request(
    configured, tmp_path, monkeypatch
):
    async def run():
        calls = fake_http(monkeypatch)
        adapter = PluginHTTPAdapter(
            HTTPBinding(
                "provider",
                "deepseek-flash",
                "https://fixture.example/v1/chat/completions",
                "fixture-key",
                10,
            )
        )
        runtime = plugin_runtime(configured, tmp_path, adapter, http_limit=1)
        await runtime.start(deletion_manifest=(), legacy_writers_stopped=True)
        await runtime.accept(
            scope=SCOPE, actor=ACTOR, external_id="first", text="one", directed=True
        )
        assert await runtime.run_next()
        await runtime.accept(
            scope=SCOPE, actor=ACTOR, external_id="second", text="two", directed=True
        )
        with pytest.raises(StoreError, match="MVP0_PROBE_HTTP_LIMIT"):
            await runtime.run_next()
        assert len(calls) == 1
        assert (
            runtime.repository.connection.execute(
                "SELECT count(*) FROM yy_call_attempts"
            ).fetchone()[0]
            == 1
        )

    asyncio.run(run())


def test_public_onebot_send_binds_account_and_never_claims_confirmation():
    async def run():
        actions = []

        async def call_action(name, **kwargs):
            actions.append((name, kwargs))
            if name == "get_login_info":
                return {"user_id": 3026233624}
            return {"message_id": 123}

        client = SimpleNamespace(call_action=call_action)

        class Platform:
            __module__ = (
                "astrbot.core.platform.sources.aiocqhttp.aiocqhttp_platform_adapter"
            )

            def get_client(self):
                return client

        platform = Platform()
        context = SimpleNamespace(get_platform_inst=lambda _: platform)
        transport = PluginTextTransport(context, "3026/3026233624/group/521243421")
        checks = []
        result = await transport.send(
            {"scope": "3026/3026233624/group/521243421", "text": "hello"},
            lambda: checks.append(True),
        )
        assert result is True and checks == [True]
        assert actions[1][0] == "send_group_msg"
        assert actions[1][1]["self_id"] == 3026233624
        assert actions[1][1]["group_id"] == 521243421

    asyncio.run(run())


def test_account_change_blocks_send_before_platform_write():
    async def run():
        actions = []

        async def call_action(name, **kwargs):
            actions.append(name)
            return {"user_id": 999}

        class Platform:
            __module__ = (
                "astrbot.core.platform.sources.aiocqhttp.aiocqhttp_platform_adapter"
            )

            def get_client(self):
                return SimpleNamespace(call_action=call_action)

        transport = PluginTextTransport(
            SimpleNamespace(get_platform_inst=lambda _: Platform()),
            "3026/3026233624/group/521243421",
        )
        with pytest.raises(StoreError, match="ACCOUNT_CHANGED"):
            await transport.send(
                {"scope": "3026/3026233624/group/521243421", "text": "hello"},
                lambda: None,
            )
        assert actions == ["get_login_info"]
        assert transport.blocked

    asyncio.run(run())


def test_pure_assembly_requires_competing_plugins_disabled(tmp_path, monkeypatch):
    async def run():
        from astrbot_plugin_yingying_core import assembly_plugin

        scope = "3026/3026233624/group/521243421"
        persona = tmp_path / "persona.txt"
        persona.write_text("trusted persona", encoding="utf-8")
        (tmp_path / "deletions.json").write_text("[]", encoding="utf-8")
        connection = {
            "provider_id": "provider",
            "model": "deepseek-flash",
            "endpoint": "https://fixture.example/v1/chat/completions",
            "api_key": "fixture-key",
            "timeout_seconds": 10,
        }
        (tmp_path / "connection.json").write_text(
            json.dumps(connection), encoding="utf-8"
        )
        inventory = tmp_path / "inventory.json"
        inventory.write_text("{}", encoding="utf-8")
        legacy = tmp_path / "legacy"
        legacy.mkdir()
        (tmp_path / "cutover.json").write_text(
            json.dumps(
                {
                    "scope": scope,
                    "isolation": "dedicated_instance",
                    "legacy_instance_root": str(legacy),
                    "old_process_ids": [2147483000],
                    "handoff_complete": True,
                    "checked_at_ms": time.time_ns() // 1000000,
                    "inventory_path": str(inventory),
                    "inventory_sha256": hashlib.sha256(
                        inventory.read_bytes()
                    ).hexdigest(),
                }
            ),
            encoding="utf-8",
        )
        profile = MVP0Profile(
            version="mvp0-plugin-v1",
            owned_scope=scope,
            database_path=str(tmp_path / "runtime.db"),
            provider_id="provider",
            model="deepseek-flash",
            persona_path=str(persona),
            persona_sha256=hashlib.sha256(persona.read_bytes()).hexdigest(),
            deletion_manifest_path=str(tmp_path / "deletions.json"),
            cutover_manifest_path=str(tmp_path / "cutover.json"),
            connection_path=str(tmp_path / "connection.json"),
            daily_limit=24000,
        )
        path = tmp_path / "profile.json"
        path.write_text(profile.model_dump_json(), encoding="utf-8")
        stars = [SimpleNamespace(name="astrbot_plugin_yingying_core", activated=True)]
        context = SimpleNamespace(
            get_all_stars=lambda: stars,
            get_all_providers=lambda: [],
            get_config=lambda **_: {
                "provider_settings": {"enable": False},
                "provider_ltm_settings": {"group_message_history_enable": False},
            },
        )
        monkeypatch.setattr(
            assembly_plugin.subprocess,
            "run",
            lambda argv, **_: SimpleNamespace(
                stdout="[]" if argv[0] == "powershell.exe" else "INFO: no tasks"
            ),
        )
        monkeypatch.setattr(
            PluginTextTransport,
            "verify_account",
            lambda _, **__: asyncio.sleep(0),
        )
        runtime, _, _, probe = assemble_plugin_mvp0(context, path)
        try:
            assert await probe()
            stars.append(SimpleNamespace(name="old_reply", activated=True))
            with pytest.raises(StoreError, match="MVP0_COMPETING_PLUGIN"):
                await probe()
            stars.pop()
            profile = profile.model_copy(update={"isolation": "existing_instance"})
            path.write_text(profile.model_dump_json(), encoding="utf-8")
            cutover = json.loads(
                (tmp_path / "cutover.json").read_text(encoding="utf-8")
            )
            cutover["isolation"] = "existing_instance"
            cutover.pop("legacy_instance_root")
            cutover.pop("old_process_ids")
            (tmp_path / "cutover.json").write_text(
                json.dumps(cutover), encoding="utf-8"
            )
            context.get_all_providers = lambda: [object()]
            existing, _, _, existing_probe = assemble_plugin_mvp0(context, path)
            try:
                assert await existing_probe()
            finally:
                await existing.close()
        finally:
            await runtime.close()

    asyncio.run(run())


def test_send_uses_the_same_client_that_verified_identity():
    async def run():
        calls = []

        class Client:
            def __init__(self, name):
                self.name = name

            async def call_action(self, name, **kwargs):
                calls.append((self.name, name))
                return (
                    {"user_id": 123} if name == "get_login_info" else {"message_id": 1}
                )

        first, second = Client("A"), Client("B")

        class Platform:
            __module__ = (
                "astrbot.core.platform.sources.aiocqhttp.aiocqhttp_platform_adapter"
            )

            def __init__(self):
                self.count = 0

            def get_client(self):
                self.count += 1
                return first if self.count == 1 else second

        platform = Platform()
        transport = PluginTextTransport(
            SimpleNamespace(get_platform_inst=lambda _: platform),
            "fixture/123/group/456",
        )
        with pytest.raises(StoreError, match="MVP0_ADAPTER_UNVERIFIED"):
            await transport.send(
                {"scope": "fixture/123/group/456", "text": "hello"}, lambda: None
            )
        assert calls == [("A", "get_login_info")]
        assert transport.hard_blocked

    asyncio.run(run())


def test_new_hard_failure_while_verifying_stops_the_send():
    async def run():
        entered, release = asyncio.Event(), asyncio.Event()
        calls = []

        class Client:
            async def call_action(self, name, **kwargs):
                calls.append(name)
                if name == "get_login_info":
                    entered.set()
                    await release.wait()
                    return {"user_id": 123}
                return {"message_id": 1}

        client = Client()

        class Platform:
            __module__ = (
                "astrbot.core.platform.sources.aiocqhttp.aiocqhttp_platform_adapter"
            )

            def get_client(self):
                return client

        platform = Platform()
        transport = PluginTextTransport(
            SimpleNamespace(get_platform_inst=lambda _: platform),
            "fixture/123/group/456",
        )
        task = asyncio.create_task(
            transport.send(
                {"scope": "fixture/123/group/456", "text": "hello"}, lambda: None
            )
        )
        await entered.wait()
        transport.mark_failure("ACCOUNT_CHANGED", hard=True)
        release.set()
        with pytest.raises(StoreError, match="MVP0_ACCOUNT_RECHECK_REQUIRED"):
            await task
        assert calls == ["get_login_info"] and transport.hard_blocked

    asyncio.run(run())
