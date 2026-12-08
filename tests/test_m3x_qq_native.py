"""Official QQ event path: fake native event, real plugin composition, no network."""

import asyncio
import json
import sys
from types import SimpleNamespace

import pytest
from astrbot_plugin_yingying_core.assembly_plugin import assemble_plugin_mvp0
from astrbot_plugin_yingying_core.person import PersonService
from astrbot_plugin_yingying_core.store import StoreError
from test_m2_plugin_memory import profile
from test_plugin_mvp0 import fake_http

PLATFORM_MODULE = "astrbot.core.platform.sources.qqofficial.qqofficial_platform_adapter"
EVENT_MODULE = "astrbot.core.platform.sources.qqofficial.qqofficial_message_event"
SCOPE = "official/app-123/group/group-456"
FAKE_CLIENT = object()


def construct(
    tmp_path,
    monkeypatch,
    *,
    groups=(),
    m4_groups=(),
    m5_enabled=False,
    m6_enabled=False,
    unlimited=False,
):
    monkeypatch.setitem(
        sys.modules, PLATFORM_MODULE, SimpleNamespace(__file__=__file__)
    )
    monkeypatch.setitem(sys.modules, EVENT_MODULE, SimpleNamespace(__file__=__file__))
    Platform = type(
        "Platform",
        (),
        {
            "__module__": PLATFORM_MODULE,
            "appid": "app-123",
            "get_client": lambda s: FAKE_CLIENT,
            "remember_session_scene": lambda s, group, scene: setattr(
                s, "last_scene", (group, scene)
            ),
            "meta": lambda s: SimpleNamespace(id="official"),
        },
    )
    platform = Platform()
    context = SimpleNamespace(
        get_platform_inst=lambda name: platform if name == "official" else None
    )
    (tmp_path / "persona").write_text("trusted fixture persona", encoding="utf-8")
    (tmp_path / "delete").write_text("[]", encoding="utf-8")
    (tmp_path / "connection").write_text(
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
    p = profile(
        tmp_path,
        version="mvp0-plugin-qq-v1",
        owned_scope=SCOPE,
        isolation="existing_instance",
        max_http_attempts=20,
        max_send_attempts=20,
        qq_group_allowlist=groups,
        m4_enabled=bool(m4_groups),
        m4_groups=m4_groups,
        m5_enabled=m5_enabled,
        m6_enabled=m6_enabled,
        m6_cookie_path=str(tmp_path / "bilibili-config") if m6_enabled else None,
        m6_expected_uid="123" if m6_enabled else None,
        token_limits_disabled=unlimited,
        memory_enabled=unlimited,
        memory_maintenance_limit=10000 if unlimited else 0,
    )
    path = tmp_path / "profile.json"
    path.write_text(p.model_dump_json(), encoding="utf-8")
    runtime, binding, deletions, probe = assemble_plugin_mvp0(context, path)
    runtime.transport.chain_factory = lambda text: text
    return runtime, binding, deletions, probe, platform


def event(
    message_id, sends, *, group="group-456", fail=False, private=False, stopped=False
):
    Plain = type("Plain", (), {"text": "hello"})
    At = type("At", (), {"qq": "qq_official"})

    async def send(self, message):
        sends.append((message_id, message))
        if fail:
            raise TimeoutError("fixture ambiguous")

    Event = type(
        "QQOfficialMessageEvent",
        (),
        {
            "__module__": EVENT_MODULE,
            "get_platform_id": lambda s: "official",
            "get_message_type": lambda s: SimpleNamespace(
                name="FRIEND_MESSAGE" if private else "GROUP_MESSAGE"
            ),
            "get_group_id": lambda s: group,
            "get_sender_id": lambda s: "user-openid",
            "get_self_id": lambda s: "qq_official",
            "get_messages": lambda s: [Plain()] if private else [Plain(), At()],
            "get_message_str": lambda s: "hello " + message_id,
            "is_at_or_wake_command": True,
            "message_obj": SimpleNamespace(message_id=message_id),
            "bot": FAKE_CLIENT,
            "send": send,
            "stop_event": lambda s: None,
            "is_stopped": lambda s: stopped,
            "set_extra": lambda s, key, value: None,
        },
    )
    return Event()


async def receive(runtime, binding, native):
    data = binding.resolve(native)
    if data is None:
        return None
    registry = runtime.event_registry
    allocated = registry.add(data["scope"], data["external_id"], native)
    data["m3x_route"]["deadline"] = registry.events[
        (data["scope"], data["external_id"])
    ][1]
    result = await runtime.accept(**data)
    if allocated and result["duplicate"]:
        registry.events.pop((data["scope"], data["external_id"]), None)
    return result


async def ready(runtime, binding, deletions):
    await runtime.start(deletion_manifest=deletions, legacy_writers_stopped=True)
    service = PersonService(
        runtime.repository, runtime.clock, administrator_capability=object()
    )
    runtime.install_m3x_scope(
        scope=SCOPE,
        platform_type="qq_official",
        platform_instance="official",
        application_id="app-123",
        binding_revision=1,
        persons=service,
        native=True,
    )


async def drain(runtime):
    if runtime.repository.connection.execute(
        "SELECT 1 FROM yy_jobs WHERE kind='proactive' AND state='pending' AND due_at>?",
        (runtime.clock(),),
    ).fetchone():
        await asyncio.sleep(0.3)
    for _ in range(8):
        if not await runtime.run_next():
            return
    raise AssertionError("unexpected queued work")


def test_deployed_profile_two_rounds_and_duplicate(tmp_path, monkeypatch):
    async def run():
        runtime, binding, deletions, probe, _ = construct(tmp_path, monkeypatch)
        assert await probe()
        await ready(runtime, binding, deletions)
        calls = fake_http(monkeypatch)
        sends = []
        first = event("one", sends)
        assert not (await receive(runtime, binding, first))["duplicate"]
        assert (await receive(runtime, binding, first))["duplicate"]
        await drain(runtime)
        assert (await runtime.send_next())["state"] == "submitted"
        await receive(runtime, binding, event("two", sends))
        await drain(runtime)
        assert (await runtime.send_next())["state"] == "submitted"
        assert len(sends) == len(calls) == 2
        payload = json.dumps(calls[1], ensure_ascii=False)
        assert "hello one" in payload and "hello two" in payload
        assert (
            await receive(runtime, binding, event("foreign", sends, group="other"))
            is None
        )
        await runtime.close()

    asyncio.run(run())


def test_native_failure_unknown_never_replayed(tmp_path, monkeypatch):
    async def run():
        runtime, binding, deletions, _, _ = construct(tmp_path, monkeypatch)
        await ready(runtime, binding, deletions)
        fake_http(monkeypatch)
        sends = []
        await receive(runtime, binding, event("fail", sends, fail=True))
        await drain(runtime)
        assert (await runtime.send_next())["state"] == "uncertain"
        assert await runtime.send_next() is None and len(sends) == 1
        assert (await receive(runtime, binding, event("fail", sends)))["duplicate"]
        await drain(runtime)
        assert await runtime.send_next() is None and len(sends) == 1
        await runtime.close()

    asyncio.run(run())


def test_native_event_lost_before_model_and_bad_application(tmp_path, monkeypatch):
    async def run():
        runtime, binding, deletions, _, platform = construct(tmp_path, monkeypatch)
        await ready(runtime, binding, deletions)
        calls = fake_http(monkeypatch)
        sends = []
        await receive(runtime, binding, event("lost", sends))
        runtime.event_registry.events.clear()
        await drain(runtime)
        assert not calls and not sends
        platform.appid = "other"
        with pytest.raises(StoreError, match="UNTRUSTED_IDENTITY"):
            await receive(runtime, binding, event("wrong-application", sends))
        assert not runtime.repository.connection.execute(
            "SELECT 1 FROM yy_evidence WHERE external_id='wrong-application'"
        ).fetchone()
        await runtime.close()

    asyncio.run(run())


def test_plugin_entry_initializes_native_binding_and_handles_event(
    tmp_path, monkeypatch
):
    from test_lifecycle import plugin_class

    async def run():
        runtime, binding, deletions, probe, _ = construct(tmp_path, monkeypatch)
        plugin = plugin_class()(None, {"enabled": True})
        plugin.bind_runtime(
            runtime, binding, deletion_manifest=deletions, legacy_writer_probe=probe
        )
        await plugin.initialize()
        calls = fake_http(monkeypatch)
        sends = []
        await plugin.ingress_event(event("via-entry", sends))
        for _ in range(100):
            if sends:
                break
            await asyncio.sleep(0.01)
        assert len(calls) == len(sends) == 1
        assert (
            runtime.repository.connection.execute(
                "SELECT state FROM yy_speeches"
            ).fetchone()[0]
            == "submitted"
        )
        await plugin.terminate()

    asyncio.run(run())


def test_profile_path_starts_plugin_automatically(tmp_path, monkeypatch):
    from test_lifecycle import plugin_class

    async def run():
        prepared, _, _, _, platform = construct(tmp_path, monkeypatch)
        await prepared.close()
        context = SimpleNamespace(
            get_platform_inst=lambda name: platform if name == "official" else None
        )
        plugin = plugin_class()(context, {"enabled": True})
        await plugin._start_mvp0(tmp_path / "profile.json")
        assert plugin.lifecycle_error is None and plugin.runtime.state == "ready"
        plugin.runtime.transport.chain_factory = lambda text: text
        calls = fake_http(monkeypatch)
        sends = []
        await plugin.ingress_event(event("configured", sends))
        for _ in range(100):
            if sends:
                break
            await asyncio.sleep(0.01)
        assert len(calls) == len(sends) == 1
        await plugin.terminate()

    asyncio.run(run())


def test_client_change_before_send_never_uses_old_event(tmp_path, monkeypatch):
    async def run():
        runtime, binding, deletions, _, platform = construct(tmp_path, monkeypatch)
        await ready(runtime, binding, deletions)
        fake_http(monkeypatch)
        sends = []
        await receive(runtime, binding, event("old-client", sends))
        await drain(runtime)
        platform.get_client = lambda: object()
        assert (await runtime.send_next())["state"] == "uncertain"
        assert not sends
        await runtime.close()

    asyncio.run(run())


def test_private_and_two_groups_interleaved_with_scope_isolation(tmp_path, monkeypatch):
    from test_lifecycle import plugin_class

    async def run():
        runtime, binding, deletions, probe, _ = construct(
            tmp_path, monkeypatch, groups=("group-456", "group-789")
        )
        await ready(runtime, binding, deletions)
        plugin = plugin_class()(None, {"enabled": True})
        plugin.bind_runtime(
            runtime, binding, deletion_manifest=deletions, legacy_writer_probe=probe
        )
        calls = fake_http(monkeypatch)
        sends = []
        sequence = [
            ("g1first", "group-456", False),
            ("privatefirst", "unused", True),
            ("g2first", "group-789", False),
            ("g1second", "group-456", False),
            ("privatesecond", "unused", True),
            ("g2second", "group-789", False),
        ]
        for message_id, group, private in sequence:
            await plugin.ingress_event(
                event(message_id, sends, group=group, private=private)
            )
            await drain(runtime)
            assert (await runtime.send_next())["state"] == "submitted"
        assert [item[0] for item in sends] == [item[0] for item in sequence]
        assert len(calls) == 6
        for index, old, forbidden in [
            (3, "g1first", ("privatefirst", "g2first")),
            (4, "privatefirst", ("g1first", "g2first")),
            (5, "g2first", ("g1first", "privatefirst")),
        ]:
            body = json.dumps(calls[index], ensure_ascii=False)
            assert old in body and all(x not in body for x in forbidden)
        # Same user in a private conversation and two group namespaces stays distinct.
        rows = runtime.repository.connection.execute(
            "SELECT subject_type,subject_scope FROM yy_person_accounts ORDER BY subject_type,subject_scope"
        ).fetchall()
        assert {tuple(x) for x in rows} == {
            ("group_member_openid", "group-456"),
            ("group_member_openid", "group-789"),
            ("user_openid", ""),
        }
        await plugin.ingress_event(event("blocked-group", sends, group="group-outside"))
        await plugin.ingress_event(
            event("host-stopped", sends, private=True, stopped=True)
        )
        await plugin.ingress_event(event("privatefirst", sends, private=True))
        await drain(runtime)
        assert await runtime.send_next() is None and len(calls) == len(sends) == 6
        await plugin.terminate()

    asyncio.run(run())


def test_empty_group_list_keeps_legacy_single_group_but_allows_private(
    tmp_path, monkeypatch
):
    async def run():
        runtime, binding, deletions, _, _ = construct(tmp_path, monkeypatch)
        await ready(runtime, binding, deletions)
        sends = []
        assert binding.resolve(event("one", sends, group="group-456")) is not None
        assert binding.resolve(event("two", sends, group="group-789")) is None
        private = binding.resolve(event("private", sends, private=True))
        assert (
            private["scope"] == "official/app-123/private/user-openid"
            and private["directed"]
        )
        assert private["m3x_route"]["account"].subject_type == "user_openid"
        await runtime.close()

    asyncio.run(run())


def test_identical_message_ids_in_distinct_sessions_are_not_merged(
    tmp_path, monkeypatch
):
    from test_lifecycle import plugin_class

    async def run():
        runtime, binding, deletions, probe, _ = construct(
            tmp_path, monkeypatch, groups=("group-456", "group-789")
        )
        await ready(runtime, binding, deletions)
        plugin = plugin_class()(None, {"enabled": True})
        plugin.bind_runtime(
            runtime, binding, deletion_manifest=deletions, legacy_writer_probe=probe
        )
        calls = fake_http(monkeypatch)
        sends = []
        for group, private in [
            ("group-456", False),
            ("group-789", False),
            ("unused", True),
        ]:
            await plugin.ingress_event(
                event("same-id", sends, group=group, private=private)
            )
            await drain(runtime)
            assert (await runtime.send_next())["state"] == "submitted"
        assert len(calls) == len(sends) == 3
        assert (
            runtime.repository.connection.execute(
                "SELECT count(DISTINCT scope) FROM yy_evidence WHERE external_id='same-id'"
            ).fetchone()[0]
            == 3
        )
        await plugin.terminate()

    asyncio.run(run())


@pytest.mark.parametrize(
    "repeat,limit,expected",
    [(2000, 20000, True), (12000, 100000, True), (3100, 8000, False)],
)
def test_qq_persona_budget(tmp_path, monkeypatch, repeat, limit, expected):
    async def run():
        runtime, binding, deletions, _, _ = construct(tmp_path, monkeypatch)
        from dataclasses import replace

        snapshot = runtime.persona_loader()
        runtime.persona_loader = lambda: replace(snapshot, text="\u4eba" * repeat)
        runtime.daily_limit = limit
        runtime.gateway.max_pending_tokens = limit
        await ready(runtime, binding, deletions)
        calls = fake_http(monkeypatch)
        sends = []
        await receive(runtime, binding, event("persona-budget", sends))
        if expected:
            await drain(runtime)
            assert len(calls) == 1
            assert (await runtime.send_next())["state"] == "submitted"
            assert len(sends) == 1
            assert (
                runtime.repository.connection.execute(
                    "SELECT settled FROM yy_budget_buckets WHERE category='total'"
                ).fetchone()[0]
                > 0
            )
        else:
            with pytest.raises(StoreError, match="BUDGET_DENIED"):
                await runtime.run_next()
            assert not calls and not sends
        await runtime.close()

    asyncio.run(run())


def test_unlimited_qq_chat_and_memory_account_actual_usage(tmp_path, monkeypatch):
    async def run():
        runtime, binding, deletions, _, _ = construct(
            tmp_path, monkeypatch, unlimited=True
        )
        await ready(runtime, binding, deletions)
        runtime.gateway.adapter.disable_maintenance_thinking = True
        # Simulate an idle process crossing midnight: startup's day buckets are absent.
        runtime.repository.connection.execute("DELETE FROM yy_budget_buckets")
        from dataclasses import replace

        snapshot = runtime.persona_loader()
        runtime.persona_loader = lambda: replace(snapshot, text="\u4eba" * 10000)
        calls = fake_http(
            monkeypatch,
            response_content=json.dumps(
                {"claims": [], "episodes": [], "desire_candidates": []}
            ),
        )
        sends = []
        native = event("unlimited", sends)
        native.get_message_str = lambda: (
            "\u8bb0\u4f4f\uff1a\u6211\u559c\u6b22\u7cd6" + "\u6587" * 2000
        )
        await receive(runtime, binding, native)
        await drain(runtime)
        assert len(calls) == 1 and "max_tokens" not in calls[0]
        assert await runtime.send_next()
        job = runtime.schedule_maintenance()
        assert job and await runtime.run_maintenance_next()
        assert len(calls) == 2 and "max_tokens" not in calls[1]
        assert calls[1]["thinking"] == {"type": "disabled"}
        assert len(json.dumps(calls[1]["messages"], ensure_ascii=False).encode()) > 4000
        db = runtime.repository.connection
        assert all(
            row[0] is None
            for row in db.execute("SELECT output_cap FROM yy_call_attempts")
        )
        assert all(
            row[0] is None
            for row in db.execute("SELECT limit_value FROM yy_budget_buckets")
        )
        assert (
            db.execute(
                "SELECT settled FROM yy_budget_buckets WHERE category='total'"
            ).fetchone()[0]
            == 50
        )
        await runtime.close()

    asyncio.run(run())


def test_unlimited_qq_unknown_attempt_remains_unknown_and_is_not_retried(
    tmp_path, monkeypatch
):
    async def run():
        runtime, binding, deletions, _, _ = construct(
            tmp_path, monkeypatch, unlimited=True
        )
        await ready(runtime, binding, deletions)
        calls = fake_http(monkeypatch, timeout=True)
        await receive(runtime, binding, event("unlimited-timeout", []))
        with pytest.raises((StoreError, TimeoutError)):
            await runtime.run_next()
        row = runtime.repository.connection.execute(
            "SELECT state,output_cap FROM yy_call_attempts"
        ).fetchone()
        assert tuple(row) == ("unknown", None)
        assert (
            runtime.repository.connection.execute(
                "SELECT state FROM yy_reservations"
            ).fetchone()[0]
            == "unknown"
        )
        assert not await runtime.run_next()
        assert len(calls) == 1
        await runtime.close()

    asyncio.run(run())
