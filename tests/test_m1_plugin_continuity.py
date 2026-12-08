"""M1 pure-plugin payload and durable restart tests with no external I/O."""

import asyncio
import pytest
from astrbot_plugin_yingying_core.adapters.plugin_http import (
    HTTPBinding,
    PluginHTTPAdapter,
)
from astrbot_plugin_yingying_core.store import StoreError
from test_model_invocation import invocation as invocation
from test_plugin_mvp0 import configured as configured, fake_http, plugin_runtime
from test_runtime_integration import ACTOR, SCOPE


def adapter():
    return PluginHTTPAdapter(
        HTTPBinding(
            "provider",
            "deepseek-flash",
            "https://fixture.example/v1/chat/completions",
            "fixture-key",
            10,
        )
    )


async def ask(runtime, identity, text):
    return await runtime.accept(
        scope=SCOPE, actor=ACTOR, external_id=identity, text=text, directed=True
    )


async def drain(runtime):
    while await runtime.run_next():
        pass


def test_actual_plugin_http_history_four_rounds_and_deleted_provenance(
    configured, tmp_path, monkeypatch
):
    async def run():
        calls = fake_http(monkeypatch)
        runtime = plugin_runtime(configured, tmp_path, adapter())
        await runtime.start(deletion_manifest=(), legacy_writers_stopped=True)
        first = None
        for i in range(4):
            incoming = await ask(runtime, str(i), f"question-{i}")
            if first is None:
                first = incoming
            await drain(runtime)
            configured.platform.outcomes.append(True)
            await runtime.send_next()
        await ask(runtime, "4", "what about that?")
        await drain(runtime)
        messages = calls[-1]["messages"]
        assert [m["role"] for m in messages] == ["system"] + [
            "user",
            "assistant",
        ] * 4 + ["user"]
        assert [m["content"] for m in messages if m["role"] == "user"] == [
            f"question-{i}" for i in range(4)
        ] + ["what about that?"]
        assert all(
            "本地发送记录" not in m["content"] for m in messages if m["role"] == "assistant"
        )
        assert "未确认送达的发言" in messages[0]["content"]
        await runtime.evidence.tombstone(
            command_id="remove",
            scope=SCOPE,
            evidence_id=first["evidence_id"],
            expected_revision=1,
        )
        source = runtime.evidence.get(
            (await ask(runtime, "after-delete", "after deletion"))["evidence_id"],
            scope=SCOPE,
        )
        history, _ = runtime._short_history(source)
        assert not any(m["content"] == "question-0" for m in history)
        await runtime.close()

    asyncio.run(run())


def test_pending_ingress_explicit_expiry_on_restart(configured, tmp_path, monkeypatch):
    async def run():
        calls = fake_http(monkeypatch)
        old = plugin_runtime(configured, tmp_path, adapter())
        await old.start(deletion_manifest=(), legacy_writers_stopped=True)
        pending = await ask(old, "live", "within deadline")
        expired = await ask(old, "expired", "expired question")
        now = configured.provider.clock[0]
        with old.repository.transaction() as conn:
            conn.execute(
                "UPDATE yy_jobs SET expires_at=? WHERE id=?",
                (now + 60000, pending["job_id"]),
            )
            conn.execute(
                "UPDATE yy_jobs SET expires_at=? WHERE id=?",
                (now - 1, expired["job_id"]),
            )
        await old.close()
        runtime = plugin_runtime(configured, tmp_path, adapter())
        await runtime.start(deletion_manifest=(), legacy_writers_stopped=True)
        await drain(runtime)
        assert (
            len(calls) == 1 and calls[0]["messages"][-1]["content"] == "within deadline"
        )
        assert (
            runtime.repository.connection.execute(
                "SELECT state FROM yy_jobs WHERE id=?", (expired["job_id"],)
            ).fetchone()[0]
            == "expired"
        )
        await runtime.close()

    asyncio.run(run())


def test_plugin_model_unknown_then_new_input(configured, tmp_path, monkeypatch):
    async def run():
        calls = fake_http(monkeypatch, timeout=True)
        runtime = plugin_runtime(configured, tmp_path, adapter())
        await runtime.start(deletion_manifest=(), legacy_writers_stopped=True)
        await ask(runtime, "old", "unknown model")
        with pytest.raises(StoreError):
            await runtime.run_next()
        assert len(calls) == 1
        assert (
            runtime.repository.connection.execute(
                "SELECT state FROM yy_call_attempts"
            ).fetchone()[0]
            == "unknown"
        )
        calls2 = fake_http(monkeypatch)
        await ask(runtime, "new", "next question")
        await drain(runtime)
        assert len(calls) == len(calls2) == 1
        assert all(m["content"] != "unknown model" for m in calls2[0]["messages"])
        configured.platform.outcomes.append(True)
        await runtime.send_next()
        assert len(configured.platform.sent) == 1
        await runtime.close()

    asyncio.run(run())


def test_plugin_claim_crash_fences_old_and_new_input(configured, tmp_path, monkeypatch):
    async def run():
        calls = fake_http(monkeypatch)
        old = plugin_runtime(configured, tmp_path, adapter())
        await old.start(deletion_manifest=(), legacy_writers_stopped=True)
        await ask(old, "old", "old question")
        await drain(old)
        claimed = old.delivery.claim(old.owner)
        old.delivery.validate_claim(claimed)
        configured.provider.clock[0] += old.lease_ms + 1
        resumed = plugin_runtime(configured, tmp_path, adapter())
        await resumed.start(deletion_manifest=(), legacy_writers_stopped=True, take_over=True)
        with pytest.raises(StoreError, match="STALE_EXECUTOR"):
            old.delivery.validate_claim(claimed)
        assert (
            resumed.repository.connection.execute(
                "SELECT state FROM yy_outbox WHERE id=?", (claimed["id"],)
            ).fetchone()[0]
            == "uncertain"
        )
        assert await resumed.send_next() is None
        await ask(resumed, "new", "new question")
        await drain(resumed)
        assert len(calls) == 2
        assert all(m["content"] != "old question" for m in calls[-1]["messages"])
        configured.platform.outcomes.append(True)
        await resumed.send_next()
        assert len(configured.platform.sent) == 1
        await old.close()
        await resumed.close()

    asyncio.run(run())


def test_plugin_transport_unknown_recovers_before_new_input(
    configured, tmp_path, monkeypatch
):
    """Recover by rechecking identity without replaying the uncertain send."""
    from types import SimpleNamespace
    from astrbot_plugin_yingying_core.adapters.plugin_transport import (
        PluginTextTransport,
    )
    from astrbot_plugin_yingying_core.contracts import Actor

    async def run():
        calls = fake_http(monkeypatch)
        actions = []

        async def call_action(name, **kwargs):
            actions.append(name)
            if name == "get_login_info":
                return {"user_id": 123}
            if actions.count("send_group_msg") == 1:
                raise TimeoutError("unknown platform result")
            return {"message_id": 77}

        client = SimpleNamespace(call_action=call_action)

        class Platform:
            __module__ = (
                "astrbot.core.platform.sources.aiocqhttp.aiocqhttp_platform_adapter"
            )

            def get_client(self):
                return client

        scope = "fixture/123/group/456"
        actor = Actor(platform_instance="fixture", account_id="member", kind="member")
        platform = Platform()
        transport = PluginTextTransport(
            SimpleNamespace(get_platform_inst=lambda _: platform), scope
        )
        runtime = plugin_runtime(configured, tmp_path, adapter())
        runtime.release_profile = runtime.release_profile.model_copy(
            update={"owned_scope": scope}
        )
        runtime.transport = transport
        await runtime.start(deletion_manifest=(), legacy_writers_stopped=True)
        await runtime.accept(
            scope=scope, actor=actor, external_id="first", text="first", directed=True
        )
        await drain(runtime)
        assert (await runtime.send_next())["state"] == "uncertain"
        assert actions == ["get_login_info", "send_group_msg"] and transport.blocked
        await runtime.accept(
            scope=scope, actor=actor, external_id="next", text="next", directed=True
        )
        await drain(runtime)
        assert len(calls) == 2
        assert (await runtime.send_next())["state"] == "submitted"
        assert actions == [
            "get_login_info",
            "send_group_msg",
            "get_login_info",
            "get_login_info",
            "send_group_msg",
        ]
        assert (
            runtime.repository.connection.execute(
                "SELECT count(*) FROM yy_outbox WHERE state='uncertain'"
            ).fetchone()[0]
            == 1
        )
        await runtime.close()

    asyncio.run(run())


def test_plugin_http_omits_deleted_source(configured, tmp_path, monkeypatch):
    async def run():
        calls = fake_http(monkeypatch)
        runtime = plugin_runtime(configured, tmp_path, adapter())
        await runtime.start(deletion_manifest=(), legacy_writers_stopped=True)
        first = await ask(runtime, "first", "to delete")
        await drain(runtime)
        configured.platform.outcomes.append(True)
        await runtime.send_next()
        await runtime.evidence.tombstone(
            command_id="delete",
            scope=SCOPE,
            evidence_id=first["evidence_id"],
            expected_revision=1,
        )
        await ask(runtime, "next", "after deletion")
        await drain(runtime)
        assert len(calls) == 2
        assert [m["content"] for m in calls[-1]["messages"] if m["role"] == "user"] == [
            "after deletion"
        ]
        await runtime.close()

    asyncio.run(run())


def test_m1_input_ttl_is_fixed_and_expired_work_is_not_called(
    configured, tmp_path, monkeypatch
):
    async def run():
        calls = fake_http(monkeypatch)
        runtime = plugin_runtime(configured, tmp_path, adapter())
        runtime.lease_ms = 300000
        await runtime.start(deletion_manifest=(), legacy_writers_stopped=True)
        now = configured.provider.clock[0]
        first = await ask(runtime, "ttl", "question")
        db = runtime.repository.connection
        assert (
            db.execute(
                "SELECT expires_at FROM yy_jobs WHERE id=?", (first["job_id"],)
            ).fetchone()[0]
            == now + 300000
        )
        configured.provider.clock[0] += 100000
        duplicate = await ask(runtime, "ttl", "question")
        assert duplicate["duplicate"]
        assert (
            db.execute(
                "SELECT expires_at FROM yy_jobs WHERE id=?", (first["job_id"],)
            ).fetchone()[0]
            == now + 300000
        )
        await runtime.close()
        runtime = plugin_runtime(configured, tmp_path, adapter())
        runtime.lease_ms = 300000
        await runtime.start(deletion_manifest=(), legacy_writers_stopped=True)
        configured.provider.clock[0] = now + 300000
        assert not await runtime.run_next()
        assert (
            runtime.repository.connection.execute(
                "SELECT state FROM yy_jobs WHERE id=?", (first["job_id"],)
            ).fetchone()[0]
            == "expired"
        )
        assert calls == []
        await runtime.close()

    asyncio.run(run())


def test_m1_legacy_pending_without_deadline_is_cancelled_once(
    configured, tmp_path, monkeypatch
):
    async def run():
        calls = fake_http(monkeypatch)
        old = plugin_runtime(configured, tmp_path, adapter())
        await old.start(deletion_manifest=(), legacy_writers_stopped=True)
        first = await ask(old, "legacy", "old message")
        with old.repository.transaction() as conn:
            conn.execute(
                "UPDATE yy_jobs SET expires_at=NULL WHERE id=?", (first["job_id"],)
            )
        await old.close()
        restored = plugin_runtime(configured, tmp_path, adapter())
        await restored.start(deletion_manifest=(), legacy_writers_stopped=True)
        db = restored.repository.connection
        assert tuple(
            db.execute(
                "SELECT state,reason_code FROM yy_jobs WHERE id=?", (first["job_id"],)
            ).fetchone()
        ) == ("cancelled", "LEGACY_INPUT_NO_EXPIRY")
        assert (
            db.execute(
                "SELECT count(*) FROM yy_audit WHERE entity_id=? AND reason_code='LEGACY_INPUT_NO_EXPIRY'",
                (first["job_id"],),
            ).fetchone()[0]
            == 1
        )
        await restored.close()
        resumed = plugin_runtime(configured, tmp_path, adapter())
        await resumed.start(deletion_manifest=(), legacy_writers_stopped=True)
        assert (
            resumed.repository.connection.execute(
                "SELECT count(*) FROM yy_audit WHERE entity_id=? AND reason_code='LEGACY_INPUT_NO_EXPIRY'",
                (first["job_id"],),
            ).fetchone()[0]
            == 1
        )
        assert not calls
        await resumed.close()

    asyncio.run(run())


def test_m1_recheck_hard_gate_survives_restart_and_requires_admin(configured, tmp_path):
    from types import SimpleNamespace
    from astrbot_plugin_yingying_core.adapters.plugin_transport import (
        PluginTextTransport,
    )

    async def run():
        actions = []

        async def action(name, **kwargs):
            actions.append(name)
            return {"user_id": 123}

        client = SimpleNamespace(call_action=action)

        class Platform:
            __module__ = (
                "astrbot.core.platform.sources.aiocqhttp.aiocqhttp_platform_adapter"
            )

            def get_client(self):
                return client

        platform = Platform()
        scope = "fixture/123/group/456"

        def setup():
            runtime = plugin_runtime(configured, tmp_path, adapter())
            runtime.release_profile = runtime.release_profile.model_copy(
                update={"owned_scope": scope}
            )
            runtime.transport = PluginTextTransport(
                SimpleNamespace(get_platform_inst=lambda _: platform), scope
            )
            return runtime

        old = setup()
        await old.start(deletion_manifest=(), legacy_writers_stopped=True)
        old.transport.mark_failure("ACCOUNT_CHANGED", hard=True)
        await old.close()
        runtime = setup()
        await runtime.start(deletion_manifest=(), legacy_writers_stopped=True)
        assert runtime.transport.blocked and runtime.transport.hard_blocked
        assert not await runtime.recheck_transport()
        assert not actions
        assert await runtime.recheck_transport(administrator=True)
        assert actions == ["get_login_info"] and not runtime.transport.blocked
        assert (
            runtime.repository.connection.execute(
                "SELECT count(*) FROM yy_audit WHERE entity_kind='transport_gate'"
            ).fetchone()[0]
            == 2
        )
        await runtime.close()

    asyncio.run(run())


def test_m1_recheck_merges_and_rejects_later_fault(configured, tmp_path):
    from types import SimpleNamespace
    from astrbot_plugin_yingying_core.adapters.plugin_transport import (
        PluginTextTransport,
    )

    async def run():
        entered, release = asyncio.Event(), asyncio.Event()
        actions = []

        async def action(name, **kwargs):
            actions.append(name)
            entered.set()
            await release.wait()
            return {"user_id": 123}

        client = SimpleNamespace(call_action=action)

        class Platform:
            __module__ = (
                "astrbot.core.platform.sources.aiocqhttp.aiocqhttp_platform_adapter"
            )

            def get_client(self):
                return client

        scope = "fixture/123/group/456"
        runtime = plugin_runtime(configured, tmp_path, adapter())
        runtime.release_profile = runtime.release_profile.model_copy(
            update={"owned_scope": scope}
        )
        platform = Platform()
        runtime.transport = PluginTextTransport(
            SimpleNamespace(get_platform_inst=lambda _: platform), scope
        )
        await runtime.start(deletion_manifest=(), legacy_writers_stopped=True)
        runtime.transport.mark_failure("SEND_UNKNOWN")
        # Empty pump cannot initiate an identity request.
        assert not await runtime.run_next() and not actions
        task = asyncio.create_task(runtime.recheck_transport())
        await entered.wait()
        assert not await runtime.recheck_transport()
        runtime.transport.mark_failure("ACCOUNT_CHANGED", hard=True)
        release.set()
        assert not await task
        assert runtime.transport.blocked and runtime.transport.hard_blocked
        assert actions == ["get_login_info"]
        await runtime.close()

    asyncio.run(run())


def test_m1_http_started_runtime_lost_never_reissues(configured, tmp_path, monkeypatch):
    from astrbot_plugin_yingying_core.adapters import plugin_http

    async def run():
        entered = asyncio.Event()
        release = asyncio.Event()
        submissions = []

        class Response:
            async def __aenter__(self):
                entered.set()
                await release.wait()
                raise AssertionError("abandoned HTTP must not complete")

            async def __aexit__(self, *_):
                return False

        class Client:
            def __init__(self, **kwargs):
                pass

            async def __aenter__(self):
                return self

            async def __aexit__(self, *_):
                return False

            def post(self, *args, **kwargs):
                submissions.append(1)
                return Response()

        monkeypatch.setattr(plugin_http.aiohttp, "ClientSession", Client)
        old = plugin_runtime(configured, tmp_path, adapter())
        await old.start(deletion_manifest=(), legacy_writers_stopped=True)
        first = await ask(old, "lost", "old in-flight")
        with old.repository.transaction() as conn:
            conn.execute(
                "UPDATE yy_jobs SET expires_at=NULL WHERE id=?", (first["job_id"],)
            )
        running = asyncio.create_task(old.run_next())
        await entered.wait()
        assert submissions == [1]
        configured.provider.clock[0] += old.lease_ms + 1
        new = plugin_runtime(configured, tmp_path, adapter())
        await new.start(deletion_manifest=(), legacy_writers_stopped=True, take_over=True)
        db = new.repository.connection
        assert (
            db.execute("SELECT state FROM yy_call_attempts").fetchone()[0] == "unknown"
        )
        calls = fake_http(monkeypatch)
        try:
            await new.run_next()
        except StoreError:
            pass
        assert not calls
        assert db.execute("SELECT count(*) FROM yy_call_attempts").fetchone()[0] == 1
        await ask(new, "new", "fresh input")
        await drain(new)
        assert len(calls) == 1
        running.cancel()
        await asyncio.gather(running, return_exceptions=True)
        await old.close()
        await new.close()

    asyncio.run(run())


@pytest.mark.parametrize("advance_before_http", [True, False])
def test_m1_expiry_around_model_http_never_dispatches_stale_reply(
    configured, tmp_path, monkeypatch, advance_before_http
):
    async def run():
        calls = fake_http(monkeypatch)
        model = adapter()
        original = model.complete

        async def completion(request, session):
            if advance_before_http:
                configured.provider.clock[0] = request.deadline
            result = await original(request, session)
            if not advance_before_http:
                configured.provider.clock[0] = request.deadline
            return result

        model.complete = completion
        runtime = plugin_runtime(configured, tmp_path, model)
        runtime.lease_ms = 300000
        await runtime.start(deletion_manifest=(), legacy_writers_stopped=True)
        await ask(runtime, "expiry", "question")
        try:
            await runtime.run_next()
        except (StoreError, TimeoutError):
            pass
        assert len(calls) == (0 if advance_before_http else 1)
        assert await runtime.send_next() is None
        assert not configured.platform.sent
        if not advance_before_http:
            assert (
                runtime.repository.connection.execute(
                    "SELECT state FROM yy_call_attempts"
                ).fetchone()[0]
                == "settled"
            )
        await runtime.close()

    asyncio.run(run())


def test_m1_recheck_failure_backoff_and_retry(configured, tmp_path):
    from types import SimpleNamespace
    from astrbot_plugin_yingying_core.adapters.plugin_transport import (
        PluginTextTransport,
    )

    async def run():
        actions = []

        async def action(name, **kwargs):
            actions.append(name)
            if len(actions) == 1:
                raise TimeoutError("temporary")
            return {"user_id": 123}

        client = SimpleNamespace(call_action=action)

        class Platform:
            __module__ = (
                "astrbot.core.platform.sources.aiocqhttp.aiocqhttp_platform_adapter"
            )

            def get_client(self):
                return client

        platform = Platform()
        scope = "fixture/123/group/456"
        runtime = plugin_runtime(configured, tmp_path, adapter())
        runtime.lease_ms = 300000
        runtime.release_profile = runtime.release_profile.model_copy(
            update={"owned_scope": scope}
        )
        runtime.transport = PluginTextTransport(
            SimpleNamespace(get_platform_inst=lambda _: platform), scope
        )
        await runtime.start(deletion_manifest=(), legacy_writers_stopped=True)
        runtime.transport.mark_failure("SEND_UNKNOWN")
        assert not await runtime.recheck_transport()
        assert not await runtime.recheck_transport()
        assert len(actions) == 1
        configured.provider.clock[0] += 29999
        assert not await runtime.recheck_transport()
        configured.provider.clock[0] += 1
        assert await runtime.recheck_transport()
        assert len(actions) == 2
        await runtime.close()

    asyncio.run(run())


def test_m1_http_trims_more_than_four_complete_rounds(
    configured, tmp_path, monkeypatch
):
    """Insert one synthetic historical ledger round; retain production HTTP limit."""
    from uuid import uuid4

    async def run():
        calls = fake_http(monkeypatch)
        runtime = plugin_runtime(configured, tmp_path, adapter())
        await runtime.start(deletion_manifest=(), legacy_writers_stopped=True)
        saved = []
        for i in range(4):
            saved.append(await ask(runtime, str(i), f"history-{i}"))
            await drain(runtime)
            configured.platform.outcomes.append(True)
            await runtime.send_next()
        conn = runtime.repository.connection
        original = saved[1]
        oldjob = conn.execute(
            "SELECT * FROM yy_jobs WHERE id=?", (original["job_id"],)
        ).fetchone()
        speech = conn.execute(
            "SELECT * FROM yy_speeches WHERE cause_id=?", (oldjob["dedup_key"],)
        ).fetchone()
        attempt = conn.execute(
            "SELECT * FROM yy_delivery_attempts WHERE speech_id=?", (speech["id"],)
        ).fetchone()
        segment = conn.execute(
            "SELECT * FROM yy_speech_segments WHERE speech_id=?", (speech["id"],)
        ).fetchone()
        request = conn.execute(
            "SELECT * FROM yy_run_requests WHERE job_id=?", (oldjob["id"],)
        ).fetchone()
        evidence = conn.execute(
            "SELECT * FROM yy_evidence WHERE id=?", (original["evidence_id"],)
        ).fetchone()
        new_e, new_j, new_s, new_a = [str(uuid4()) for _ in range(4)]

        def insert_copy(table, row, **updates):
            values = dict(row)
            values.update(updates)
            names = list(values)
            conn.execute(
                "INSERT INTO "
                + table
                + " ("
                + ",".join(names)
                + ") VALUES ("
                + ",".join("?" for _ in names)
                + ")",
                tuple(values.values()),
            )

        with runtime.repository.transaction():
            insert_copy(
                "yy_evidence",
                evidence,
                id=new_e,
                external_id="synthetic-round",
                ingest_seq=conn.execute(
                    "SELECT max(ingest_seq)+1 FROM yy_evidence"
                ).fetchone()[0],
            )
            insert_copy(
                "yy_jobs",
                oldjob,
                id=new_j,
                payload_ref=new_e,
                dedup_key="ingress:" + new_e,
            )
            insert_copy("yy_run_requests", request, job_id=new_j)
            insert_copy("yy_speeches", speech, id=new_s, cause_id="ingress:" + new_e)
            insert_copy("yy_speech_segments", segment, speech_id=new_s)
            insert_copy("yy_delivery_attempts", attempt, id=new_a, speech_id=new_s)
        await ask(runtime, "current", "current")
        await drain(runtime)
        users = [m["content"] for m in calls[-1]["messages"] if m["role"] == "user"]
        assert users == ["history-1", "history-2", "history-3", "history-1", "current"]
        assert [m["role"] for m in calls[-1]["messages"]] == ["system"] + [
            "user",
            "assistant",
        ] * 4 + ["user"]
        assert len(calls) == 5
        await runtime.close()

    asyncio.run(run())


def test_m1_http_input_cap_drops_complete_rounds(configured, tmp_path, monkeypatch):
    async def run():
        calls = fake_http(monkeypatch)
        runtime = plugin_runtime(configured, tmp_path, adapter())
        await runtime.start(deletion_manifest=(), legacy_writers_stopped=True)
        for i in range(4):
            await ask(runtime, str(i), f"round-{i}:" + "x" * 1100)
            await drain(runtime)
            configured.platform.outcomes.append(True)
            await runtime.send_next()
        await ask(runtime, "current", "current")
        await drain(runtime)
        messages = calls[-1]["messages"]
        roles = [m["role"] for m in messages]
        assert roles[0] == "system" and roles[-1] == "user"
        assert len(roles[1:-1]) < 8 and roles[1:-1] == ["user", "assistant"] * (
            len(roles[1:-1]) // 2
        )
        assert messages[-1]["content"] == "current"
        await runtime.close()

    asyncio.run(run())


@pytest.mark.parametrize(
    "other_scope",
    [
        "other/bot/group/A",
        "fixture/other/group/A",
        "fixture/bot/group/B",
        "fixture/bot/private/A",
    ],
)
def test_m1_http_history_isolates_all_scope_components(
    configured, tmp_path, monkeypatch, other_scope
):
    from astrbot_plugin_yingying_core.contracts import Actor

    async def run():
        calls = fake_http(monkeypatch)
        runtime = plugin_runtime(configured, tmp_path, adapter())
        await runtime.start(deletion_manifest=(), legacy_writers_stopped=True)
        await ask(runtime, "old", "secret other scope")
        await drain(runtime)
        configured.platform.outcomes.append(True)
        await runtime.send_next()
        # Fixture-only scope switch tests the shared history query; no production profile changes.
        runtime.release_profile = runtime.release_profile.model_copy(
            update={"owned_scope": other_scope}
        )
        actor = Actor(
            platform_instance=other_scope.split("/")[0],
            account_id="member",
            kind="member",
        )
        await runtime.accept(
            scope=other_scope,
            actor=actor,
            external_id="new",
            text="new scope",
            directed=True,
        )
        await drain(runtime)
        assert [m["content"] for m in calls[-1]["messages"] if m["role"] == "user"] == [
            "new scope"
        ]
        await runtime.close()

    asyncio.run(run())


def test_m1_legacy_claimed_without_expiry_requires_attention(
    configured, tmp_path, monkeypatch
):
    async def run():
        calls = fake_http(monkeypatch)
        old = plugin_runtime(configured, tmp_path, adapter())
        await old.start(deletion_manifest=(), legacy_writers_stopped=True)
        first = await ask(old, "legacy-claimed", "old")
        with old.repository.transaction() as conn:
            conn.execute(
                "UPDATE yy_jobs SET expires_at=NULL WHERE id=?", (first["job_id"],)
            )
        claimed = old.scheduler.claim("old-worker", ttl_ms=30000, kinds=("ingress",))
        assert claimed["id"] == first["job_id"]
        await old.close()
        runtime = plugin_runtime(configured, tmp_path, adapter())
        await runtime.start(deletion_manifest=(), legacy_writers_stopped=True)
        db = runtime.repository.connection
        assert tuple(
            db.execute(
                "SELECT state,reason_code FROM yy_jobs WHERE id=?", (first["job_id"],)
            ).fetchone()
        ) == ("failed", "LEGACY_INPUT_ATTENTION_REQUIRED")
        assert not await runtime.run_next() and not calls
        await ask(runtime, "new", "new question")
        await drain(runtime)
        assert len(calls) == 1
        await runtime.close()

    asyncio.run(run())


def test_m1_recheck_old_runtime_fence_cannot_clear_block(configured, tmp_path):
    from types import SimpleNamespace
    from astrbot_plugin_yingying_core.adapters.plugin_transport import (
        PluginTextTransport,
    )

    async def run():
        entered, release = asyncio.Event(), asyncio.Event()

        async def action(name, **kwargs):
            entered.set()
            await release.wait()
            return {"user_id": 123}

        client = SimpleNamespace(call_action=action)

        class Platform:
            __module__ = (
                "astrbot.core.platform.sources.aiocqhttp.aiocqhttp_platform_adapter"
            )

            def get_client(self):
                return client

        platform = Platform()
        scope = "fixture/123/group/456"

        def setup():
            runtime = plugin_runtime(configured, tmp_path, adapter())
            runtime.release_profile = runtime.release_profile.model_copy(
                update={"owned_scope": scope}
            )
            runtime.transport = PluginTextTransport(
                SimpleNamespace(get_platform_inst=lambda _: platform), scope
            )
            return runtime

        old = setup()
        await old.start(deletion_manifest=(), legacy_writers_stopped=True)
        old.transport.mark_failure("SEND_UNKNOWN")
        task = asyncio.create_task(old.recheck_transport())
        await entered.wait()
        configured.provider.clock[0] += old.lease_ms + 1
        new = setup()
        await new.start(deletion_manifest=(), legacy_writers_stopped=True, take_over=True)
        assert new.transport.blocked
        release.set()
        with pytest.raises(StoreError, match="STALE_EXECUTOR"):
            await task
        assert old.transport.blocked and new.transport.blocked
        await old.close()
        await new.close()

    asyncio.run(run())


def test_m1_old_pending_input_cannot_trigger_recheck(configured, tmp_path, monkeypatch):
    from types import SimpleNamespace
    from astrbot_plugin_yingying_core.adapters.plugin_transport import (
        PluginTextTransport,
    )
    from astrbot_plugin_yingying_core.contracts import Actor

    async def run():
        calls = fake_http(monkeypatch)
        actions = []

        async def action(name, **kwargs):
            actions.append(name)
            return {"user_id": 123}

        client = SimpleNamespace(call_action=action)

        class Platform:
            __module__ = (
                "astrbot.core.platform.sources.aiocqhttp.aiocqhttp_platform_adapter"
            )

            def get_client(self):
                return client

        platform = Platform()
        scope = "fixture/123/group/456"
        actor = Actor(platform_instance="fixture", account_id="member", kind="member")
        runtime = plugin_runtime(configured, tmp_path, adapter())
        runtime.release_profile = runtime.release_profile.model_copy(
            update={"owned_scope": scope}
        )
        runtime.transport = PluginTextTransport(
            SimpleNamespace(get_platform_inst=lambda _: platform), scope
        )
        await runtime.start(deletion_manifest=(), legacy_writers_stopped=True)
        old = await runtime.accept(
            scope=scope,
            actor=actor,
            external_id="old",
            text="old queued",
            directed=True,
        )
        configured.provider.clock[0] += 1
        runtime.transport.mark_failure("SEND_UNKNOWN")
        assert not await runtime.run_next() and not actions
        await runtime.accept(
            scope=scope, actor=actor, external_id="new", text="new", directed=True
        )
        await drain(runtime)
        assert actions == ["get_login_info"] and len(calls) == 1
        assert calls[0]["messages"][-1]["content"] == "new"
        assert (
            runtime.repository.connection.execute(
                "SELECT reason_code FROM yy_jobs WHERE id=?", (old["job_id"],)
            ).fetchone()[0]
            == "PRE_FAULT_INPUT_SUPPRESSED"
        )
        await runtime.close()

    asyncio.run(run())


def test_m1_binding_change_requires_admin_and_preserves_old_unknown(
    configured, tmp_path, monkeypatch
):
    from types import SimpleNamespace
    from astrbot_plugin_yingying_core.adapters.plugin_transport import (
        PluginTextTransport,
    )
    from astrbot_plugin_yingying_core.contracts import Actor

    async def run():
        calls = fake_http(monkeypatch)
        actions = []

        class Client:
            def __init__(self, name):
                self.name = name

            async def call_action(self, action, **kwargs):
                actions.append((self.name, action))
                if action == "get_login_info":
                    if self.name == "A":
                        platform.client = second
                    return {"user_id": 123}
                return {"message_id": 77}

        first, second = Client("A"), Client("B")

        class Platform:
            __module__ = (
                "astrbot.core.platform.sources.aiocqhttp.aiocqhttp_platform_adapter"
            )

            def __init__(self):
                self.client = first

            def get_client(self):
                return self.client

        platform = Platform()
        scope = "fixture/123/group/456"
        actor = Actor(platform_instance="fixture", account_id="member", kind="member")
        runtime = plugin_runtime(configured, tmp_path, adapter())
        runtime.release_profile = runtime.release_profile.model_copy(
            update={"owned_scope": scope}
        )
        runtime.transport = PluginTextTransport(
            SimpleNamespace(get_platform_inst=lambda _: platform), scope
        )
        await runtime.start(deletion_manifest=(), legacy_writers_stopped=True)
        await runtime.accept(
            scope=scope, actor=actor, external_id="old", text="old", directed=True
        )
        await drain(runtime)
        assert (await runtime.send_next())["state"] == "uncertain"
        assert actions == [("A", "get_login_info")] and runtime.transport.hard_blocked
        await runtime.accept(
            scope=scope, actor=actor, external_id="new", text="new", directed=True
        )
        assert not await runtime.run_next()
        assert len(calls) == 1
        assert await runtime.recheck_transport(administrator=True)
        await drain(runtime)
        assert len(calls) == 2
        assert (await runtime.send_next())["state"] == "submitted"
        assert actions == [
            ("A", "get_login_info"),
            ("B", "get_login_info"),
            ("B", "get_login_info"),
            ("B", "send_group_msg"),
        ]
        assert (
            runtime.repository.connection.execute(
                "SELECT count(*) FROM yy_outbox WHERE state='uncertain'"
            ).fetchone()[0]
            == 1
        )
        await runtime.close()

    asyncio.run(run())


def test_m1_recheck_refuses_client_change_during_identity_probe(configured, tmp_path):
    from types import SimpleNamespace
    from astrbot_plugin_yingying_core.adapters.plugin_transport import (
        PluginTextTransport,
    )

    async def run():
        calls = []

        class Client:
            def __init__(self, name):
                self.name = name

            async def call_action(self, name, **kwargs):
                calls.append((self.name, name))
                if self.name == "A":
                    platform.client = second
                return {"user_id": 123}

        first, second = Client("A"), Client("B")

        class Platform:
            __module__ = (
                "astrbot.core.platform.sources.aiocqhttp.aiocqhttp_platform_adapter"
            )

            def __init__(self):
                self.client = first

            def get_client(self):
                return self.client

        platform = Platform()
        scope = "fixture/123/group/456"
        runtime = plugin_runtime(configured, tmp_path, adapter())
        runtime.release_profile = runtime.release_profile.model_copy(
            update={"owned_scope": scope}
        )
        runtime.transport = PluginTextTransport(
            SimpleNamespace(get_platform_inst=lambda _: platform), scope
        )
        await runtime.start(deletion_manifest=(), legacy_writers_stopped=True)
        runtime.transport.mark_failure("SEND_UNKNOWN")
        assert not await runtime.recheck_transport()
        assert runtime.transport.hard_blocked and runtime.transport.blocked
        assert calls == [("A", "get_login_info")]
        await runtime.close()

    asyncio.run(run())
