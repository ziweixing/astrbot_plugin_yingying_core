"""Offline regression for KB authorization at the final send boundary."""

import asyncio
from types import SimpleNamespace

import pytest
from astrbot_plugin_yingying_core.adapters.plugin_transport import PluginTextTransport
from astrbot_plugin_yingying_core.assembly_plugin import assemble_plugin_mvp0
from astrbot_plugin_yingying_core.contracts import Actor
from astrbot_plugin_yingying_core.delivery import SpeechRequest
from test_m3_fixed_kb import activate, open_runtime, setup
from test_plugin_mvp0 import fake_http


async def generate(runtime, scope, identity="one"):
    actor = Actor(platform_instance="fixture", account_id="member", kind="member")
    await runtime.accept(
        scope=scope, actor=actor, external_id=identity, text="keyword", directed=True
    )
    assert await runtime.run_next()
    return runtime.repository.connection.execute(
        "SELECT id FROM yy_speeches WHERE cause_id=(SELECT dedup_key FROM yy_jobs WHERE kind='ingress' ORDER BY rowid DESC LIMIT 1)"
    ).fetchone()[0]


def test_queued_revoke_keeps_model_cost_and_blocks_history(tmp_path, monkeypatch):
    async def run():
        runtime, deletions, _, _, p, _, _ = setup(tmp_path)
        sends = []

        async def send(claim, final_check):
            final_check()
            sends.append(claim["speech_id"])
            return True

        runtime.transport = SimpleNamespace(send=send)
        await open_runtime(runtime, deletions)
        await activate(runtime)
        calls = fake_http(monkeypatch)
        sid = await generate(runtime, p.owned_scope)
        db = runtime.repository.connection
        before = [
            tuple(r)
            for r in db.execute("SELECT state,settled_amount FROM yy_reservations")
        ]
        assert before and all(x[0] == "settled" for x in before)
        runtime.fixed_kb.revoke()
        assert await runtime.send_next() is None
        assert not sends and len(calls) == 1
        assert (
            db.execute("SELECT state FROM yy_speeches WHERE id=?", (sid,)).fetchone()[0]
            == "stale"
        )
        assert [
            tuple(r)
            for r in db.execute("SELECT state,settled_amount FROM yy_reservations")
        ] == before
        assert not db.execute(
            "SELECT 1 FROM yy_delivery_attempts WHERE speech_id=?", (sid,)
        ).fetchone()
        await runtime.close()

    asyncio.run(run())


def test_revoke_during_real_transport_identity_check(tmp_path, monkeypatch):
    async def run():
        runtime, deletions, _, _, p, _, _ = setup(tmp_path)
        arrived, proceed = asyncio.Event(), asyncio.Event()
        actions = []

        class Client:
            async def call_action(self, name, **kwargs):
                actions.append(name)
                if name == "get_login_info":
                    arrived.set()
                    await proceed.wait()
                    return {"user_id": 123}
                return {"message_id": 1}

        client = Client()

        class Platform:
            __module__ = (
                "astrbot.core.platform.sources.aiocqhttp.aiocqhttp_platform_adapter"
            )

            def get_client(self):
                return client

        runtime.transport = PluginTextTransport(
            SimpleNamespace(get_platform_inst=lambda _: Platform()), p.owned_scope
        )
        # Binding identity must remain stable across the await.
        platform = Platform()
        runtime.transport.context = SimpleNamespace(
            get_platform_inst=lambda _: platform
        )
        await open_runtime(runtime, deletions)
        await activate(runtime)
        fake_http(monkeypatch)
        sid = await generate(runtime, p.owned_scope)
        task = asyncio.create_task(runtime.send_next())
        await arrived.wait()
        runtime.fixed_kb.revoke()
        proceed.set()
        result = await task
        assert actions == ["get_login_info"]
        assert result["state"] == "failed"
        db = runtime.repository.connection
        assert (
            db.execute(
                "SELECT state FROM yy_delivery_attempts WHERE speech_id=?", (sid,)
            ).fetchone()[0]
            == "failed"
        )
        assert (
            db.execute("SELECT kind FROM yy_delivery_receipts").fetchone()[0]
            == "not_applied"
        )
        assert (
            db.execute(
                "SELECT sent_at FROM yy_delivery_attempts WHERE speech_id=?", (sid,)
            ).fetchone()[0]
            is None
        )
        await runtime.close()

    asyncio.run(run())


def test_restart_reactivation_new_reply_and_ordinary_reply(tmp_path, monkeypatch):
    async def run():
        runtime, deletions, manager, _, p, _, _ = setup(tmp_path)
        await open_runtime(runtime, deletions)
        await activate(runtime)
        fake_http(monkeypatch)
        old = await generate(runtime, p.owned_scope)
        runtime.fixed_kb.revoke()
        await runtime.close()
        runtime, _, deletions, _ = assemble_plugin_mvp0(
            SimpleNamespace(kb_manager=manager), tmp_path / "profile.json"
        )
        await open_runtime(runtime, deletions)
        db = runtime.repository.connection
        assert (
            db.execute("SELECT state FROM yy_speeches WHERE id=?", (old,)).fetchone()[0]
            == "stale"
        )
        assert (
            db.execute(
                "SELECT scope,token FROM yy_speech_kb_dependencies WHERE speech_id=?",
                (old,),
            ).fetchone()[0]
            == p.owned_scope
        )
        batch = runtime.fixed_kb.stage(command_id="stage-again")
        receipt = await runtime.fixed_kb.prepare_activation(batch["id"])
        await runtime.fixed_kb.activate(
            receipt, command_id="activate-again", expected_revision=1
        )
        sends = []

        async def send(claim, final_check):
            final_check()
            sends.append(claim["speech_id"])
            return True

        runtime.transport = SimpleNamespace(send=send)
        runtime.release_speeches.add(old)
        assert await runtime.send_next() is None
        new = await generate(runtime, p.owned_scope, "two")
        assert (await runtime.send_next())["state"] == "submitted"
        assert sends == [new]
        ordinary = runtime.delivery.enqueue(
            SpeechRequest(
                command_id="ordinary",
                scope=p.owned_scope,
                cause_id="ordinary",
                purpose="direct",
                text="ordinary",
                expected_conversation_revision=0,
                expires_at=runtime.clock() + 60000,
            )
        )
        runtime.release_speeches.add(ordinary["id"])
        runtime.fixed_kb.revoke()
        assert (await runtime.send_next())["state"] == "submitted"
        assert sends == [new, ordinary["id"]]
        await runtime.close()

    asyncio.run(run())


@pytest.mark.parametrize("outcome,state", [(True, "submitted"), (None, "uncertain")])
def test_existing_submission_or_unknown_never_replayed(
    tmp_path, monkeypatch, outcome, state
):
    async def run():
        runtime, deletions, _, _, p, _, _ = setup(tmp_path)
        sends = []

        async def send(claim, final_check):
            final_check()
            sends.append(claim["speech_id"])
            return outcome

        runtime.transport = SimpleNamespace(send=send)
        await open_runtime(runtime, deletions)
        await activate(runtime)
        fake_http(monkeypatch)
        sid = await generate(runtime, p.owned_scope)
        assert (await runtime.send_next())["state"] == state
        runtime.fixed_kb.revoke()
        assert (
            runtime.repository.connection.execute(
                "SELECT state FROM yy_speeches WHERE id=?", (sid,)
            ).fetchone()[0]
            == state
        )
        runtime.release_speeches.add(sid)
        assert await runtime.send_next() is None and sends == [sid]
        await runtime.close()

    asyncio.run(run())


def test_missing_persisted_dependency_fails_closed(tmp_path, monkeypatch):
    async def run():
        runtime, deletions, _, _, p, _, _ = setup(tmp_path)
        await open_runtime(runtime, deletions)
        await activate(runtime)
        fake_http(monkeypatch)
        sid = await generate(runtime, p.owned_scope)
        runtime.repository.connection.execute(
            "DELETE FROM yy_speech_kb_dependencies WHERE speech_id=?", (sid,)
        )
        sends = []

        async def send(claim, final_check):
            final_check()
            sends.append(1)
            return True

        runtime.transport = SimpleNamespace(send=send)
        assert (await runtime.send_next())["state"] == "failed"
        assert not sends
        await runtime.close()

    asyncio.run(run())


def test_migration_quarantines_old_kb_queued_but_not_ordinary(tmp_path, monkeypatch):
    async def run():
        runtime, deletions, _, _, p, _, _ = setup(tmp_path)
        await open_runtime(runtime, deletions)
        await activate(runtime)
        fake_http(monkeypatch)
        old = await generate(runtime, p.owned_scope)
        ordinary = runtime.delivery.enqueue(
            SpeechRequest(
                command_id="ordinary-before-upgrade",
                scope=p.owned_scope,
                cause_id="ordinary-before-upgrade",
                purpose="direct",
                text="ordinary",
                expected_conversation_revision=0,
                expires_at=runtime.clock() + 60000,
            )
        )["id"]
        db = runtime.repository.connection
        db.execute("DROP TABLE yy_speech_kb_dependencies")
        db.execute("DELETE FROM yy_schema_migrations WHERE version=23")
        runtime.repository.migrate(now_ms=runtime.clock())
        assert (
            db.execute("SELECT state FROM yy_speeches WHERE id=?", (old,)).fetchone()[0]
            == "stale"
        )
        assert (
            db.execute(
                "SELECT state FROM yy_outbox WHERE payload_ref=?", (old,)
            ).fetchone()[0]
            == "dead"
        )
        assert (
            db.execute(
                "SELECT state FROM yy_speeches WHERE id=?", (ordinary,)
            ).fetchone()[0]
            == "queued"
        )
        assert (
            db.execute(
                "SELECT token FROM yy_speech_kb_dependencies WHERE speech_id=?", (old,)
            )
            .fetchone()[0]
            .startswith("fixed:")
        )
        await runtime.close()

    asyncio.run(run())
