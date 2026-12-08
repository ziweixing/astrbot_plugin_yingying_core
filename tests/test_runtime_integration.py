"""Real service composition with a mock SDK boundary and simulated platform."""

import asyncio
from types import SimpleNamespace

import pytest
from astrbot_plugin_yingying_core.contracts import Actor, ScopeKey
from astrbot_plugin_yingying_core.delivery import Receipt
from astrbot_plugin_yingying_core.runtime import Runtime
from astrbot_plugin_yingying_core.store import StoreError
from test_model_invocation import invocation as invocation

SCOPE = str(ScopeKey("fixture", "bot", "group", "A"))
ACTOR = Actor(platform_instance="fixture", account_id="member", kind="member")


class Platform:
    def __init__(self):
        self.sent = []
        self.outcomes = []

    async def send(self, claim, final_check):
        final_check()
        self.sent.append((claim["attempt_id"], claim["text"]))
        outcome = self.outcomes.pop(0) if self.outcomes else "confirmed"
        if isinstance(outcome, BaseException):
            raise outcome
        if outcome is True:
            return True
        return Receipt(
            command_id="platform:" + claim["attempt_id"],
            attempt_id=claim["attempt_id"],
            scope=claim["scope"],
            kind=outcome,
            occurred_at=100,
            platform_message_id="platform-id:" + claim["attempt_id"]
            if outcome == "confirmed"
            else None,
        )


@pytest.fixture
def configured(invocation, tmp_path):
    state = invocation
    state.completion_class.tools_call_name = []
    state.completion_class.tools_call_args = []
    state.completion_class.tools_call_ids = []
    platform = Platform()

    async def native_callback(request, gateway):
        # The production injection point delegates to AstrBot's existing runner.
        # This offline runner drives the real gateway and actual Provider bodies.
        return await gateway.invoke(request)

    instances = []

    def create(**updates):
        config = {
            "model_adapter": state.adapter,
            "conversation_runner": native_callback,
            "transport": platform,
            "persona_text": "trusted fixture persona",
            "provider_id": "provider",
            "model": "deepseek-flash",
            "daily_limit": 20000,
            "segment_size": 1000,
            "lease_ms": 30000,
        }
        config.update(updates)
        runtime = Runtime(tmp_path / "runtime.db", lambda: state.clock[0], **config)
        instances.append(runtime)
        return runtime

    yield SimpleNamespace(create=create, platform=platform, provider=state)
    for runtime in instances:
        if runtime.state != "closed":
            asyncio.run(runtime.close())


def test_minimum_closed_loop_real_modules_and_receipt_evidence(configured):
    async def run():
        runtime = configured.create()
        with pytest.raises(StoreError, match="RUNTIME_NOT_READY"):
            runtime.payloads.stage(scope=SCOPE, text="not admitted")
        await runtime.start(deletion_manifest=(), legacy_writers_stopped=True)
        first = await runtime.accept(
            directed=True,
            scope=SCOPE,
            actor=ACTOR,
            external_id="message-1",
            text="hello",
        )
        duplicate = await runtime.accept(
            directed=True,
            scope=SCOPE,
            actor=ACTOR,
            external_id="message-1",
            text="hello",
        )
        assert (
            duplicate["duplicate"] and first["evidence_id"] == duplicate["evidence_id"]
        )
        assert await runtime.run_next()
        receipt = await runtime.send_next()
        assert receipt["state"] == "confirmed" and receipt["evidence_id"]
        assert configured.platform.sent[0][1] == "fixture reply"
        assert len(configured.provider.requests) == 1
        db = runtime.repository.connection
        assert (
            db.execute("SELECT state FROM yy_model_calls").fetchone()[0] == "completed"
        )
        assert (
            db.execute(
                "SELECT settled FROM yy_budget_buckets WHERE category='total'"
            ).fetchone()[0]
            == 20
        )
        assert (
            db.execute("SELECT count(*) FROM yy_delivery_receipts").fetchone()[0] == 1
        )
        assert (
            db.execute(
                "SELECT count(*) FROM yy_evidence WHERE kind='tool_result'"
            ).fetchone()[0]
            == 1
        )
        assert (
            await runtime.run_next()
        )  # Durable receipt event is consumed without LLM.
        assert not await runtime.run_next()
        assert len(configured.provider.requests) == 1
        await runtime.close()

    asyncio.run(run())


def test_submission_is_not_confirmation_and_timeout_never_retries(configured):
    async def run():
        runtime = configured.create(lease_ms=90000)
        await runtime.start(deletion_manifest=(), legacy_writers_stopped=True)
        await runtime.accept(
            directed=True, scope=SCOPE, actor=ACTOR, external_id="m", text="hello"
        )
        await runtime.run_next()
        configured.platform.outcomes = [True]
        result = await runtime.send_next()
        assert result["state"] == "submitted" and result["confirmed_segments"] == 0
        assert await runtime.send_next() is None
        configured.provider.clock[0] += 30001
        assert runtime.delivery.recover() == 1
        assert (
            runtime.repository.connection.execute(
                "SELECT state FROM yy_speeches"
            ).fetchone()[0]
            == "uncertain"
        )
        assert await runtime.send_next() is None
        assert len(configured.platform.sent) == 1
        await runtime.close()

    asyncio.run(run())


def test_partial_segments_timeout_and_late_confirmation(configured):
    async def run():
        runtime = configured.create(segment_size=7)
        await runtime.start(deletion_manifest=(), legacy_writers_stopped=True)
        await runtime.accept(
            directed=True, scope=SCOPE, actor=ACTOR, external_id="m", text="hello"
        )
        await runtime.run_next()
        configured.platform.outcomes = [
            "confirmed",
            TimeoutError("lost platform response"),
        ]
        assert (await runtime.send_next())["state"] == "submitted"
        assert (await runtime.send_next())["state"] == "uncertain"
        assert await runtime.send_next() is None
        attempt = runtime.repository.connection.execute(
            "SELECT id FROM yy_delivery_attempts WHERE state='uncertain'"
        ).fetchone()[0]
        late = Receipt(
            command_id="late",
            attempt_id=attempt,
            scope=SCOPE,
            kind="confirmed",
            occurred_at=101,
            platform_message_id="late-id",
        )
        result = await runtime.delivery.record_receipt(late)
        assert result["state"] == "confirmed" and result["confirmed_segments"] == 2
        assert await runtime.delivery.record_receipt(late) == result
        read = Receipt(
            command_id="read",
            attempt_id=attempt,
            scope=SCOPE,
            kind="read",
            occurred_at=102,
            platform_message_id="late-id",
        )
        await runtime.delivery.record_receipt(read)
        assert runtime.repository.connection.execute(
            "SELECT state,read_at FROM yy_speeches"
        ).fetchone()[:] == ("confirmed", 102)
        assert len(configured.platform.sent) == 2
        await runtime.close()

    asyncio.run(run())


def test_direct_input_preempts_proactive_generation_without_double_send(configured):
    async def run():
        runtime = configured.create()
        await runtime.start(deletion_manifest=(), legacy_writers_stopped=True)
        original = await runtime.accept(
            directed=True, scope=SCOPE, actor=ACTOR, external_id="old", text="old topic"
        )
        # The original ingress has been locally handled; create an independent opportunity.
        job = runtime.scheduler.claim("local-observer")
        runtime.scheduler.finish(job)
        first = runtime.offer_proactive(
            scope=SCOPE, cause_id="completion-1", evidence_id=original["evidence_id"]
        )
        configured.provider.clock[0] += 1
        assert runtime.offer_proactive(
            scope=SCOPE, cause_id="completion-1", evidence_id=original["evidence_id"]
        )["duplicate"]
        entered = asyncio.Event()

        async def wait():
            entered.set()
            await asyncio.Event().wait()

        configured.provider.outcomes.append(wait)
        proactive = asyncio.create_task(runtime.run_next())
        await entered.wait()
        assert await runtime.send_next() is None
        await runtime.accept(
            directed=True,
            scope=SCOPE,
            actor=ACTOR,
            external_id="at",
            text="direct @ question",
        )
        assert proactive.cancelled()
        assert runtime.repository.connection.execute(
            "SELECT state,reason_code FROM yy_jobs WHERE id=?", (first["id"],)
        ).fetchone()[:] == ("cancelled", "PREEMPTED")
        assert await runtime.run_next()
        assert (await runtime.send_next())["state"] == "confirmed"
        assert (
            runtime.repository.connection.execute(
                "SELECT count(*) FROM yy_speeches WHERE purpose='proactive'"
            ).fetchone()[0]
            == 0
        )
        assert len(configured.platform.sent) == 1
        assert len(configured.provider.requests) == 2
        await runtime.close()

    asyncio.run(run())


def test_claim_crash_restart_keeps_uncertain_and_fences_old_executor(configured):
    async def run():
        old = configured.create()
        await old.start(deletion_manifest=(), legacy_writers_stopped=True)
        await old.accept(
            directed=True, scope=SCOPE, actor=ACTOR, external_id="m", text="hello"
        )
        await old.run_next()
        claimed = old.delivery.claim(old.owner)
        old.delivery.validate_claim(claimed)
        with pytest.raises(StoreError, match="RESOURCE_BUSY"):
            contender = configured.create()
            await contender.start(deletion_manifest=(), legacy_writers_stopped=True)
        await contender.close()
        configured.provider.clock[0] += 30001
        with pytest.raises(StoreError, match="RESOURCE_BUSY"):
            still_held = configured.create()
            await still_held.start(deletion_manifest=(), legacy_writers_stopped=True)
        await still_held.close()
        restored = configured.create()
        await restored.start(deletion_manifest=(), legacy_writers_stopped=True, take_over=True)
        with pytest.raises(StoreError, match="STALE_EXECUTOR"):
            old.delivery.validate_claim(claimed)
        assert (
            restored.repository.connection.execute(
                "SELECT state FROM yy_outbox"
            ).fetchone()[0]
            == "uncertain"
        )
        assert await restored.send_next() is None
        late = Receipt(
            command_id="reconciled",
            attempt_id=claimed["attempt_id"],
            scope=SCOPE,
            kind="confirmed",
            occurred_at=configured.provider.clock[0],
            platform_message_id="known-platform-id",
        )
        assert (await restored.delivery.record_receipt(late))["state"] == "confirmed"
        assert configured.platform.sent == []
        assert len(configured.provider.requests) == 1
        await old.close()
        await restored.close()

    asyncio.run(run())


def test_startup_deletion_gate_precedes_retrieval_model_and_sending(
    configured, tmp_path
):
    from astrbot_plugin_yingying_core.context import ContextRequest

    async def run():
        original = configured.create()
        await original.start(deletion_manifest=(), legacy_writers_stopped=True)
        source = await original.accept(
            directed=True,
            scope=SCOPE,
            actor=ACTOR,
            external_id="private",
            text="PRIVATE_RESTORE_CANARY",
        )
        await original.run_next()
        request_json = original.repository.connection.execute(
            "SELECT request_json FROM yy_run_requests"
        ).fetchone()[0]
        backup = tmp_path / "restored.db"
        original.repository.backup(backup)
        await original.evidence.tombstone(
            command_id="delete",
            scope=SCOPE,
            evidence_id=source["evidence_id"],
            expected_revision=1,
        )
        manifest = tuple(
            dict(row)
            for row in original.repository.connection.execute(
                "SELECT * FROM yy_deletions"
            )
        )
        await original.close()
        configured.provider.clock[0] += 30001
        # The restored copy contains old bodies, queued speech and cached model output.
        restored = Runtime(
            backup,
            lambda: configured.provider.clock[0],
            model_adapter=configured.provider.adapter,
            conversation_runner=None,
            transport=configured.platform,
            persona_text="fixture persona",
            provider_id="provider",
            model="deepseek-flash",
            daily_limit=20000,
        )
        entered, release = asyncio.Event(), asyncio.Event()
        replay = restored.evidence.replay_deletions

        async def wait_replay(entries):
            entered.set()
            await release.wait()
            return await replay(entries)

        restored.evidence.replay_deletions = wait_replay
        startup = asyncio.create_task(
            restored.start(deletion_manifest=manifest, legacy_writers_stopped=True)
        )
        await entered.wait()
        with pytest.raises(StoreError, match="RUNTIME_NOT_READY"):
            restored.context.build(
                ContextRequest(
                    purpose="chat",
                    scope=SCOPE,
                    actor=ACTOR,
                    topic="private",
                    input_cap=4000,
                    persona_version="v",
                    system_prompt="fixture",
                    state_revision=0,
                    current_message={"role": "user", "content": "hello"},
                )
            )
        with pytest.raises(StoreError, match="RUNTIME_NOT_READY"):
            from astrbot_plugin_yingying_core.contracts import ModelRequest

            await restored.gateway.invoke(
                ModelRequest.model_validate_json(request_json)
            )
        with pytest.raises(StoreError, match="RUNTIME_NOT_READY"):
            await restored.send_next()
        release.set()
        await startup
        assert (
            restored.repository.connection.execute(
                "SELECT text FROM yy_payloads"
            ).fetchone()[0]
            == ""
        )
        assert (
            restored.repository.connection.execute(
                "SELECT result_json FROM yy_model_calls"
            ).fetchone()[0]
            is None
        )
        assert restored.repository.connection.execute(
            "SELECT status,request_json FROM yy_run_requests"
        ).fetchone()[:] == ("redacted", "")
        assert await restored.send_next() is None
        assert configured.platform.sent == []
        await restored.close()

    asyncio.run(run())


def test_sending_excludes_generation_and_shutdown_retains_uncertain(configured):
    async def run():
        runtime = configured.create()
        await runtime.start(deletion_manifest=(), legacy_writers_stopped=True)
        await runtime.accept(
            directed=True, scope=SCOPE, actor=ACTOR, external_id="first", text="hello"
        )
        await runtime.run_next()
        entered = asyncio.Event()

        async def blocked(claim, check):
            check()
            entered.set()
            await asyncio.Event().wait()

        configured.platform.send = blocked
        sender = asyncio.create_task(runtime.send_next())
        await entered.wait()
        await runtime.accept(
            directed=True,
            scope=SCOPE,
            actor=ACTOR,
            external_id="second",
            text="direct input",
        )
        assert await runtime.run_next()
        assert len(configured.provider.requests) == 1
        assert await runtime.send_next() is None
        assert runtime.repository.connection.execute(
            "SELECT state FROM yy_jobs WHERE state='pending'"
        ).fetchone()
        await runtime.close()
        assert sender.cancelled()
        resumed = configured.create()
        await resumed.start(deletion_manifest=(), legacy_writers_stopped=True)
        assert (
            resumed.repository.connection.execute(
                "SELECT state FROM yy_speeches"
            ).fetchone()[0]
            == "uncertain"
        )
        assert await resumed.send_next() is None
        await resumed.close()

    asyncio.run(run())


def test_background_lifecycle_processes_input_and_closes_all_tasks(configured):
    async def run():
        runtime = configured.create()
        await runtime.start(
            deletion_manifest=(), legacy_writers_stopped=True, background=True
        )
        for _ in range(5):
            await asyncio.sleep(0)
        assert not configured.provider.requests
        await runtime.accept(
            directed=True,
            scope=SCOPE,
            actor=ACTOR,
            external_id="background",
            text="hello",
        )
        for _ in range(100):
            if configured.platform.sent:
                break
            await asyncio.sleep(0.001)
        assert len(configured.platform.sent) == 1
        await runtime.close()
        assert runtime.background.done() and not runtime.sending and not runtime.active

    asyncio.run(run())


def test_unhandled_background_error_reports_failed_runtime(configured, monkeypatch, caplog):
    from astrbot_plugin_yingying_core.settings_view import SettingsView

    async def run():
        runtime = configured.create()
        await runtime.start(deletion_manifest=(), legacy_writers_stopped=True)

        async def broken_pump():
            raise RuntimeError("private request content")

        monkeypatch.setattr(runtime, "_pump", broken_pump)
        runtime.background = asyncio.create_task(runtime._serve())
        try:
            await asyncio.wait_for(runtime.background, timeout=1)
            view = SettingsView(
                SimpleNamespace(config={"enabled": True}, lifecycle_error=None, runtime=runtime)
            )
            assert view._runtime_status() == {
                "enabled": True,
                "state": "failed",
                "error": "RUNTIME_BACKGROUND_FAILED",
            }
            with pytest.raises(StoreError, match="RUNTIME_NOT_READY"):
                runtime.require_ready()
            assert "Yingying background stopped: RuntimeError" in caplog.text
            assert "private request content" not in caplog.text
        finally:
            await runtime.close()

    asyncio.run(run())


def test_runtime_native_scope_accounts_intermediate_tool_round(configured):
    from astrbot_plugin_yingying_core.adapters.native_scope import NativeModelScope
    from astrbot_plugin_yingying_core.contracts import ModelResult

    async def run():
        state = configured.provider

        async def native_driver(request, gateway):
            controller = NativeModelScope(
                gateway,
                scope=request.packet.scope,
                root_task=request.root_task,
                run_id=request.command_id,
                provider_id=request.provider_id,
                model=request.model,
                input_est=request.packet.token_estimate,
                output_cap=request.output_cap,
                deadline=request.deadline,
                binder=state.adapter.bind_session,
            )
            with controller.bind():
                # Simulate the native runner's own tool loop; no real tool is executed.
                state.completion_class.tools_call_name = ["fixture.read"]
                state.completion_class.tools_call_args = [{}]
                state.completion_class.tools_call_ids = ["tool-1"]
                first = await state.provider.text_chat(
                    prompt=None,
                    contexts=list(request.packet.messages),
                    model=request.model,
                    max_tokens=request.output_cap,
                )
                assert first.tools_call_name == ["fixture.read"]
                history = list(request.packet.messages) + [
                    {
                        "role": "assistant",
                        "content": None,
                        "reasoning_content": "protocol",
                        "tool_calls": [
                            {
                                "id": "tool-1",
                                "type": "function",
                                "function": {"name": "fixture.read", "arguments": "{}"},
                            }
                        ],
                    },
                    {
                        "role": "tool",
                        "tool_call_id": "tool-1",
                        "content": "simulated result",
                    },
                ]
                state.completion_class.tools_call_name = []
                state.completion_class.tools_call_args = []
                state.completion_class.tools_call_ids = []
                final = await state.provider.text_chat(
                    prompt=None,
                    contexts=history,
                    model=request.model,
                    max_tokens=request.output_cap,
                )
            assert state.boundary.attempt_observer.get() is None
            calls = gateway.repository.connection.execute(
                "SELECT id FROM yy_model_calls WHERE root_task_id=?",
                (request.root_task,),
            ).fetchall()
            attempts = gateway.repository.connection.execute(
                "SELECT id FROM yy_call_attempts"
            ).fetchall()
            return ModelResult(
                call_id=calls[-1][0],
                content=final.completion_text,
                tool_calls=(),
                usage={"total_tokens": 40},
                attempt_ids=tuple(row[0] for row in attempts),
            )

        runtime = configured.create(conversation_runner=native_driver)
        await runtime.start(deletion_manifest=(), legacy_writers_stopped=True)
        await runtime.accept(
            directed=True,
            scope=SCOPE,
            actor=ACTOR,
            external_id="native-loop",
            text="hello",
        )
        await runtime.run_next()
        assert (await runtime.send_next())["state"] == "confirmed"
        assert len(state.requests) == 2
        db = runtime.repository.connection
        assert (
            db.execute(
                "SELECT settled FROM yy_budget_buckets WHERE category='total'"
            ).fetchone()[0]
            == 40
        )
        assert (
            db.execute(
                "SELECT count(*) FROM yy_model_calls WHERE state='completed'"
            ).fetchone()[0]
            == 2
        )
        assert len(configured.platform.sent) == 1
        await runtime.close()

    asyncio.run(run())


def test_unaccounted_runner_output_cannot_enter_send_queue(configured):
    from astrbot_plugin_yingying_core.contracts import ModelResult

    async def run():
        async def unaccounted(request, gateway):
            return ModelResult(
                call_id="fabricated", content="unaccounted", usage={}, attempt_ids=()
            )

        runtime = configured.create(conversation_runner=unaccounted)
        await runtime.start(deletion_manifest=(), legacy_writers_stopped=True)
        await runtime.accept(
            directed=True,
            scope=SCOPE,
            actor=ACTOR,
            external_id="unaccounted",
            text="hello",
        )
        with pytest.raises(StoreError, match="UNMANAGED_PROVIDER"):
            await runtime.run_next()
        assert not runtime.repository.connection.execute(
            "SELECT 1 FROM yy_speeches"
        ).fetchone()
        assert await runtime.send_next() is None
        await runtime.close()

    asyncio.run(run())


def test_background_reserves_interactive_capacity_across_conversations(configured):
    async def run():
        state = configured.provider
        entered, release = asyncio.Event(), asyncio.Event()

        async def blocked():
            entered.set()
            await release.wait()

        state.outcomes.append(blocked)
        runtime = configured.create()
        await runtime.start(deletion_manifest=(), legacy_writers_stopped=True)
        first = await runtime.accept(
            directed=True, scope=SCOPE, actor=ACTOR, external_id="seed", text="seed"
        )
        # Seed is evidence for an opportunity, not a second direct generation.
        with runtime.repository.transaction() as conn:
            conn.execute("UPDATE yy_jobs SET state='completed'")
        runtime.offer_proactive(
            scope=SCOPE, cause_id="opportunity", evidence_id=first["evidence_id"]
        )
        runtime.background = asyncio.create_task(runtime._serve())
        await asyncio.wait_for(entered.wait(), timeout=2)
        other = str(ScopeKey("fixture", "bot", "group", "B"))
        await runtime.accept(
            directed=True, scope=other, actor=ACTOR, external_id="direct", text="hello"
        )
        for _ in range(200):
            if configured.platform.sent:
                break
            await asyncio.sleep(0.001)
        assert len(configured.platform.sent) == 1
        assert (
            runtime.repository.connection.execute(
                "SELECT scope FROM yy_speeches WHERE state='confirmed'"
            ).fetchone()[0]
            == other
        )
        assert not release.is_set() and len(state.requests) == 2
        release.set()
        await runtime.close()

    asyncio.run(run())


def test_runtime_links_source_and_receipt_evidence_against_retention(configured):
    from astrbot_plugin_yingying_core.memory.links import scan_orphans

    async def run():
        runtime = configured.create()
        await runtime.start(deletion_manifest=(), legacy_writers_stopped=True)
        source = await runtime.accept(
            directed=True,
            scope=SCOPE,
            actor=ACTOR,
            external_id="retention",
            text="hello",
        )
        await runtime.run_next()
        receipt = await runtime.send_next()
        db = runtime.repository.connection
        assert not scan_orphans(db)
        for evidence_id in (source["evidence_id"], receipt["evidence_id"]):
            assert db.execute(
                "SELECT 1 FROM yy_evidence_links WHERE owner_kind='speech' AND evidence_id=?",
                (evidence_id,),
            ).fetchone()
        assert db.execute(
            "SELECT 1 FROM yy_evidence_links WHERE owner_kind='model_call' AND evidence_id=?",
            (source["evidence_id"],),
        ).fetchone()
        # Consume the receipt job; references alone must protect these roots.
        await runtime.run_next()
        assert not {source["evidence_id"], receipt["evidence_id"]} & set(
            runtime.evidence.retention_candidates(
                before=runtime.clock() + 40 * 24 * 60 * 60 * 1000
            )
        )
        await runtime.close()

    asyncio.run(run())
