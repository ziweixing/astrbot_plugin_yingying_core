"""Offline recovery of failed windows; no real HTTP or production database."""

import asyncio
import json

import pytest

from astrbot_plugin_yingying_core.store import StoreError
from test_m2_plugin_memory import create
from test_model_invocation import invocation as invocation
from test_plugin_mvp0 import configured as configured, fake_http
from test_runtime_integration import ACTOR, SCOPE


def test_failed_window_explicit_recovery_preserves_ledger_and_unblocks_new_evidence(
    configured, tmp_path, monkeypatch
):
    async def run():
        runtime = create(configured, tmp_path)
        await runtime.start(deletion_manifest=(), legacy_writers_stopped=True)
        first = await runtime.accept(
            scope=SCOPE,
            actor=ACTOR,
            external_id="old",
            text="记住：我喜欢糖",
            directed=True,
        )
        failed = runtime.schedule_maintenance()
        calls = fake_http(monkeypatch, response_content="")
        with pytest.raises(StoreError, match="INVALID_MODEL_OUTPUT"):
            await runtime.run_maintenance_next()
        db = runtime.repository.connection
        old = dict(
            db.execute("SELECT * FROM yy_jobs WHERE id=?", (failed["id"],)).fetchone()
        )
        await runtime.accept(
            scope=SCOPE,
            actor=ACTOR,
            external_id="new",
            text="记住：我喜欢茶",
            directed=True,
        )
        assert runtime.schedule_maintenance() is None
        assert len(calls) == 1
        args = dict(
            failed_job_id=failed["id"],
            expected_revision=old["revision"],
            command_id="approved-once",
            operator_id="local-admin",
        )
        with pytest.raises(StoreError, match="ADMIN_CAPABILITY_REQUIRED"):
            runtime.recover_failed_maintenance(**args, capability=object())
        cap = runtime.maintenance_recovery_capability
        retry = runtime.recover_failed_maintenance(**args, capability=cap)
        assert runtime.recover_failed_maintenance(**args, capability=cap) == retry
        assert len(calls) == 1  # authorization itself performs no HTTP
        with pytest.raises(StoreError, match="MAINTENANCE_RECOVERY_ALREADY_REQUESTED"):
            runtime.recover_failed_maintenance(
                **{**args, "command_id": "another"}, capability=cap
            )
        response = json.dumps({"claims": [], "episodes": [], "desire_candidates": []})
        next_calls = fake_http(monkeypatch, response_content=response)
        assert await runtime.run_maintenance_next()
        assert len(next_calls) == 1
        assert (
            dict(
                db.execute(
                    "SELECT * FROM yy_jobs WHERE id=?", (failed["id"],)
                ).fetchone()
            )
            == old
        )
        assert (
            db.execute(
                "SELECT through_id FROM yy_memory_watermarks WHERE scope=?", (SCOPE,)
            ).fetchone()[0]
            == first["evidence_id"]
        )
        assert runtime.recover_failed_maintenance(**args, capability=cap) == retry
        assert runtime.schedule_maintenance() is not None  # new evidence can progress
        await runtime.close()

    asyncio.run(run())


def test_recovery_rejects_deleted_source_and_unsettled_call(
    configured, tmp_path, monkeypatch
):
    async def run():
        runtime = create(configured, tmp_path)
        await runtime.start(deletion_manifest=(), legacy_writers_stopped=True)
        first = await runtime.accept(
            scope=SCOPE,
            actor=ACTOR,
            external_id="old",
            text="记住：我喜欢糖",
            directed=True,
        )
        job = runtime.schedule_maintenance()
        fake_http(monkeypatch, response_content="")
        with pytest.raises(StoreError, match="INVALID_MODEL_OUTPUT"):
            await runtime.run_maintenance_next()
        db = runtime.repository.connection
        revision = db.execute(
            "SELECT revision FROM yy_jobs WHERE id=?", (job["id"],)
        ).fetchone()[0]
        args = dict(
            failed_job_id=job["id"],
            expected_revision=revision,
            command_id="retry",
            operator_id="admin",
            capability=runtime.maintenance_recovery_capability,
        )
        db.execute(
            "UPDATE yy_call_attempts SET state='unknown' WHERE call_id IN (SELECT id FROM yy_model_calls WHERE root_task_id=?)",
            (job["id"],),
        )
        with pytest.raises(StoreError, match="MAINTENANCE_RECOVERY_UNSETTLED"):
            runtime.recover_failed_maintenance(**args)
        db.execute(
            "UPDATE yy_call_attempts SET state='settled' WHERE call_id IN (SELECT id FROM yy_model_calls WHERE root_task_id=?)",
            (job["id"],),
        )
        await runtime.evidence.tombstone(
            command_id="delete",
            evidence_id=first["evidence_id"],
            scope=SCOPE,
            expected_revision=1,
        )
        with pytest.raises(StoreError):
            runtime.recover_failed_maintenance(**args)
        assert not db.execute("SELECT 1 FROM yy_maintenance_recoveries").fetchone()
        await runtime.close()

    asyncio.run(run())


def test_empty_response_preserves_safe_finish_diagnostics_and_usage(
    configured, tmp_path, monkeypatch
):
    from astrbot_plugin_yingying_core.adapters import plugin_http

    class Response:
        status = 200
        content = None

        def __init__(self):
            self.content = self

        async def __aenter__(self):
            return self

        async def __aexit__(self, *_):
            pass

        async def read(self, _):
            return json.dumps(
                {
                    "model": "deepseek-flash",
                    "usage": {
                        "total_tokens": 700,
                        "completion_tokens": 600,
                        "completion_tokens_details": {"reasoning_tokens": 590},
                    },
                    "choices": [
                        {
                            "finish_reason": "length",
                            "message": {"role": "assistant", "content": ""},
                        }
                    ],
                }
            ).encode()

    class Client:
        def __init__(self, **_):
            pass

        async def __aenter__(self):
            return self

        async def __aexit__(self, *_):
            pass

        def post(self, *_args, **_kwargs):
            return Response()

    async def run():
        monkeypatch.setattr(plugin_http.aiohttp, "ClientSession", Client)
        runtime = create(configured, tmp_path)
        await runtime.start(deletion_manifest=(), legacy_writers_stopped=True)
        await runtime.accept(
            scope=SCOPE,
            actor=ACTOR,
            external_id="empty",
            text="记住：我喜欢糖",
            directed=True,
        )
        job = runtime.schedule_maintenance()
        with pytest.raises(StoreError, match="INVALID_MODEL_OUTPUT"):
            await runtime.run_maintenance_next()
        db = runtime.repository.connection
        row = db.execute(
            "SELECT finish_reason,content_empty,reasoning_tokens,output_cap FROM yy_maintenance_diagnostics"
        ).fetchone()
        assert tuple(row) == ("length", 1, 590, 600)
        assert (
            db.execute(
                "SELECT settled FROM yy_budget_buckets WHERE category='purpose:consolidate'"
            ).fetchone()[0]
            == 700
        )
        assert (
            db.execute("SELECT state FROM yy_jobs WHERE id=?", (job["id"],)).fetchone()[
                0
            ]
            == "failed"
        )
        assert not db.execute("SELECT 1 FROM yy_claims").fetchone()
        await runtime.close()

    asyncio.run(run())


def test_each_failed_retry_needs_new_authorization_and_success_unblocks_chain(
    configured, tmp_path, monkeypatch
):
    async def run():
        runtime = create(configured, tmp_path)
        await runtime.start(deletion_manifest=(), legacy_writers_stopped=True)
        await runtime.accept(
            scope=SCOPE,
            actor=ACTOR,
            external_id="first",
            text="记住：我喜欢糖",
            directed=True,
        )
        original = runtime.schedule_maintenance()
        fake_http(monkeypatch, response_content="")
        with pytest.raises(StoreError, match="INVALID_MODEL_OUTPUT"):
            await runtime.run_maintenance_next()
        db = runtime.repository.connection

        def request(job_id, command):
            revision = db.execute(
                "SELECT revision FROM yy_jobs WHERE id=?", (job_id,)
            ).fetchone()[0]
            return runtime.recover_failed_maintenance(
                failed_job_id=job_id,
                expected_revision=revision,
                command_id=command,
                operator_id="admin",
                capability=runtime.maintenance_recovery_capability,
            )

        retry = request(original["id"], "first-retry")
        with pytest.raises(StoreError, match="INVALID_MODEL_OUTPUT"):
            await runtime.run_maintenance_next()
        await runtime.accept(
            scope=SCOPE,
            actor=ACTOR,
            external_id="second",
            text="记住：我喜欢茶",
            directed=True,
        )
        assert runtime.schedule_maintenance() is None
        next_retry = request(retry["id"], "second-retry")
        assert next_retry["id"] != retry["id"]
        fake_http(
            monkeypatch,
            response_content=json.dumps(
                {"claims": [], "episodes": [], "desire_candidates": []}
            ),
        )
        assert await runtime.run_maintenance_next()
        assert runtime.schedule_maintenance() is not None
        assert (
            db.execute(
                "SELECT count(*) FROM yy_jobs WHERE kind='consolidate' AND state='failed'"
            ).fetchone()[0]
            == 2
        )
        await runtime.close()

    asyncio.run(run())


def test_official_deepseek_maintenance_disables_thinking_but_chat_does_not(
    configured, tmp_path, monkeypatch
):
    from astrbot_plugin_yingying_core.adapters import plugin_http
    from astrbot_plugin_yingying_core.adapters.plugin_http import (
        HTTPBinding,
        PluginHTTPAdapter,
    )

    requests = []

    class Response:
        status = 200

        def __init__(self):
            self.content = self

        async def __aenter__(self):
            return self

        async def __aexit__(self, *_):
            pass

        async def read(self, _):
            return json.dumps(
                {
                    "model": "deepseek-flash",
                    "usage": {"total_tokens": 30},
                    "choices": [
                        {
                            "finish_reason": "stop",
                            "message": {
                                "role": "assistant",
                                "content": json.dumps(
                                    {
                                        "claims": [],
                                        "episodes": [],
                                        "desire_candidates": [],
                                    }
                                ),
                            },
                        }
                    ],
                }
            ).encode()

    class Client:
        def __init__(self, **_):
            pass

        async def __aenter__(self):
            return self

        async def __aexit__(self, *_):
            pass

        def post(self, _endpoint, **kwargs):
            requests.append(kwargs["json"])
            return Response()

    async def run():
        monkeypatch.setattr(plugin_http.aiohttp, "ClientSession", Client)
        runtime = create(configured, tmp_path)
        runtime.gateway.adapter = PluginHTTPAdapter(
            HTTPBinding(
                "provider",
                "deepseek-flash",
                "https://api.deepseek.com/chat/completions",
                "fixture-key",
                10,
            ),
            memory_enabled=True,
        )
        await runtime.start(deletion_manifest=(), legacy_writers_stopped=True)
        await runtime.accept(
            scope=SCOPE,
            actor=ACTOR,
            external_id="mode-test",
            text="记住：我喜欢糖",
            directed=True,
        )
        job = runtime.schedule_maintenance()
        assert await runtime.run_maintenance_next()
        stored = json.loads(
            runtime.repository.connection.execute(
                "SELECT prepared_json FROM yy_maintenance_requests WHERE job_id=?",
                (job["id"],),
            ).fetchone()[0]
        )
        assert stored["request"]["parameters"]["thinking"] == "disabled"
        assert requests[0]["thinking"] == {"type": "disabled"}
        assert requests[0]["max_tokens"] == 4096
        assert stored["request"]["output_cap"] == 4096
        assert await runtime.run_next()
        assert "thinking" not in requests[1]
        await runtime.close()

    asyncio.run(run())


def test_one_shot_profile_runs_only_selected_recovery(
    configured, tmp_path, monkeypatch
):
    async def run():
        runtime = create(configured, tmp_path)
        await runtime.start(deletion_manifest=(), legacy_writers_stopped=True)
        await runtime.accept(
            scope=SCOPE,
            actor=ACTOR,
            external_id="old",
            text="记住：我喜欢糖",
            directed=True,
        )
        failed = runtime.schedule_maintenance()
        fake_http(monkeypatch, response_content="")
        with pytest.raises(StoreError, match="INVALID_MODEL_OUTPUT"):
            await runtime.run_maintenance_next()
        revision = runtime.repository.connection.execute(
            "SELECT revision FROM yy_jobs WHERE id=?", (failed["id"],)
        ).fetchone()[0]
        runtime.release_profile = runtime.release_profile.model_copy(
            update={
                "version": "mvp0-plugin-qq-v1",
                "maintenance_recovery_once": failed["id"],
            }
        )
        recovery = runtime.recover_failed_maintenance(
            failed_job_id=failed["id"],
            expected_revision=revision,
            command_id="once",
            operator_id="admin",
            capability=runtime.maintenance_recovery_capability,
        )
        other = runtime.scheduler.offer(
            command_id="other",
            scope=SCOPE,
            kind="consolidate",
            dedup_key="other",
            payload_ref="other",
            priority=1,
            due_at=runtime.clock(),
        )
        calls = fake_http(
            monkeypatch,
            response_content=json.dumps(
                {"claims": [], "episodes": [], "desire_candidates": []}
            ),
        )
        assert runtime.schedule_maintenance() is None
        assert await runtime.run_maintenance_next()
        assert len(calls) == 1
        assert (
            runtime.repository.connection.execute(
                "SELECT state FROM yy_jobs WHERE id=?", (recovery["id"],)
            ).fetchone()[0]
            == "completed"
        )
        assert (
            runtime.repository.connection.execute(
                "SELECT state FROM yy_jobs WHERE id=?", (other["id"],)
            ).fetchone()[0]
            == "pending"
        )
        assert not await runtime.run_maintenance_next()
        assert len(calls) == 1
        await runtime.close()

    asyncio.run(run())


def test_one_shot_lifecycle_does_not_repeat_after_restart(
    configured, tmp_path, monkeypatch
):
    from unittest.mock import AsyncMock
    from astrbot_plugin_yingying_core.adapters.plugin_http import (
        HTTPBinding,
        PluginHTTPAdapter,
    )
    from astrbot_plugin_yingying_core.adapters.plugin_runner import PluginConversationRunner
    from astrbot_plugin_yingying_core.adapters.qq_event_transport import QQEventRegistry, QQEventTransport
    from test_lifecycle import plugin_class

    async def run():
        old = create(configured, tmp_path)
        await old.start(deletion_manifest=(), legacy_writers_stopped=True)
        await old.accept(
            scope=SCOPE,
            actor=ACTOR,
            external_id="old",
            text="\u8bb0\u4f4f\uff1a\u6211\u559c\u6b22\u7cd6",
            directed=True,
        )
        ingress = old.scheduler.claim("fixture", kinds=("ingress",))
        old.scheduler.end(ingress, state="cancelled", reason="FIXTURE")
        failed = old.schedule_maintenance()
        fake_http(monkeypatch, response_content="")
        with pytest.raises(StoreError, match="INVALID_MODEL_OUTPUT"):
            await old.run_maintenance_next()
        selected = old.release_profile.model_copy(
            update={
                "version": "mvp0-plugin-qq-v1",
                "maintenance_recovery_once": failed["id"],
            }
        )
        await old.close()

        def build():
            adapter = PluginHTTPAdapter(
                HTTPBinding(
                    "provider",
                    "deepseek-flash",
                    "https://fixture.example/v1/chat/completions",
                    "fixture-key",
                    10,
                ),
                memory_enabled=True,
                continuous_release=True,
            )
            registry = QQEventRegistry(lambda: configured.provider.clock[0], 128)
            return configured.create(
                model_adapter=adapter,
                conversation_runner=PluginConversationRunner(
                    selected.max_http_attempts
                ),
                release_profile=selected,
                maintenance_limit=selected.memory_maintenance_limit,
                segment_size=4096,
                event_registry=registry,
                transport=QQEventTransport(object(), registry),
            )

        calls = fake_http(
            monkeypatch,
            response_content=json.dumps(
                {"claims": [], "episodes": [], "desire_candidates": []}
            ),
        )
        for _ in range(2):
            runtime = build()
            plugin = plugin_class()(None, {"enabled": True})
            plugin.bind_runtime(
                runtime,
                object(),
                deletion_manifest=(),
                legacy_writer_probe=AsyncMock(return_value=True),
            )
            await plugin.initialize()
            for _ in range(150):
                row = runtime.repository.connection.execute(
                    "SELECT state FROM yy_jobs WHERE id IN (SELECT recovery_job_id FROM yy_maintenance_recoveries WHERE failed_job_id=?)",
                    (failed["id"],),
                ).fetchone()
                if row and row[0] == "completed":
                    break
                await asyncio.sleep(0.01)
            assert row and row[0] == "completed"
            assert len(calls) == 1
            await plugin.terminate()
        assert len(calls) == 1

    asyncio.run(run())
