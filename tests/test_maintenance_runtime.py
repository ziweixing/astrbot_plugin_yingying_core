"""Run persistent maintenance through real scheduling, provider and claim modules."""

import asyncio
import json
import sqlite3

import pytest
from astrbot_plugin_yingying_core.store import StoreError
from test_model_invocation import invocation as invocation
from test_runtime_integration import ACTOR, SCOPE
from test_runtime_integration import configured as configured


def output(configured, source_id=None):
    configured.provider.completion_class.completion_text = json.dumps(
        {
            "claims": [
                {
                    "subject_id": ACTOR.key,
                    "aspect": "偏好",
                    "value": "糖",
                    "support": [{"evidence_id": source_id, "quote": "喜欢糖"}],
                }
            ]
            if source_id
            else [],
            "episodes": [],
            "desire_candidates": [],
        },
        ensure_ascii=False,
    )


async def seed(runtime, external="source", scope=SCOPE, text="记住：我喜欢糖"):
    result = await runtime.accept(
        scope=scope, actor=ACTOR, external_id=external, text=text, directed=False
    )
    await runtime.run_next()
    return result["evidence_id"]


def test_default_disabled_and_explicit_maintenance_budget(configured):
    async def run():
        runtime = configured.create()
        await runtime.start(deletion_manifest=(), legacy_writers_stopped=True)
        await seed(runtime)
        assert (
            runtime.schedule_maintenance() is None
            and not await runtime.run_maintenance_next()
        )
        assert not configured.provider.requests
        await runtime.close()
        with pytest.raises(StoreError, match="INVALID_MAINTENANCE_LIMIT"):
            configured.create(maintenance_limit=30000)

    asyncio.run(run())


def test_durable_extraction_commits_claim_watermark_and_job_without_sending(configured):
    async def run():
        runtime = configured.create(maintenance_limit=10000)
        await runtime.start(deletion_manifest=(), legacy_writers_stopped=True)
        source = await seed(runtime)
        output(configured, source)
        offered = runtime.schedule_maintenance()
        assert offered and runtime.schedule_maintenance() is None
        assert source not in runtime.evidence.retention_candidates(
            before=runtime.clock() + 86400000
        )
        assert await runtime.run_maintenance_next()
        db = runtime.repository.connection
        assert (
            db.execute("SELECT through_id FROM yy_memory_watermarks").fetchone()[0]
            == source
        )
        assert (
            db.execute(
                "SELECT state FROM yy_jobs WHERE id=?", (offered["id"],)
            ).fetchone()[0]
            == "completed"
        )
        assert db.execute("SELECT count(*) FROM yy_claims").fetchone()[0] == 1
        assert (
            db.execute(
                "SELECT settled FROM yy_budget_buckets WHERE category='purpose:consolidate'"
            ).fetchone()[0]
            == 20
        )
        assert db.execute("SELECT count(*) FROM yy_speeches").fetchone()[0] == 0
        assert len(configured.provider.requests) == 1 and not configured.platform.sent
        assert runtime.schedule_maintenance() is None
        await runtime.close()

    asyncio.run(run())


def test_atomic_schedule_and_retry_after_claim_transaction_failure(configured):
    async def run():
        runtime = configured.create(maintenance_limit=10000)
        await runtime.start(deletion_manifest=(), legacy_writers_stopped=True)
        source = await seed(runtime)
        output(configured, source)
        db = runtime.repository.connection
        db.execute(
            "CREATE TEMP TRIGGER fail_prepare BEFORE INSERT ON main.yy_maintenance_requests BEGIN SELECT RAISE(ABORT,'fixture schedule failure'); END"
        )
        with pytest.raises(sqlite3.Error, match="fixture schedule failure"):
            runtime.schedule_maintenance()
        assert not db.execute(
            "SELECT 1 FROM yy_jobs WHERE kind='consolidate'"
        ).fetchone()
        db.execute("DROP TRIGGER fail_prepare")
        job = runtime.schedule_maintenance()
        prepared = db.execute(
            "SELECT prepared_json FROM yy_maintenance_requests"
        ).fetchone()[0]
        db.execute(
            "CREATE TEMP TRIGGER fail_claim BEFORE INSERT ON main.yy_claims BEGIN SELECT RAISE(ABORT,'fixture claim failure'); END"
        )
        with pytest.raises(sqlite3.Error, match="fixture claim failure"):
            await runtime.run_maintenance_next()
        assert not db.execute("SELECT 1 FROM yy_memory_watermarks").fetchone()
        assert (
            db.execute("SELECT state FROM yy_jobs WHERE id=?", (job["id"],)).fetchone()[
                0
            ]
            == "pending"
        )
        assert len(configured.provider.requests) == 1
        # The trigger belongs to the lost connection; recovery must reuse the paid result.
        await runtime.close()
        configured.provider.clock[0] += 501
        resumed = configured.create(maintenance_limit=10000)
        await resumed.start(deletion_manifest=(), legacy_writers_stopped=True)
        assert (
            resumed.repository.connection.execute(
                "SELECT prepared_json FROM yy_maintenance_requests"
            ).fetchone()[0]
            == prepared
        )
        assert await resumed.run_maintenance_next()
        assert len(configured.provider.requests) == 1
        assert (
            resumed.repository.connection.execute(
                "SELECT count(*) FROM yy_claims"
            ).fetchone()[0]
            == 1
        )
        await resumed.close()

    asyncio.run(run())


def test_bad_output_does_not_advance_or_starve_another_scope(configured):
    async def run():
        runtime = configured.create(maintenance_limit=10000)
        await runtime.start(deletion_manifest=(), legacy_writers_stopped=True)
        await seed(runtime)
        runtime.schedule_maintenance()
        configured.provider.completion_class.completion_text = "invalid-json"
        with pytest.raises(StoreError, match="INVALID_MODEL_OUTPUT"):
            await runtime.run_maintenance_next()
        assert runtime.schedule_maintenance() is None
        other = "fixture/bot/group/B"
        await seed(runtime, "other", scope=other)
        output(configured)
        selected = runtime.schedule_maintenance()
        assert selected["scope"] == other
        await runtime.run_maintenance_next()
        assert (
            runtime.repository.connection.execute(
                "SELECT scope FROM yy_memory_watermarks"
            ).fetchone()[0]
            == other
        )
        assert len(configured.provider.requests) == 2
        await runtime.close()

    asyncio.run(run())


def test_deletion_during_maintenance_redacts_prepared_input_and_rejects_result(
    configured,
):
    async def run():
        runtime = configured.create(maintenance_limit=10000)
        await runtime.start(deletion_manifest=(), legacy_writers_stopped=True)
        source = await seed(runtime)
        output(configured, source)
        job = runtime.schedule_maintenance()
        entered, release = asyncio.Event(), asyncio.Event()

        async def wait():
            entered.set()
            await release.wait()

        configured.provider.outcomes.append(wait)
        task = asyncio.create_task(runtime.run_maintenance_next())
        await entered.wait()
        await runtime.evidence.tombstone(
            command_id="delete", evidence_id=source, scope=SCOPE, expected_revision=1
        )
        release.set()
        with pytest.raises(StoreError):
            await task
        db = runtime.repository.connection
        assert (
            db.execute("SELECT prepared_json FROM yy_maintenance_requests").fetchone()[
                0
            ]
            == ""
        )
        assert (
            db.execute("SELECT state FROM yy_jobs WHERE id=?", (job["id"],)).fetchone()[
                0
            ]
            == "cancelled"
        )
        assert not db.execute("SELECT 1 FROM yy_claims").fetchone()
        assert not db.execute("SELECT 1 FROM yy_memory_watermarks").fetchone()
        await runtime.close()

    asyncio.run(run())


def test_runtime_resumes_each_large_message_fragment_until_watermark(configured):
    async def run():
        runtime = configured.create(maintenance_limit=15000)
        await runtime.start(deletion_manifest=(), legacy_writers_stopped=True)
        source = await seed(runtime, text="记住：" + "正文" * 900)
        output(configured)
        count = 0
        while runtime.schedule_maintenance():
            assert await runtime.run_maintenance_next()
            count += 1
            assert count < 10
        assert count > 1
        assert (
            runtime.repository.connection.execute(
                "SELECT through_id FROM yy_memory_watermarks"
            ).fetchone()[0]
            == source
        )
        assert (
            runtime.repository.connection.execute(
                "SELECT count(*) FROM yy_evidence"
            ).fetchone()[0]
            == 1
        )
        assert (
            len(configured.provider.requests) == count and not configured.platform.sent
        )
        await runtime.close()

    asyncio.run(run())


def test_background_maintenance_reserves_interactive_slot_and_shutdown_is_recoverable(
    configured,
):
    async def run():
        runtime = configured.create(maintenance_limit=10000)
        await runtime.start(deletion_manifest=(), legacy_writers_stopped=True)
        await seed(runtime)
        output(configured)
        entered = asyncio.Event()

        async def wait():
            entered.set()
            await asyncio.Event().wait()

        configured.provider.outcomes.append(wait)
        runtime.background = asyncio.create_task(runtime._serve())
        await asyncio.wait_for(entered.wait(), timeout=3)
        await runtime.accept(
            scope="fixture/bot/group/B",
            actor=ACTOR,
            external_id="direct",
            text="hello",
            directed=True,
        )
        for _ in range(300):
            if configured.platform.sent:
                break
            await asyncio.sleep(0.001)
        assert (
            len(configured.platform.sent) == 1
            and len(configured.provider.requests) == 2
        )
        await runtime.close()
        assert not runtime.maintaining
        configured.provider.clock[0] += 501
        resumed = configured.create(maintenance_limit=10000)
        await resumed.start(deletion_manifest=(), legacy_writers_stopped=True)
        with pytest.raises(StoreError):
            await resumed.run_maintenance_next()
        assert len(configured.provider.requests) == 2
        assert (
            resumed.repository.connection.execute(
                "SELECT count(*) FROM yy_model_calls WHERE state='unknown'"
            ).fetchone()[0]
            == 1
        )
        assert not resumed.repository.connection.execute(
            "SELECT 1 FROM yy_memory_watermarks"
        ).fetchone()
        await resumed.close()

    asyncio.run(run())


def test_committed_batch_repeated_job_completion_does_not_repeat_facts_or_http(
    configured, monkeypatch
):
    async def run():
        runtime = configured.create(maintenance_limit=10000)
        await runtime.start(deletion_manifest=(), legacy_writers_stopped=True)
        source = await seed(runtime)
        output(configured, source)
        runtime.schedule_maintenance()
        finish = runtime.scheduler.finish

        def fail(job):
            raise sqlite3.OperationalError("fixture completion lost")

        monkeypatch.setattr(runtime.scheduler, "finish", fail)
        with pytest.raises(sqlite3.Error, match="fixture completion lost"):
            await runtime.run_maintenance_next()
        assert (
            runtime.repository.connection.execute(
                "SELECT revision FROM yy_memory_watermarks"
            ).fetchone()[0]
            == 1
        )
        monkeypatch.setattr(runtime.scheduler, "finish", finish)
        # Final model data can be evicted; the committed batch remains authoritative.
        runtime.repository.connection.execute(
            "UPDATE yy_model_calls SET result_json=NULL,result_expires_at=NULL"
        )
        await runtime.close()
        configured.provider.clock[0] += 300001
        runtime = configured.create()
        await runtime.start(deletion_manifest=(), legacy_writers_stopped=True)
        row = runtime.repository.connection.execute(
            "SELECT state,reason_code FROM yy_jobs WHERE kind='consolidate'"
        ).fetchone()
        assert tuple(row) == ("completed", "BATCH_RECEIPT_RECOVERED")
        assert not await runtime.run_maintenance_next()
        assert len(configured.provider.requests) == 1
        assert (
            runtime.repository.connection.execute(
                "SELECT count(*) FROM yy_claims"
            ).fetchone()[0]
            == 1
        )
        assert (
            runtime.repository.connection.execute(
                "SELECT revision FROM yy_memory_watermarks"
            ).fetchone()[0]
            == 1
        )
        await runtime.close()

    asyncio.run(run())


def test_maintenance_budget_denial_never_reaches_sdk(configured):
    async def run():
        runtime = configured.create(maintenance_limit=1)
        await runtime.start(deletion_manifest=(), legacy_writers_stopped=True)
        await seed(runtime)
        job = runtime.schedule_maintenance()
        with pytest.raises(StoreError):
            await runtime.run_maintenance_next()
        db = runtime.repository.connection
        assert not configured.provider.requests
        assert (
            db.execute("SELECT state FROM yy_jobs WHERE id=?", (job["id"],)).fetchone()[
                0
            ]
            == "failed"
        )
        assert not db.execute("SELECT 1 FROM yy_memory_watermarks").fetchone()
        assert not db.execute("SELECT 1 FROM yy_call_attempts").fetchone()
        await runtime.close()

    asyncio.run(run())


def test_waiting_for_dispatch_does_not_consume_model_timeout(configured):
    async def run():
        runtime = configured.create(maintenance_limit=10000, lease_ms=300000)
        await runtime.start(deletion_manifest=(), legacy_writers_stopped=True)
        source = await seed(runtime)
        output(configured, source)
        job = runtime.schedule_maintenance()
        configured.provider.clock[0] += 120000
        assert await runtime.run_maintenance_next()
        saved = runtime.repository.connection.execute(
            "SELECT prepared_json FROM yy_maintenance_requests WHERE job_id=?",
            (job["id"],),
        ).fetchone()[0]
        assert json.loads(saved)["request"]["deadline"] == runtime.clock() + 60000
        assert len(configured.provider.requests) == 1
        await runtime.close()

    asyncio.run(run())


def test_many_failed_windows_do_not_starve_a_healthy_scope(configured):
    async def run():
        runtime = configured.create(maintenance_limit=10000)
        await runtime.start(deletion_manifest=(), legacy_writers_stopped=True)
        # Failed job fixtures exercise selection; no provider is called for these.
        for number in range(17):
            await seed(runtime, str(number), scope=f"fixture/bot/group/A{number:02d}")
            assert runtime.schedule_maintenance()
            claim = runtime.scheduler.claim("fixture", kinds=("consolidate",))
            runtime.scheduler.end(claim, state="failed", reason="FIXTURE_FAILED_WINDOW")
        healthy = "fixture/bot/group/Z"
        await seed(runtime, "healthy", scope=healthy)
        output(configured)
        assert runtime.schedule_maintenance()["scope"] == healthy
        assert await runtime.run_maintenance_next()
        assert len(configured.provider.requests) == 1
        await runtime.close()

    asyncio.run(run())
