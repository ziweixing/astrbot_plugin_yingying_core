"""Verify disturbance policy with real ingress, delivery, receipts and recovery."""

import asyncio
import hashlib
from types import SimpleNamespace

import pytest
from astrbot_plugin_yingying_core.contracts import Actor, InputEvent, ScopeKey
from astrbot_plugin_yingying_core.delivery import Delivery, Receipt, SpeechRequest
from astrbot_plugin_yingying_core.ingress import Ingress
from astrbot_plugin_yingying_core.memory.payloads import Payloads
from astrbot_plugin_yingying_core.scheduler import Scheduler
from astrbot_plugin_yingying_core.store import Repository, StoreError
from test_model_invocation import invocation as invocation
from test_runtime_integration import configured as configured

SCOPE = str(ScopeKey("fixture", "bot", "group", "A"))
ACTOR = Actor(platform_instance="fixture", account_id="member", kind="member")


@pytest.fixture
def policy(tmp_path):
    repo = Repository(tmp_path / "attention.db")
    repo.migrate(now_ms=0)
    clock = [1793912400000]
    payloads = Payloads(repo, lambda: clock[0])
    ingress = Ingress(repo, lambda: clock[0], payloads=payloads)
    delivery = Delivery(
        repo,
        lambda: clock[0],
        Scheduler(repo, lambda: clock[0]),
        ingress,
        payloads,
        segment_size=4,
    )

    def enqueue(cause, scope=SCOPE, purpose="proactive", text="hello"):
        row = repo.connection.execute(
            "SELECT revision FROM yy_conversations WHERE scope=?", (scope,)
        ).fetchone()
        return delivery.enqueue(
            SpeechRequest(
                command_id="speech:" + scope + cause,
                scope=scope,
                cause_id=cause,
                purpose=purpose,
                text=text,
                expected_conversation_revision=row[0] if row else 0,
                expires_at=clock[0] + 86400000,
            )
        )

    async def reply(key, directed=True, scope=SCOPE):
        text = "explicit response" if directed else "ambient"
        ref = payloads.stage(scope=scope, text=text)
        return await ingress.accept(
            InputEvent(
                command_id=key,
                scope=scope,
                actor=ACTOR,
                kind="message",
                occurred_at=clock[0],
                payload_ref=ref,
                digest=hashlib.sha256(text.encode()).hexdigest(),
                external_message_id=key,
            ),
            directed=directed,
        )

    async def send(
        cause, kind="confirmed", purpose="proactive", scope=SCOPE, text="one"
    ):
        speech = enqueue(cause, scope, purpose, text)
        claim = delivery.claim("fixture", scope=scope)
        if claim:
            await delivery.record_receipt(
                Receipt(
                    command_id="receipt:" + claim["attempt_id"],
                    attempt_id=claim["attempt_id"],
                    scope=scope,
                    kind=kind,
                    occurred_at=clock[0],
                    platform_message_id="platform:" + claim["attempt_id"]
                    if kind == "confirmed"
                    else None,
                )
            )
        return speech, claim

    yield SimpleNamespace(
        repo=repo,
        clock=clock,
        delivery=delivery,
        enqueue=enqueue,
        reply=reply,
        send=send,
    )
    repo.close()


def test_proactive_no_longer_socially_throttled_and_circuit_breaker_scoped(policy):
    async def run():
        p = policy
        gate = p.delivery.attention
        await p.send("first")
        assert gate.reason(SCOPE, "proactive") is None
        assert gate.reason(SCOPE, "direct") is None
        assert gate.reason("fixture/bot/group/B", "proactive") is None
        await p.send("second")
        assert gate.reason(SCOPE, "proactive") is None
        await p.reply("ambient", directed=False)
        assert gate.reason(SCOPE, "proactive") is None
        await p.reply("at", directed=True)
        assert gate.reason(SCOPE, "proactive") is None

        # Technical circuit breaker blocks proactive on tripped scope only; direct & other groups unaffected
        p.delivery.set_proactive_breaker_enabled(True)
        for _ in range(3):
            p.clock[0] += 1000
            p.delivery.record_proactive_outcome(
                SCOPE, succeeded=False, reason="PROACTIVE_REJECTED"
            )
        assert gate.reason(SCOPE, "proactive") == "PROACTIVE_CIRCUIT_OPEN"
        assert gate.reason(SCOPE, "direct") is None
        assert gate.reason("fixture/bot/group/B", "proactive") is None

    asyncio.run(run())


def test_proactive_consecutive_turns_and_breaker_expiry(policy):
    async def run():
        p = policy
        from datetime import datetime, timezone

        start = int(
            datetime(2026, 11, 6, 12, 0, tzinfo=timezone.utc).timestamp() * 1000
        )
        p.clock[0] = start
        for number in range(8):
            p.clock[0] += 60_000
            assert p.delivery.attention.reason(SCOPE, "proactive") is None
            await p.send(str(number))

        p.delivery.set_proactive_breaker_enabled(True)
        for _ in range(3):
            p.clock[0] += 1000
            p.delivery.record_proactive_outcome(
                SCOPE, succeeded=False, reason="PROACTIVE_REJECTED"
            )
        assert p.delivery.attention.reason(SCOPE, "proactive") == "PROACTIVE_CIRCUIT_OPEN"
        p.clock[0] += 300_001
        assert p.delivery.attention.reason(SCOPE, "proactive") is None

    asyncio.run(run())


def test_unknown_claim_recovery_counts_once_segments_and_failed_only_release(policy):
    async def run():
        p = policy
        speech = p.enqueue("multi", text="abcdefgh")
        first = p.delivery.claim("fixture")
        assert p.delivery.attention.reason(SCOPE, "proactive") is None
        p.delivery.recover(abandoned=True)
        with p.repo.transaction() as conn:
            p.delivery.attention.recover(conn)
        assert (
            p.repo.connection.execute(
                "SELECT count(*) FROM yy_speech_admissions"
            ).fetchone()[0]
            == 1
        )
        await p.delivery.record_receipt(
            Receipt(
                command_id="late",
                attempt_id=first["attempt_id"],
                scope=SCOPE,
                kind="confirmed",
                occurred_at=p.clock[0],
                platform_message_id="part1",
            )
        )
        second = p.delivery.claim("fixture")
        assert second["segment_no"] == 1 and second["speech_id"] == speech["id"]
        await p.delivery.record_receipt(
            Receipt(
                command_id="none",
                attempt_id=second["attempt_id"],
                scope=SCOPE,
                kind="not_applied",
                occurred_at=p.clock[0],
            )
        )
        assert p.delivery.attention.reason(SCOPE, "proactive") is None
        other = "fixture/bot/group/B"
        await p.send("failed", kind="not_applied", scope=other)
        assert p.delivery.attention.reason(other, "proactive") is None

    asyncio.run(run())


def test_service_cause_dedup_rate_limit_and_submission_rollback(policy):
    async def run():
        p = policy
        speech, claim = await p.send("service", purpose="service_notification")
        duplicate = p.enqueue("service", purpose="service_notification", text="one")
        assert duplicate["id"] == speech["id"]
        assert (
            p.repo.connection.execute("SELECT count(*) FROM yy_speeches").fetchone()[0]
            == 1
        )
        other, blocked = await p.send("other", purpose="service_notification")
        assert blocked is None
        assert (
            p.repo.connection.execute(
                "SELECT state FROM yy_speeches WHERE id=?", (other["id"],)
            ).fetchone()[0]
            == "queued"
        )
        p.clock[0] += 60000
        assert p.delivery.attention.reason(SCOPE, "service_notification") is None
        p.enqueue("rollback", purpose="service_notification", text="one")
        p.repo.connection.execute(
            "CREATE TEMP TRIGGER fail_attempt BEFORE INSERT ON main.yy_delivery_attempts BEGIN SELECT RAISE(ABORT,'fixture failure'); END"
        )
        with pytest.raises(Exception, match="fixture failure"):
            p.delivery.claim("fixture")
        assert (
            p.repo.connection.execute(
                "SELECT count(*) FROM yy_speech_admissions"
            ).fetchone()[0]
            == 1
        )
        p.repo.connection.execute("DROP TRIGGER fail_attempt")
        assert p.delivery.claim("fixture")

    asyncio.run(run())


def test_runtime_circuit_breaker_blocks_model_and_ambient_does_not_generate(configured):
    async def run():
        p = configured
        runtime = p.create()
        await runtime.start(deletion_manifest=(), legacy_writers_stopped=True)
        runtime.delivery.set_proactive_breaker_enabled(True)
        source = await runtime.accept(
            scope=SCOPE,
            actor=ACTOR,
            external_id="ambient",
            text="ordinary chat",
            directed=False,
        )
        assert await runtime.run_next() and not p.provider.requests
        runtime.offer_proactive(
            scope=SCOPE, cause_id="one", evidence_id=source["evidence_id"]
        )
        await runtime.run_next()
        await runtime.send_next()
        await runtime.run_next()
        count = len(p.provider.requests)
        for _ in range(3):
            p.provider.clock[0] += 1000
            runtime.delivery.record_proactive_outcome(
                SCOPE, succeeded=False, reason="PROACTIVE_REJECTED"
            )
        runtime.offer_proactive(
            scope=SCOPE, cause_id="two", evidence_id=source["evidence_id"]
        )
        assert await runtime.run_next()
        assert len(p.provider.requests) == count
        assert (
            runtime.repository.connection.execute(
                "SELECT reason_code FROM yy_jobs WHERE kind='proactive' AND state='cancelled'"
            ).fetchone()[0]
            == "PROACTIVE_CIRCUIT_OPEN"
        )
        await runtime.accept(
            scope=SCOPE,
            actor=ACTOR,
            external_id="at",
            text="explicit request",
            directed=True,
        )
        await runtime.run_next()
        await runtime.send_next()
        assert len(p.provider.requests) == count + 1
        await runtime.close()

    asyncio.run(run())


def test_two_connections_compete_for_one_scoped_admission(policy):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Barrier

    p = policy
    p.enqueue("race-a", purpose="service_notification", text="one")
    p.enqueue("race-b", purpose="service_notification", text="one")
    barrier = Barrier(2)

    def worker(name):
        repo = Repository(p.repo.path)
        try:
            payloads = Payloads(repo, lambda: p.clock[0])
            ingress = Ingress(repo, lambda: p.clock[0], payloads=payloads)
            delivery = Delivery(
                repo,
                lambda: p.clock[0],
                Scheduler(repo, lambda: p.clock[0]),
                ingress,
                payloads,
            )
            barrier.wait(timeout=3)
            return delivery.claim(name)
        finally:
            repo.close()

    with ThreadPoolExecutor(max_workers=2) as pool:
        first = pool.submit(worker, "first")
        second = pool.submit(worker, "second")
        claims = [first.result(timeout=5), second.result(timeout=5)]
    assert sum(claim is not None for claim in claims) == 1
    assert (
        p.repo.connection.execute(
            "SELECT count(*) FROM yy_delivery_attempts"
        ).fetchone()[0]
        == 1
    )
    assert (
        p.repo.connection.execute(
            "SELECT count(*) FROM yy_speech_admissions"
        ).fetchone()[0]
        == 1
    )


def test_restart_and_legacy_attempt_backfill_preserve_unknown_quota(policy):
    async def run():
        p = policy
        p.enqueue("crash", text="one")
        claim = p.delivery.claim("lost")
        # A schema-10-style fixture has a durable attempt but no admission index.
        with p.repo.transaction() as conn:
            conn.execute("DELETE FROM yy_speech_admissions")
        reopened = Repository(p.repo.path)
        try:
            payloads = Payloads(reopened, lambda: p.clock[0])
            ingress = Ingress(reopened, lambda: p.clock[0], payloads=payloads)
            delivery = Delivery(
                reopened,
                lambda: p.clock[0],
                Scheduler(reopened, lambda: p.clock[0]),
                ingress,
                payloads,
            )
            with reopened.transaction() as conn:
                delivery.attention.recover(conn)
            delivery.recover(abandoned=True)
            assert (
                reopened.connection.execute(
                    "SELECT count(*) FROM yy_speech_admissions"
                ).fetchone()[0]
                == 1
            )
            assert delivery.claim("replacement") is None
            assert (
                reopened.connection.execute(
                    "SELECT state FROM yy_delivery_attempts WHERE id=?",
                    (claim["attempt_id"],),
                ).fetchone()[0]
                == "uncertain"
            )
        finally:
            reopened.close()

    asyncio.run(run())


def test_route_identity_is_immutable_and_breaker_expires(policy):
    async def run():
        p = policy
        p.delivery.set_proactive_breaker_enabled(True)
        for _ in range(3):
            p.clock[0] += 1000
            p.delivery.record_proactive_outcome(
                SCOPE, succeeded=False, reason="PROACTIVE_REJECTED"
            )
        assert p.delivery.attention.reason(SCOPE, "proactive") == "PROACTIVE_CIRCUIT_OPEN"
        p.clock[0] += 300001
        assert p.delivery.attention.reason(SCOPE, "proactive") is None
        await p.reply("immutable", directed=False)
        with pytest.raises(StoreError, match="IDEMPOTENCY_CONFLICT"):
            await p.reply("immutable", directed=True)

    asyncio.run(run())


def test_direct_input_runs_first_without_wiping_pending_proactive_opportunity(configured):
    async def run():
        runtime = configured.create()
        await runtime.start(deletion_manifest=(), legacy_writers_stopped=True)
        source = await runtime.accept(
            scope=SCOPE,
            actor=ACTOR,
            external_id="ambient-before",
            text="ordinary",
            directed=False,
        )
        await runtime.run_next()
        runtime.offer_proactive(
            scope=SCOPE, cause_id="old-opportunity", evidence_id=source["evidence_id"]
        )
        await runtime.accept(
            scope=SCOPE, actor=ACTOR, external_id="new-at", text="direct", directed=True
        )
        assert (
            runtime.repository.connection.execute(
                "SELECT state, reason_code FROM yy_jobs WHERE kind='proactive'"
            ).fetchone()[:]
            == ("pending", None)
        )
        while await runtime.run_next():
            await runtime.send_next()
        assert len(configured.provider.requests) == 2
        assert len(configured.platform.sent) == 2
        assert "direct" in str(configured.provider.requests[0])
        await runtime.close()

    asyncio.run(run())
