"""Exercise core alert admission through the actual runtime outbox and receipts."""

import asyncio
import sqlite3

import pytest
from astrbot_plugin_yingying_core.commitments import CommitmentSpec
from astrbot_plugin_yingying_core.contracts import Actor, RecipientRef
from astrbot_plugin_yingying_core.delivery import Receipt, SpeechRequest
from astrbot_plugin_yingying_core.notifications import CoreAlert, NotificationConfig
from astrbot_plugin_yingying_core.store import StoreError
from pydantic import ValidationError
from test_model_invocation import invocation as invocation
from test_runtime_integration import SCOPE
from test_runtime_integration import configured as configured


def test_untrusted_urgent_labels_and_missing_destinations(configured):
    async def run():
        runtime = configured.create()
        await runtime.start(deletion_manifest=(), legacy_writers_stopped=True)
        alert = CoreAlert(
            category="account_intervention",
            cause_key="account",
            state_key="rev1",
            expires_at=runtime.clock() + 100000,
        )
        with pytest.raises(StoreError, match="UNTRUSTED_CORE_ALERT"):
            runtime.notifications.report(command_id="spoof", alert=alert)
        with pytest.raises(ValidationError):
            SpeechRequest(
                command_id="spoof",
                scope=SCOPE,
                cause_id="account",
                purpose="service_notification",
                text="x",
                expected_conversation_revision=0,
                expires_at=alert.expires_at,
                urgent=True,
            )
        runtime.notifications.verifier = lambda event: True
        saved = runtime.notifications.report(command_id="query-only", alert=alert)
        assert saved["query_only"] and not saved["urgent"]
        assert runtime.notifications.materialize() == 0
        assert await runtime.send_next() is None
        assert not configured.provider.requests and not configured.platform.sent
        await runtime.close()

    asyncio.run(run())


def test_urgent_segments_duplicate_cause_unknown_restart_and_obsolete(configured):
    async def run():
        config = NotificationConfig(management_scope=SCOPE, urgent_enabled=True)
        valid = {"a", "b", "c"}

        def create():
            return configured.create(
                notification_config=config,
                notification_verifier=lambda event: event.cause_key in valid,
                segment_size=10,
                lease_ms=300000,
            )

        runtime = create()
        await runtime.start(deletion_manifest=(), legacy_writers_stopped=True)
        for cause in "abc":
            alert = CoreAlert(
                category="account_intervention",
                cause_key=cause,
                state_key="rev1",
                expires_at=runtime.clock() + 7100000,
            )
            first = runtime.notifications.report(
                command_id="alert:" + cause, alert=alert
            )
            repeated = runtime.notifications.report(
                command_id="repeat:" + cause,
                alert=alert.model_copy(update={"expires_at": alert.expires_at + 1000}),
            )
            assert repeated["id"] == first["id"]
        assert runtime.notifications.materialize() == 3
        assert runtime.notifications.materialize() == 0
        for _ in range(15):
            await runtime.send_next()
        db = runtime.repository.connection
        assert (
            db.execute("SELECT count(*) FROM yy_urgent_admissions").fetchone()[0] == 2
        )
        assert (
            db.execute(
                "SELECT count(*) FROM yy_speeches WHERE state='confirmed'"
            ).fetchone()[0]
            == 2
        )
        assert (
            db.execute("SELECT count(*) FROM yy_speech_admissions").fetchone()[0] == 0
        )
        assert len(configured.platform.sent) > 2
        # An already queued alert must be revalidated when its window opens.
        unsent = db.execute(
            "SELECT cause_key FROM yy_core_alerts n JOIN yy_speeches s ON s.id=n.speech_id WHERE s.state='queued'"
        ).fetchone()[0]
        valid.remove(unsent)
        await runtime.close()
        configured.provider.clock[0] += 3600001
        restored = create()
        await restored.start(deletion_manifest=(), legacy_writers_stopped=True)
        assert await restored.send_next() is None
        assert (
            restored.repository.connection.execute(
                "SELECT count(*) FROM yy_speeches WHERE state='failed'"
            ).fetchone()[0]
            == 1
        )
        assert not configured.provider.requests
        await restored.close()

    asyncio.run(run())


def test_global_and_scoped_limits_count_uncertain_concurrent_submissions(configured):
    async def run():
        config = NotificationConfig(management_scope=SCOPE, urgent_enabled=True)
        runtime = configured.create(
            notification_config=config,
            notification_verifier=lambda event: True,
            lease_ms=300000,
        )
        await runtime.start(deletion_manifest=(), legacy_writers_stopped=True)
        for cause in ("a", "b"):
            runtime.notifications.report(
                command_id=cause,
                alert=CoreAlert(
                    category="account_intervention",
                    cause_key=cause,
                    state_key="v1",
                    expires_at=runtime.clock() + 7100000,
                ),
            )
        for group in ("B", "C", "D"):
            scope = "fixture/bot/group/" + group
            event = await runtime.accept(
                scope=scope,
                actor=Actor(platform_instance="fixture", account_id="bot", kind="bot"),
                external_id="promise:" + group,
                text="我答应交付截图",
                directed=False,
            )
            await runtime.run_next()
            promise = runtime.commitments.register(
                CommitmentSpec(
                    command_id="promise:" + group,
                    scope=scope,
                    recipient=RecipientRef(kind="group", id=scope, scope=scope),
                    deliverable="交付截图",
                    quote="我答应交付截图",
                    source_evidence_id=event["evidence_id"],
                    self_attributed=True,
                )
            )
            runtime.notifications.report(
                command_id="risk:" + group,
                alert=CoreAlert(
                    category="commitment_decision",
                    cause_key=promise["id"],
                    state_key="risk1",
                    source_scope=scope,
                    expires_at=runtime.clock() + 7100000,
                ),
            )
        runtime.notifications.materialize()
        original = configured.platform.send

        async def yielding_send(claim, final_check):
            await asyncio.sleep(0)
            return await original(claim, final_check)

        configured.platform.send = yielding_send
        configured.platform.outcomes[:] = [True] * 5
        for _ in range(8):
            await asyncio.gather(*(runtime.send_next() for _ in range(5)))
        db = runtime.repository.connection
        assert (
            db.execute("SELECT count(*) FROM yy_urgent_admissions").fetchone()[0] == 4
        )
        assert len(configured.platform.sent) == 4
        assert (
            max(
                r[0]
                for r in db.execute(
                    "SELECT count(*) FROM yy_urgent_admissions GROUP BY scope"
                )
            )
            <= 2
        )
        runtime.delivery.recover(abandoned=True)
        await runtime.close()
        restored = configured.create(
            notification_config=config,
            notification_verifier=lambda event: True,
            lease_ms=300000,
        )
        await restored.start(deletion_manifest=(), legacy_writers_stopped=True)
        configured.provider.clock[0] += 60001
        assert await restored.send_next() is None
        assert len(configured.platform.sent) == 4
        assert (
            restored.repository.connection.execute(
                "SELECT count(*) FROM yy_delivery_attempts WHERE state='uncertain'"
            ).fetchone()[0]
            == 4
        )
        assert not configured.provider.requests
        await restored.close()

    asyncio.run(run())


def test_disabled_urgent_falls_back_without_changing_ordinary_or_direct(configured):
    async def run():
        config = NotificationConfig(ordinary_scope=SCOPE)
        runtime = configured.create(
            notification_config=config, notification_verifier=lambda event: True
        )
        await runtime.start(deletion_manifest=(), legacy_writers_stopped=True)
        for cause in ("a", "b"):
            saved = runtime.notifications.report(
                command_id=cause,
                alert=CoreAlert(
                    category="account_intervention",
                    cause_key=cause,
                    state_key="v1",
                    expires_at=runtime.clock() + 100000,
                ),
            )
            assert not saved["urgent"]
        runtime.notifications.materialize()
        await runtime.send_next()
        assert await runtime.send_next() is None
        runtime.delivery.enqueue(
            SpeechRequest(
                command_id="direct",
                scope=SCOPE,
                cause_id="direct",
                purpose="direct",
                text="reply",
                expected_conversation_revision=0,
                expires_at=runtime.clock() + 100000,
            )
        )
        assert (await runtime.send_next())["state"] == "confirmed"
        assert (
            runtime.repository.connection.execute(
                "SELECT count(*) FROM yy_urgent_admissions"
            ).fetchone()[0]
            == 0
        )
        assert not configured.provider.requests
        await runtime.close()

    asyncio.run(run())


def test_urgent_claim_rollback_and_proven_not_applied_release(configured):
    async def run():
        runtime = configured.create(
            notification_config=NotificationConfig(
                management_scope=SCOPE, urgent_enabled=True
            ),
            notification_verifier=lambda event: True,
        )
        await runtime.start(deletion_manifest=(), legacy_writers_stopped=True)
        for cause in "abc":
            runtime.notifications.report(
                command_id=cause,
                alert=CoreAlert(
                    category="account_intervention",
                    cause_key=cause,
                    state_key="v1",
                    expires_at=runtime.clock() + 100000,
                ),
            )
        runtime.notifications.materialize()
        db = runtime.repository.connection
        db.execute(
            "CREATE TEMP TRIGGER reject_attempt BEFORE INSERT ON main.yy_delivery_attempts BEGIN SELECT RAISE(ABORT,'fixture claim rollback'); END"
        )
        with pytest.raises(sqlite3.IntegrityError):
            await runtime.send_next()
        assert (
            db.execute("SELECT count(*) FROM yy_urgent_admissions").fetchone()[0] == 0
        )
        assert (
            db.execute(
                "SELECT count(*) FROM yy_outbox WHERE state='claimed'"
            ).fetchone()[0]
            == 0
        )
        db.execute("DROP TRIGGER reject_attempt")
        configured.platform.outcomes[:] = ["not_applied", "confirmed", "confirmed"]
        for _ in range(3):
            await runtime.send_next()
        assert len(configured.platform.sent) == 3
        assert (
            db.execute(
                "SELECT count(*) FROM yy_delivery_attempts WHERE state='failed'"
            ).fetchone()[0]
            == 1
        )
        assert (
            db.execute(
                "SELECT count(*) FROM yy_delivery_attempts WHERE state='confirmed'"
            ).fetchone()[0]
            == 2
        )
        assert not configured.provider.requests
        await runtime.close()

    asyncio.run(run())


def test_next_segment_flows_once_the_previous_is_submitted(configured):
    async def run():
        runtime = configured.create(segment_size=10, lease_ms=300000)
        await runtime.start(deletion_manifest=(), legacy_writers_stopped=True)
        runtime.delivery.enqueue(
            SpeechRequest(
                command_id="fulltext",
                scope=SCOPE,
                cause_id="fulltext",
                purpose="direct",
                text="开头白。正文第二句在这里。",
                expected_conversation_revision=0,
                expires_at=runtime.clock() + 100000,
            )
        )
        db = runtime.repository.connection
        assert (
            db.execute("SELECT count(*) FROM yy_speech_segments").fetchone()[0] == 2
        )
        # 平台收下第一段（提交回执），第二段随后就能发出。
        configured.platform.outcomes[:] = ["submitted", "submitted"]
        first = await runtime.send_next()
        assert first["state"] == "submitted"
        second = await runtime.send_next()
        assert second["state"] == "submitted"
        assert len(configured.platform.sent) == 2
        # 前段状态不明时，后续段落仍然不放行。
        runtime.delivery.enqueue(
            SpeechRequest(
                command_id="uncertain-marks",
                scope=SCOPE,
                cause_id="uncertain-marks",
                purpose="direct",
                text="这一句会分成两段排队。",
                expected_conversation_revision=0,
                expires_at=runtime.clock() + 100000,
            )
        )
        configured.platform.outcomes[:] = ["unknown"]
        third = await runtime.send_next()
        assert third["state"] == "uncertain"
        assert await runtime.send_next() is None
        assert len(configured.platform.sent) == 3
        await runtime.close()

    asyncio.run(run())


def test_recover_keeps_submitted_attempts_that_carry_message_ids(configured):
    async def run():
        runtime = configured.create(segment_size=10, lease_ms=300000)
        await runtime.start(deletion_manifest=(), legacy_writers_stopped=True)
        runtime.delivery.enqueue(
            SpeechRequest(
                command_id="recoverable",
                scope=SCOPE,
                cause_id="recoverable",
                purpose="direct",
                text="长句分段用来考察恢复逻辑的字数。",
                expected_conversation_revision=0,
                expires_at=runtime.clock() + 900000,
            )
        )

        async def submitted_with_id(claim, final_check):
            final_check()
            configured.platform.sent.append((claim["attempt_id"], claim["text"]))
            return Receipt(
                command_id="platform:" + claim["attempt_id"],
                attempt_id=claim["attempt_id"],
                scope=claim["scope"],
                kind="submitted",
                occurred_at=100,
                platform_message_id="mid:" + claim["attempt_id"],
            )

        configured.platform.send = submitted_with_id
        first = await runtime.send_next()
        assert first["state"] == "submitted"
        # 模拟重启丢租约：带 message_id 的提交不降级为状态不明。
        configured.provider.clock[0] += 300001
        await runtime.close()
        runtime = configured.create(segment_size=10, lease_ms=300000)
        await runtime.start(deletion_manifest=(), legacy_writers_stopped=True)
        runtime.delivery.recover(abandoned=True)
        db = runtime.repository.connection
        outbox = [
            row[0]
            for row in db.execute(
                "SELECT o.state FROM yy_outbox o JOIN yy_speeches s ON s.id=o.payload_ref "
                "WHERE s.cause_id='recoverable' ORDER BY o.segment_no"
            )
        ]
        assert outbox == ["acked", "prepared"]
        segments = [
            row[0]
            for row in db.execute(
                "SELECT state FROM yy_speech_segments ORDER BY segment_no"
            )
        ]
        assert segments[0] == "submitted"
        second = await runtime.send_next()
        assert second["state"] == "submitted"
        assert len(configured.platform.sent) == 2
        await runtime.close()

    asyncio.run(run())
