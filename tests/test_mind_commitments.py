"""Verify ordinary desire choices and promises through real delivery receipts."""

import asyncio

import pytest
from astrbot_plugin_yingying_core.commitments import CommitmentSpec
from astrbot_plugin_yingying_core.contracts import EvidenceRef, RecipientRef
from astrbot_plugin_yingying_core.delivery import Receipt, SpeechRequest
from astrbot_plugin_yingying_core.mind import DesireProposal, MindSignal
from astrbot_plugin_yingying_core.store import StoreError
from pydantic import ValidationError
from test_model_invocation import invocation as invocation
from test_runtime_integration import ACTOR, SCOPE
from test_runtime_integration import configured as configured


async def source(runtime, text="请记住这次约定"):
    result = await runtime.accept(
        scope=SCOPE, actor=ACTOR, external_id="source", text=text, directed=False
    )
    await runtime.run_next()
    return EvidenceRef(id=result["evidence_id"], revision=1)


def test_desire_empty_internal_and_new_condition_review_is_not_repeated(configured):
    async def run():
        runtime = configured.create()
        await runtime.start(deletion_manifest=(), legacy_writers_stopped=True)
        assert (
            runtime.mind.propose(
                MindSignal(
                    command_id="empty", scope="internal/yingying", origin="exploratory"
                )
            )
            == []
        )
        ref = await source(runtime)
        proposal = DesireProposal(
            topic_key="video",
            text="想看看建筑视频",
            reconsider_on=("availability",),
            conditions={"availability": "busy"},
        )
        desire = runtime.mind.propose(
            MindSignal(
                command_id="propose",
                scope=SCOPE,
                evidence_refs=(ref,),
                proposals=(proposal,),
            )
        )[0]
        later = runtime.mind.transition(
            command_id="later",
            scope=SCOPE,
            desire_id=desire["id"],
            expected_revision=1,
            state="later",
            reason="resource",
        )
        no = runtime.mind.reconsider(
            command_id="same",
            scope=SCOPE,
            desire_id=desire["id"],
            expected_revision=later["revision"],
            changes={"availability": "busy"},
        )
        assert not no["changed"]
        changed = runtime.mind.reconsider(
            command_id="free",
            scope=SCOPE,
            desire_id=desire["id"],
            expected_revision=later["revision"],
            changes={"availability": "free"},
        )
        assert changed["changed"] and changed["state"] == "later"
        no = runtime.mind.reconsider(
            command_id="same-free",
            scope=SCOPE,
            desire_id=desire["id"],
            expected_revision=changed["revision"],
            changes={"availability": "free"},
        )
        assert not no["changed"]
        assert (
            runtime.repository.connection.execute(
                "SELECT count(*) FROM yy_jobs WHERE kind='mind_review'"
            ).fetchone()[0]
            == 1
        )
        with pytest.raises(StoreError, match="INVALID_TRANSITION"):
            runtime.mind.transition(
                command_id="bad-avoid",
                scope=SCOPE,
                desire_id=desire["id"],
                expected_revision=changed["revision"],
                state="avoid",
                reason="resource",
            )
        avoided = runtime.mind.transition(
            command_id="avoid",
            scope=SCOPE,
            desire_id=desire["id"],
            expected_revision=changed["revision"],
            state="avoid",
        )
        revived = runtime.mind.reconsider(
            command_id="new-condition",
            scope=SCOPE,
            desire_id=desire["id"],
            expected_revision=avoided["revision"],
            changes={"availability": "weekend"},
        )
        assert revived["state"] == "spark" and not configured.provider.requests
        await runtime.close()

    asyncio.run(run())


def test_desires_cannot_attach_other_scope_evidence(configured):
    async def run():
        runtime = configured.create()
        await runtime.start(deletion_manifest=(), legacy_writers_stopped=True)
        ref = await source(runtime)
        with pytest.raises(StoreError, match="SCOPE_DENIED"):
            runtime.mind.propose(
                MindSignal(
                    command_id="other",
                    scope="fixture/bot/group/B",
                    evidence_refs=(ref,),
                    proposals=(DesireProposal(topic_key="x", text="x"),),
                )
            )
        assert not runtime.repository.connection.execute(
            "SELECT 1 FROM yy_desires"
        ).fetchone()
        await runtime.close()

    asyncio.run(run())


def test_promise_submission_unknown_confirmation_restart_and_deadline(configured):
    async def run():
        runtime = configured.create()
        await runtime.start(deletion_manifest=(), legacy_writers_stopped=True)
        configured.provider.completion_class.completion_text = (
            "我答应1000毫秒后交付截图"
        )
        await runtime.accept(
            scope=SCOPE,
            actor=ACTOR,
            external_id="source",
            text="请在1000毫秒后给我截图",
            directed=True,
        )
        await runtime.run_next()
        speech = runtime.repository.connection.execute(
            "SELECT id FROM yy_speeches"
        ).fetchone()[0]
        due = runtime.clock() + 1000
        spec = CommitmentSpec(
            self_attributed=True,
            command_id="promise",
            scope=SCOPE,
            recipient=RecipientRef(kind="person", id=ACTOR.key, scope=SCOPE),
            deliverable="交付截图",
            quote="我答应1000毫秒后交付截图",
            due_at=due,
            source_speech_id=speech,
        )
        promise = runtime.commitments.register(spec)
        assert promise["state"] == "pending_delivery"
        configured.platform.outcomes.append(True)
        assert (await runtime.send_next())["state"] == "submitted"
        runtime.delivery.recover(abandoned=True)
        runtime.commitments.recover()
        assert (
            runtime.repository.connection.execute(
                "SELECT state FROM yy_commitments"
            ).fetchone()[0]
            == "pending_delivery"
        )
        with pytest.raises(StoreError, match="DELIVERY_UNRESOLVED"):
            runtime.commitments.discard_unsent(
                command_id="cancel-unknown",
                scope=SCOPE,
                commitment_id=promise["id"],
                expected_revision=1,
            )
        attempt = runtime.repository.connection.execute(
            "SELECT id FROM yy_delivery_attempts"
        ).fetchone()[0]
        await runtime.delivery.record_receipt(
            Receipt(
                command_id="confirmed",
                attempt_id=attempt,
                scope=SCOPE,
                kind="confirmed",
                occurred_at=runtime.clock(),
                platform_message_id="realistic-id",
            )
        )
        assert (
            runtime.repository.connection.execute(
                "SELECT state FROM yy_commitments"
            ).fetchone()[0]
            == "active"
        )
        await runtime.close()
        configured.provider.clock[0] += 2000
        resumed = configured.create()
        await resumed.start(deletion_manifest=(), legacy_writers_stopped=True)
        row = resumed.repository.connection.execute(
            "SELECT * FROM yy_commitments"
        ).fetchone()
        assert (
            row["due_at"] == due
            and row["timezone"] == "Asia/Shanghai"
            and row["state"] == "active"
        )
        risks = resumed.commitments.check_due()
        assert risks[0]["state"] == "overdue"
        assert (
            len(configured.provider.requests) == 1
            and len(configured.platform.sent) == 1
        )
        await resumed.close()

    asyncio.run(run())


def test_promise_owner_attribution_null_deadline_and_deleted_source(configured):
    async def run():
        runtime = configured.create()
        await runtime.start(deletion_manifest=(), legacy_writers_stopped=True)
        ref = await source(runtime, text="我答应交付截图")
        with pytest.raises(StoreError, match="NOT_SELF_DECLARATION"):
            runtime.commitments.register(
                CommitmentSpec(
                    self_attributed=True,
                    command_id="not-yingying",
                    scope=SCOPE,
                    recipient=RecipientRef(kind="person", id=ACTOR.key, scope=SCOPE),
                    deliverable="交付截图",
                    quote="我答应交付截图",
                    source_evidence_id=ref.id,
                )
            )
        speech = runtime.delivery.enqueue(
            SpeechRequest(
                command_id="draft",
                scope=SCOPE,
                cause_id="draft",
                purpose="direct",
                text="我答应交付截图",
                expected_conversation_revision=1,
                expires_at=runtime.clock() + 60000,
                evidence_refs=(ref,),
            )
        )
        promise = runtime.commitments.register(
            CommitmentSpec(
                self_attributed=True,
                command_id="self-promise",
                scope=SCOPE,
                recipient=RecipientRef(kind="person", id=ACTOR.key, scope=SCOPE),
                deliverable="交付截图",
                quote="我答应交付截图",
                source_speech_id=speech["id"],
            )
        )
        assert promise["state"] == "pending_delivery"
        assert (
            runtime.repository.connection.execute(
                "SELECT due_at FROM yy_commitments"
            ).fetchone()[0]
            is None
        )
        await runtime.evidence.tombstone(
            command_id="delete", evidence_id=ref.id, scope=SCOPE, expected_revision=1
        )
        row = runtime.repository.connection.execute(
            "SELECT * FROM yy_commitments"
        ).fetchone()
        assert (
            row["id"] == promise["id"]
            and row["state"] == "pending_delivery"
            and row["deliverable"] == ""
            and row["source_invalidated"] == 1
        )
        with pytest.raises(ValidationError):
            CommitmentSpec(
                self_attributed=True,
                command_id="zero-date",
                scope=SCOPE,
                recipient=RecipientRef(kind="person", id=ACTOR.key, scope=SCOPE),
                deliverable="x",
                quote="x",
                source_speech_id=speech["id"],
                due_at=0,
            )
        await runtime.close()

    asyncio.run(run())


def test_unclear_quote_stays_candidate_even_after_platform_confirmation(configured):
    async def run():
        runtime = configured.create()
        await runtime.start(deletion_manifest=(), legacy_writers_stopped=True)
        ref = await source(runtime)
        speech = runtime.delivery.enqueue(
            SpeechRequest(
                command_id="quoted",
                scope=SCOPE,
                cause_id="quoted",
                purpose="direct",
                text="她提到“我答应交付截图”",
                expected_conversation_revision=1,
                expires_at=runtime.clock() + 60000,
                evidence_refs=(ref,),
            )
        )
        promise = runtime.commitments.register(
            CommitmentSpec(
                command_id="unclear",
                scope=SCOPE,
                recipient=RecipientRef(kind="person", id=ACTOR.key, scope=SCOPE),
                deliverable="交付截图",
                quote="我答应交付截图",
                due_at=runtime.clock() + 1,
                source_speech_id=speech["id"],
            )
        )
        assert promise["state"] == "candidate"
        await runtime.send_next()
        configured.provider.clock[0] += 2
        risks = runtime.commitments.check_due()
        assert (
            risks[0]["state"] == "candidate"
            and risks[0]["reason_code"] == "CANDIDATE_REVIEW_DUE"
        )
        assert (
            runtime.repository.connection.execute(
                "SELECT state FROM yy_commitments"
            ).fetchone()[0]
            == "candidate"
        )
        await runtime.close()

    asyncio.run(run())


def test_confirmation_and_promise_activation_rollback_and_receipt_replay(configured):
    import sqlite3

    async def run():
        runtime = configured.create()
        await runtime.start(deletion_manifest=(), legacy_writers_stopped=True)
        ref = await source(runtime)
        speech = runtime.delivery.enqueue(
            SpeechRequest(
                command_id="atomic",
                scope=SCOPE,
                cause_id="atomic",
                purpose="direct",
                text="我答应交付截图",
                expected_conversation_revision=1,
                expires_at=runtime.clock() + 60000,
                evidence_refs=(ref,),
            )
        )
        runtime.commitments.register(
            CommitmentSpec(
                self_attributed=True,
                command_id="atomic-promise",
                scope=SCOPE,
                recipient=RecipientRef(kind="person", id=ACTOR.key, scope=SCOPE),
                deliverable="交付截图",
                quote="我答应交付截图",
                source_speech_id=speech["id"],
            )
        )
        db = runtime.repository.connection
        db.execute(
            "CREATE TEMP TRIGGER fail_activation BEFORE UPDATE ON main.yy_commitments WHEN NEW.state='active' BEGIN SELECT RAISE(ABORT,'fixture promise activation failure'); END"
        )
        with pytest.raises(sqlite3.Error, match="fixture promise activation failure"):
            await runtime.send_next()
        assert (
            db.execute("SELECT state FROM yy_commitments").fetchone()[0]
            == "pending_delivery"
        )
        assert db.execute("SELECT state FROM yy_speeches").fetchone()[0] == "queued"
        assert db.execute("SELECT state FROM yy_outbox").fetchone()[0] == "claimed"
        assert len(configured.platform.sent) == 1
        db.execute("DROP TRIGGER fail_activation")
        # Replay the durable inbound receipt, not the platform write.
        assert await runtime.run_next()
        assert db.execute("SELECT state FROM yy_commitments").fetchone()[0] == "active"
        assert len(configured.platform.sent) == 1
        await runtime.close()

    asyncio.run(run())


def test_known_unannounced_expired_draft_can_be_discarded_without_erasing_ledger(
    configured,
):
    async def run():
        runtime = configured.create()
        await runtime.start(deletion_manifest=(), legacy_writers_stopped=True)
        ref = await source(runtime)
        speech = runtime.delivery.enqueue(
            SpeechRequest(
                command_id="expiry",
                scope=SCOPE,
                cause_id="expiry",
                purpose="direct",
                text="我答应交付截图",
                expected_conversation_revision=1,
                expires_at=runtime.clock() + 1,
                evidence_refs=(ref,),
            )
        )
        promise = runtime.commitments.register(
            CommitmentSpec(
                self_attributed=True,
                command_id="expiry-promise",
                scope=SCOPE,
                recipient=RecipientRef(kind="person", id=ACTOR.key, scope=SCOPE),
                deliverable="交付截图",
                quote="我答应交付截图",
                source_speech_id=speech["id"],
            )
        )
        configured.provider.clock[0] += 2
        assert await runtime.send_next() is None
        assert (
            runtime.commitments.discard_unsent(
                command_id="discard",
                scope=SCOPE,
                commitment_id=promise["id"],
                expected_revision=1,
            )["state"]
            == "cancelled"
        )
        assert (
            runtime.repository.connection.execute(
                "SELECT count(*) FROM yy_commitments"
            ).fetchone()[0]
            == 1
        )
        assert not configured.platform.sent
        await runtime.close()

    asyncio.run(run())
