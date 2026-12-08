"""Verify ADR-T08 audience ownership and lossless pre-contract migration."""

import asyncio
import json
import sqlite3
from pathlib import Path

import pytest
from astrbot_plugin_yingying_core.commitments import CommitmentSpec
from astrbot_plugin_yingying_core.contracts import Actor, EvidenceRef, RecipientRef
from astrbot_plugin_yingying_core.delivery import SpeechRequest
from astrbot_plugin_yingying_core.store import Repository, StoreError
from pydantic import ValidationError
from test_model_invocation import invocation as invocation
from test_runtime_integration import ACTOR, SCOPE
from test_runtime_integration import configured as configured


def test_group_ref_requires_exact_group_scope():
    with pytest.raises(ValidationError):
        RecipientRef(kind="group", id=ACTOR.key, scope=SCOPE)
    with pytest.raises(ValidationError):
        RecipientRef(
            kind="group", id="fixture/bot/private/A", scope="fixture/bot/private/A"
        )
    with pytest.raises(ValidationError):
        RecipientRef(kind="person", id="昵称", scope=SCOPE)


def test_same_declaration_multiple_people_group_and_cancellation(configured):
    async def run():
        runtime = configured.create()
        await runtime.start(deletion_manifest=(), legacy_writers_stopped=True)
        other = Actor(platform_instance="fixture", account_id="other", kind="member")
        for actor in (ACTOR, other):
            await runtime.accept(
                scope=SCOPE,
                actor=actor,
                external_id=actor.key,
                text="约定",
                directed=False,
            )
            await runtime.run_next()
        speech = runtime.delivery.enqueue(
            SpeechRequest(
                command_id="declare",
                scope=SCOPE,
                cause_id="declare",
                purpose="direct",
                text="我答应交付完整截图",
                expected_conversation_revision=2,
                expires_at=runtime.clock() + 10000,
            )
        )
        await runtime.send_next()

        def spec(command, recipient, **updates):
            return CommitmentSpec(
                command_id=command,
                scope=SCOPE,
                recipient=recipient,
                deliverable="交付完整截图",
                quote="我答应交付完整截图",
                source_speech_id=speech["id"],
                self_attributed=True,
                **updates,
            )

        first = runtime.commitments.register(
            spec("first", RecipientRef(kind="person", id=ACTOR.key, scope=SCOPE))
        )
        second = runtime.commitments.register(
            spec("second", RecipientRef(kind="person", id=other.key, scope=SCOPE))
        )
        group_ref = RecipientRef(kind="group", id=SCOPE, scope=SCOPE)
        group = runtime.commitments.register(spec("group", group_ref))
        assert len({first["id"], second["id"], group["id"]}) == 3
        duplicate = runtime.commitments.register(
            spec("repeat", RecipientRef(kind="person", id=ACTOR.key, scope=SCOPE))
        )
        assert duplicate["id"] == first["id"] and duplicate["duplicate"]
        with pytest.raises(StoreError, match="SELF_DESIRE_NOT_COMMITMENT"):
            runtime.commitments.register(
                spec("self", RecipientRef(kind="person", id="fixture/bot", scope=SCOPE))
            )
        with pytest.raises(StoreError, match="UNKNOWN_AUTHORITY"):
            runtime.commitments.register(
                spec(
                    "fake-authority", group_ref, cancellation_authority_ref=ACTOR.key
                ).model_copy(update={"deliverable": "交付截图并说明"})
            )
        event = await runtime.accept(
            scope=SCOPE,
            actor=ACTOR,
            external_id="cancel",
            text="取消承诺：交付完整截图",
            directed=False,
        )
        ref = EvidenceRef(id=event["evidence_id"], revision=1)
        request = runtime.commitments.request_cancellation(
            command_id="cancel-group",
            scope=SCOPE,
            commitment_id=group["id"],
            expected_revision=1,
            evidence_ref=ref,
        )
        assert request["pending"] and request["state"] == "active"
        cancelled = runtime.commitments.request_cancellation(
            command_id="cancel-person",
            scope=SCOPE,
            commitment_id=first["id"],
            expected_revision=1,
            evidence_ref=ref,
        )
        assert cancelled["state"] == "cancelled"
        assert (
            runtime.repository.connection.execute(
                "SELECT state FROM yy_commitments WHERE id=?", (second["id"],)
            ).fetchone()[0]
            == "active"
        )
        runtime.commitments.authority_verifier = lambda scope, authority, actor: (
            authority == ACTOR.key and actor in {None, ACTOR.key}
        )
        authorized = runtime.commitments.register(
            spec(
                "authorized",
                group_ref,
                cancellation_authority_ref=ACTOR.key,
                due_at=runtime.clock() + 1000,
            ).model_copy(
                update={
                    "deliverable": "交付完整截图并说明",
                    "quote": "我答应交付完整截图",
                }
            )
        )
        runtime.commitments.authority_verifier = lambda *args: False
        revoked_event = await runtime.accept(
            scope=SCOPE,
            actor=ACTOR,
            external_id="revoked",
            text="取消承诺：交付完整截图并说明",
            directed=False,
        )
        revoked = runtime.commitments.request_cancellation(
            command_id="revoked",
            scope=SCOPE,
            commitment_id=authorized["id"],
            expected_revision=1,
            evidence_ref=EvidenceRef(id=revoked_event["evidence_id"], revision=1),
        )
        assert revoked["pending"] and revoked["state"] == "active"
        assert not configured.provider.requests
        await runtime.close()

    asyncio.run(run())


def test_schema13_self_and_unresolved_records_are_preserved(tmp_path):
    original = Path(__file__).parents[1] / "migrations"
    old = tmp_path / "old"
    old.mkdir()
    for file in sorted(original.glob("*.sql"))[:13]:
        (old / file.name).write_bytes(file.read_bytes())
    repo = Repository(tmp_path / "legacy.db")
    repo.migrate(now_ms=1, directory=old)
    columns = "id,revision,created_at,updated_at,scope,recipient_id,deliverable,state,due_at,timezone,next_check_at,source_key,summary_digest,renegotiated_to_id"
    with repo.transaction() as conn:
        conn.execute(
            f"INSERT INTO yy_commitments({columns}) VALUES(?,1,1,1,?,?,?,?,?,'Asia/Shanghai',1,?,?,NULL)",
            (
                "new",
                SCOPE,
                "fixture/bot",
                "old self",
                "active",
                1234,
                "source:new",
                "digest",
            ),
        )
        conn.execute(
            f"INSERT INTO yy_commitments({columns}) VALUES(?,1,1,1,?,?,?,?,?,'Asia/Shanghai',1,?,?,?)",
            (
                "old",
                SCOPE,
                "fixture/unknown",
                "unknown recipient",
                "renegotiated",
                1000,
                "source:old",
                "digest",
                "new",
            ),
        )
    repo.migrate(now_ms=2)
    rows = {r["id"]: r for r in repo.connection.execute("SELECT * FROM yy_commitments")}
    assert rows["new"]["recipient_classification"] == "legacy_self"
    assert rows["new"]["recipient_ref_json"] is None and rows["new"]["due_at"] == 1234
    assert rows["old"]["recipient_classification"] == "legacy_unresolved"
    assert rows["old"]["renegotiated_to_id"] == "new" and rows["old"]["due_at"] == 1000
    assert not repo.connection.execute("PRAGMA foreign_key_check").fetchall()
    repo.migrate(now_ms=3)
    assert len(list(repo.connection.execute("SELECT * FROM yy_commitments"))) == 2
    repo.close()


def test_renegotiation_requires_exact_delivered_terms_and_atomic_consent(configured):
    async def run():
        runtime = configured.create()
        await runtime.start(deletion_manifest=(), legacy_writers_stopped=True)
        await runtime.accept(
            scope=SCOPE,
            actor=ACTOR,
            external_id="source",
            text="请交付截图",
            directed=False,
        )
        await runtime.run_next()

        def speech(command, text):
            return runtime.delivery.enqueue(
                SpeechRequest(
                    command_id=command,
                    scope=SCOPE,
                    cause_id=command,
                    purpose="direct",
                    text=text,
                    expected_conversation_revision=1,
                    expires_at=runtime.clock() + 100000,
                )
            )["id"]

        old_source = speech("old-source", "我答应交付截图")
        await runtime.send_next()
        recipient = RecipientRef(kind="person", id=ACTOR.key, scope=SCOPE)
        due = runtime.clock() + 1000
        old = runtime.commitments.register(
            CommitmentSpec(
                command_id="old",
                scope=SCOPE,
                recipient=recipient,
                deliverable="交付截图",
                quote="我答应交付截图",
                due_at=due,
                source_speech_id=old_source,
                self_attributed=True,
            )
        )
        terms = {
            "recipient": recipient.model_dump(),
            "deliverable": "交付截图并说明",
            "due_at": due + 10000,
            "timezone": "Asia/Shanghai",
        }
        serialized = json.dumps(
            terms, ensure_ascii=False, sort_keys=True, separators=(",", ":")
        )
        new_source = speech("new-source", "建议新条款：" + serialized)
        replacement = CommitmentSpec(
            command_id="replacement",
            scope=SCOPE,
            recipient=recipient,
            deliverable=terms["deliverable"],
            quote="建议新条款：",
            due_at=terms["due_at"],
            source_speech_id=new_source,
            self_attributed=True,
        )
        pending = runtime.commitments.renegotiate(
            command_id="proposal",
            scope=SCOPE,
            commitment_id=old["id"],
            expected_revision=1,
            replacement=replacement,
        )
        assert pending["pending"] and pending["state"] == "active"
        await runtime.send_next()
        pending = runtime.commitments.renegotiate(
            command_id="delivered-only",
            scope=SCOPE,
            commitment_id=old["id"],
            expected_revision=1,
            replacement=replacement,
        )
        assert pending["pending"]
        db = runtime.repository.connection
        assert db.execute("SELECT count(*) FROM yy_commitments").fetchone()[0] == 1
        assert db.execute("SELECT due_at FROM yy_commitments").fetchone()[0] == due
        consent = await runtime.accept(
            scope=SCOPE,
            actor=ACTOR,
            external_id="consent",
            text="同意改期：" + serialized,
            directed=False,
        )
        ref = EvidenceRef(id=consent["evidence_id"], revision=1)
        db.execute(
            "CREATE TEMP TRIGGER fail_renegotiation BEFORE UPDATE ON main.yy_commitments WHEN NEW.state='renegotiated' BEGIN SELECT RAISE(ABORT,'fixture negotiation rollback'); END"
        )
        with pytest.raises(sqlite3.IntegrityError):
            runtime.commitments.renegotiate(
                command_id="agree",
                scope=SCOPE,
                commitment_id=old["id"],
                expected_revision=1,
                replacement=replacement,
                consent_ref=ref,
            )
        assert db.execute("SELECT count(*) FROM yy_commitments").fetchone()[0] == 1
        assert (
            db.execute(
                "SELECT count(*) FROM yy_commitment_requests WHERE state='accepted'"
            ).fetchone()[0]
            == 0
        )
        db.execute("DROP TRIGGER fail_renegotiation")
        accepted = runtime.commitments.renegotiate(
            command_id="agree",
            scope=SCOPE,
            commitment_id=old["id"],
            expected_revision=1,
            replacement=replacement,
            consent_ref=ref,
        )
        assert accepted["state"] == "renegotiated" and not accepted["pending"]
        assert (
            db.execute(
                "SELECT due_at FROM yy_commitments WHERE id=?", (old["id"],)
            ).fetchone()[0]
            == due
        )
        assert (
            db.execute(
                "SELECT due_at FROM yy_commitments WHERE id=?",
                (accepted["replacement_id"],),
            ).fetchone()[0]
            == due + 10000
        )
        assert not configured.provider.requests
        await runtime.close()

    asyncio.run(run())


def test_failed_keeps_deadline_reason_and_notice_until_confirmed(configured):
    async def run():
        runtime = configured.create()
        await runtime.start(deletion_manifest=(), legacy_writers_stopped=True)
        event = await runtime.accept(
            scope=SCOPE,
            actor=ACTOR,
            external_id="source",
            text="截图缺失",
            directed=False,
        )
        await runtime.run_next()
        ref = EvidenceRef(id=event["evidence_id"], revision=1)

        def speech(command, text):
            return runtime.delivery.enqueue(
                SpeechRequest(
                    command_id=command,
                    scope=SCOPE,
                    cause_id=command,
                    purpose="direct",
                    text=text,
                    expected_conversation_revision=1,
                    expires_at=runtime.clock() + 1000000,
                )
            )["id"]

        declaration = speech("declare", "我答应交付截图")
        await runtime.send_next()
        due = runtime.clock() + 1000
        promise = runtime.commitments.register(
            CommitmentSpec(
                command_id="promise",
                scope=SCOPE,
                recipient=RecipientRef(kind="person", id=ACTOR.key, scope=SCOPE),
                deliverable="交付截图",
                quote="我答应交付截图",
                source_speech_id=declaration,
                self_attributed=True,
                due_at=due,
            )
        )
        notification = speech("notice", "无法履行承诺：交付截图。原因：原图损坏")
        failed = runtime.commitments.fail(
            command_id="fail",
            scope=SCOPE,
            commitment_id=promise["id"],
            expected_revision=1,
            reason="原图损坏",
            evidence_refs=(ref,),
            notification_speech_id=notification,
        )
        assert failed["state"] == "failed" and failed["notification_pending"]
        assert (
            runtime.commitments.check_due()[0]["reason_code"]
            == "FAILURE_NOTICE_PENDING"
        )
        configured.platform.outcomes.append(True)
        await runtime.send_next()
        runtime.delivery.recover(abandoned=True)
        await runtime.close()
        restored = configured.create(lease_ms=300000)
        await restored.start(deletion_manifest=(), legacy_writers_stopped=True)
        row = restored.repository.connection.execute(
            "SELECT * FROM yy_commitments"
        ).fetchone()
        assert (
            row["state"] == "failed"
            and row["failure_reason"] == "原图损坏"
            and row["due_at"] == due
            and row["notification_speech_id"] == notification
        )
        configured.provider.clock[0] += 60001
        assert (
            restored.commitments.check_due()[0]["reason_code"]
            == "FAILURE_NOTICE_PENDING"
        )
        from astrbot_plugin_yingying_core.delivery import Receipt

        attempt = restored.repository.connection.execute(
            "SELECT id FROM yy_delivery_attempts WHERE speech_id=?", (notification,)
        ).fetchone()[0]
        await restored.delivery.record_receipt(
            Receipt(
                command_id="confirm-notice",
                attempt_id=attempt,
                scope=SCOPE,
                kind="confirmed",
                occurred_at=restored.clock(),
                platform_message_id="notice-platform",
            )
        )
        configured.provider.clock[0] += 60001
        assert restored.commitments.check_due() == []
        assert not configured.provider.requests
        await restored.close()

    asyncio.run(run())
