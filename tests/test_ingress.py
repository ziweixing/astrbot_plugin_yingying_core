"""Synthetic scope, quote attribution, deduplication and rollback tests."""

import asyncio
import hashlib
import json
import sqlite3

import pytest
from astrbot_plugin_yingying_core.contracts import (
    Actor,
    InputEvent,
    QuotedSource,
    ScopeKey,
)
from astrbot_plugin_yingying_core.ingress import Ingress
from astrbot_plugin_yingying_core.memory.evidence import Evidence
from astrbot_plugin_yingying_core.store import Repository, StoreError
from pydantic import ValidationError


@pytest.fixture
def repo(tmp_path):
    store = Repository(tmp_path / "memory.db")
    store.migrate(now_ms=1)
    yield store
    store.close()


def event(**updates):
    data = {
        "command_id": "command-a",
        "scope": str(ScopeKey("qq-1", "bot-1", "group", "001")),
        "actor": Actor(platform_instance="qq-1", account_id="member-a", kind="member"),
        "kind": "message",
        "occurred_at": 100,
        "payload_ref": "fixture:canary-a",
        "digest": hashlib.sha256(b"synthetic-canary").hexdigest(),
        "external_message_id": "0001",
    }
    data.update(updates)
    return InputEvent(**data)


def test_q01_same_id_one_evidence_one_job(repo):
    service = Ingress(repo, lambda: 100)
    first = asyncio.run(service.accept(event()))
    same_command = asyncio.run(service.accept(event()))
    assert same_command == first
    duplicate = asyncio.run(service.accept(event(command_id="delivery-2")))
    assert duplicate.duplicate and duplicate.evidence_id == first.evidence_id
    assert (
        repo.connection.execute("SELECT count(*) FROM yy_evidence").fetchone()[0] == 1
    )
    assert repo.connection.execute("SELECT count(*) FROM yy_jobs").fetchone()[0] == 1
    other = asyncio.run(
        service.accept(event(command_id="new", external_message_id="0002"))
    )
    assert other.evidence_id != first.evidence_id


def test_stable_adapter_id_and_conflicting_replay(repo):
    service = Ingress(repo, lambda: 100)
    first = asyncio.run(
        service.accept(event(external_message_id=None, adapter_event_id="delivery-a"))
    )
    duplicate = asyncio.run(
        service.accept(
            event(
                command_id="delivery-2",
                external_message_id=None,
                adapter_event_id="delivery-a",
            )
        )
    )
    assert duplicate.evidence_id == first.evidence_id
    with pytest.raises(StoreError, match="IDEMPOTENCY_CONFLICT"):
        asyncio.run(
            service.accept(
                event(
                    command_id="changed",
                    external_message_id=None,
                    adapter_event_id="delivery-a",
                    digest="0" * 64,
                )
            )
        )


def test_scopes_include_instance_bot_and_conversation(repo):
    service = Ingress(repo, lambda: 100)
    evidence = Evidence(repo, lambda: 100)
    first = asyncio.run(service.accept(event()))
    for n, scope in enumerate(
        (
            ScopeKey("qq-2", "bot-1", "group", "001"),
            ScopeKey("qq-1", "bot-2", "group", "001"),
            ScopeKey("qq-1", "bot-1", "private", "001"),
        )
    ):
        actor = Actor(
            platform_instance=scope.platform_instance,
            account_id="member-a",
            kind="member",
        )
        other = asyncio.run(
            service.accept(
                event(command_id=f"other-{n}", scope=str(scope), actor=actor)
            )
        )
        assert other.evidence_id != first.evidence_id
        assert evidence.get(first.evidence_id, scope=str(scope)) is None
    assert (
        evidence.get(first.evidence_id, scope=event().scope)["actor_id"]
        == "qq-1/member-a"
    )


def test_q05_quoted_author_is_not_forwarder_or_bot(repo):
    quoted = Actor(platform_instance="qq-1", account_id="quoted-member", kind="member")
    item = event(
        quoted_sources=(
            QuotedSource(actor=quoted, payload_ref="fixture:quoted-promise"),
        )
    )
    first = asyncio.run(Ingress(repo, lambda: 100).accept(item))
    row = Evidence(repo, lambda: 100).get(first.evidence_id, scope=item.scope)
    assert row["actor_id"] == "qq-1/member-a"
    assert (
        json.loads(row["quoted_sources_json"])[0]["actor"]["account_id"]
        == "quoted-member"
    )


def test_strict_contract_rejects_model_identity_and_missing_dedup():
    with pytest.raises(ValidationError):
        event(nickname="owner")
    with pytest.raises(ValidationError):
        event(occurred_at=True)
    with pytest.raises(ValidationError):
        event(external_message_id=None)
    with pytest.raises(ValidationError):
        event(scope="internal/yingying")
    with pytest.raises(ValidationError):
        event(actor=Actor(platform_instance="fake", account_id="owner", kind="member"))
    scope = ScopeKey("adapter/a", "bot%2", "group", "000/1")
    assert ScopeKey.parse(str(scope)) == scope


def test_q01_ingress_job_failure_rolls_back_evidence_and_command(repo):
    repo.connection.execute(
        "CREATE TRIGGER fail_job BEFORE INSERT ON yy_jobs BEGIN SELECT RAISE(ABORT,'injected failure'); END"
    )
    with pytest.raises(sqlite3.IntegrityError):
        asyncio.run(Ingress(repo, lambda: 100).accept(event()))
    for table in ("yy_evidence", "yy_jobs", "yy_commands", "yy_audit"):
        assert (
            repo.connection.execute(f"SELECT count(*) FROM {table}").fetchone()[0] == 0
        )


def test_tombstone_cas_and_replay_does_not_resurrect(repo):
    service, memory = Ingress(repo, lambda: 100), Evidence(repo, lambda: 200)
    first = asyncio.run(service.accept(event()))
    with pytest.raises(StoreError, match="SCOPE_DENIED"):
        asyncio.run(
            memory.tombstone(
                command_id="bad-scope",
                evidence_id=first.evidence_id,
                scope=str(ScopeKey("qq-1", "bot-1", "group", "other")),
                expected_revision=1,
            )
        )
    removed = asyncio.run(
        memory.tombstone(
            command_id="delete",
            evidence_id=first.evidence_id,
            scope=event().scope,
            expected_revision=1,
        )
    )
    assert removed["revision"] == 2
    with pytest.raises(StoreError, match="REVISION_CONFLICT"):
        asyncio.run(
            memory.tombstone(
                command_id="stale",
                evidence_id=first.evidence_id,
                scope=event().scope,
                expected_revision=1,
            )
        )
    replay = asyncio.run(service.accept(event(command_id="replay")))
    assert replay.duplicate and replay.revision == 2
    assert memory.get(first.evidence_id, scope=event().scope) is None
    row = repo.connection.execute("SELECT * FROM yy_evidence").fetchone()
    assert row["payload_ref"] == "" and row["quoted_sources_json"] == "[]"
