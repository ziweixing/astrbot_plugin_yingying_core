"""Synthetic consolidation, scope, correction and derived invalidation tests."""

import asyncio
import hashlib
import json
import sqlite3
from uuid import uuid4

import pytest
from astrbot_plugin_yingying_core.contracts import Actor, InputEvent, ScopeKey
from astrbot_plugin_yingying_core.ingress import Ingress
from astrbot_plugin_yingying_core.memory.claims import (
    ClaimCandidate,
    Claims,
    ConsolidationBatch,
    Support,
)
from astrbot_plugin_yingying_core.memory.evidence import Evidence
from astrbot_plugin_yingying_core.memory.recall import Recall
from astrbot_plugin_yingying_core.store import Repository, StoreError

SCOPE_A = str(ScopeKey("test-qq", "bot", "group", "A"))
SCOPE_B = str(ScopeKey("test-qq", "bot", "group", "B"))
SUBJECT = "test-qq/member"


@pytest.fixture
def memory(tmp_path):
    repo = Repository(tmp_path / "memory.db")
    repo.migrate(now_ms=1)
    payloads = {}
    reader_calls = []

    def reader(ref, *, scope):
        reader_calls.append(ref)
        return payloads[ref]

    yield repo, Claims(repo, lambda: 200, reader), payloads, reader_calls
    repo.close()


def ingest(memory, text, *, scope=SCOPE_A, occurred_at=100, actor="member"):
    repo, _, payloads, _ = memory
    ref = str(uuid4())
    payloads[ref] = text
    event = InputEvent(
        command_id=ref,
        scope=scope,
        kind="message",
        occurred_at=occurred_at,
        actor=Actor(platform_instance="test-qq", account_id=actor, kind="member"),
        payload_ref=ref,
        digest=hashlib.sha256(text.encode()).hexdigest(),
        external_message_id=ref,
    )
    return asyncio.run(Ingress(repo, lambda: 200).accept(event)).evidence_id


def batch(
    memory, refs, value=None, *, scope=SCOPE_A, expected=0, subject=SUBJECT, quote=None
):
    claims = (
        ()
        if value is None
        else (
            ClaimCandidate(
                subject_id=subject,
                aspect="饮食",
                value=value,
                support=(Support(evidence_id=refs[0], quote=quote or value),),
            ),
        )
    )
    return asyncio.run(
        memory[1].consolidate(
            ConsolidationBatch(
                command_id=str(uuid4()),
                expected_revision=expected,
                scope=scope,
                evidence_ids=tuple(refs),
                claims=claims,
            )
        )
    )


def test_q04_same_person_opposite_values_in_two_scopes(memory):
    a = ingest(memory, "我不吃辣")
    b = ingest(memory, "我喜欢吃辣", scope=SCOPE_B)
    batch(memory, [a], "不吃辣")
    batch(memory, [b], "喜欢吃辣", scope=SCOPE_B)
    recall = Recall(memory[0])
    result = recall.recall(
        scope=SCOPE_A, subject_ids=(SUBJECT,), query="饮食", max_tokens=1000
    )
    assert len(result["items"]) == 1
    assert result["items"][0]["value"] == "不吃辣"
    assert "喜欢吃辣" not in json.dumps(result, ensure_ascii=False)
    assert (
        recall.recall(
            scope=SCOPE_B, subject_ids=(SUBJECT,), query="建筑", max_tokens=1000
        )["items"]
        == []
    )


def test_q06_self_correction_has_chain_and_old_validity(memory):
    old = ingest(memory, "我不吃辣")
    first = batch(memory, [old], "不吃辣")["claim_ids"][0]
    new = ingest(memory, "更正：我现在吃辣", occurred_at=150)
    second = batch(memory, [new], "我现在吃辣", quote="更正：我现在吃辣", expected=1)[
        "claim_ids"
    ][0]
    rows = {
        row["id"]: dict(row)
        for row in memory[0].connection.execute("SELECT * FROM yy_claims")
    }
    assert rows[first]["status"] == "superseded" and rows[first]["valid_to"] == 150
    assert rows[second]["supersedes_id"] == first and rows[second]["status"] == "active"


def test_q06_third_party_conflict_disputes_without_replacing(memory):
    own = ingest(memory, "我不吃辣")
    batch(memory, [own], "不吃辣")
    third = ingest(memory, "他说他喜欢吃辣", actor="third", occurred_at=150)
    batch(memory, [third, own], "喜欢吃辣", expected=1)
    rows = list(memory[0].connection.execute("SELECT status,value_json FROM yy_claims"))
    assert len(rows) == 2 and {row["status"] for row in rows} == {"disputed"}


def test_q07_empty_is_success_commit_failure_does_not_advance(memory):
    repo = memory[0]
    first = ingest(memory, "闲聊没有结论")
    assert batch(memory, [first])["watermark_revision"] == 1
    second = ingest(memory, "另一条闲聊", occurred_at=150)
    repo.connection.execute("CREATE TABLE fail_parent(id INTEGER PRIMARY KEY)")
    repo.connection.execute(
        "CREATE TABLE fail_child(id INTEGER REFERENCES fail_parent(id) DEFERRABLE INITIALLY DEFERRED)"
    )
    repo.connection.execute(
        "CREATE TRIGGER fail_watermark AFTER UPDATE ON yy_memory_watermarks BEGIN INSERT INTO fail_child VALUES(7); END"
    )
    with pytest.raises(sqlite3.IntegrityError):
        batch(memory, [second], "另一条闲聊", expected=1)
    assert (
        repo.connection.execute("SELECT revision FROM yy_memory_watermarks").fetchone()[
            0
        ]
        == 1
    )
    assert repo.connection.execute("SELECT count(*) FROM yy_claims").fetchone()[0] == 0


def test_q08_foreign_batch_not_loaded_and_model_foreign_ref_rejected(memory):
    repo, claims, _, reader_calls = memory
    a = ingest(memory, "A_CANARY")
    b = ingest(memory, "B_CANARY", scope=SCOPE_B)
    with pytest.raises(StoreError, match="SCOPE_DENIED"):
        batch(memory, [b], scope=SCOPE_A)
    assert reader_calls == []
    candidate = ClaimCandidate(
        subject_id=SUBJECT,
        aspect="test",
        value="B_CANARY",
        support=(Support(evidence_id=b, quote="B_CANARY"),),
    )
    result = asyncio.run(
        claims.consolidate(
            ConsolidationBatch(
                command_id="foreign-model",
                expected_revision=0,
                scope=SCOPE_A,
                evidence_ids=(a,),
                claims=(candidate,),
            )
        )
    )
    assert result["rejected"] == [{"index": 0, "reason_code": "UNPROVIDED_EVIDENCE"}]
    assert repo.connection.execute("SELECT count(*) FROM yy_claims").fetchone()[0] == 0


def test_negative_or_conditional_content_cannot_be_dropped(memory):
    source = ingest(memory, "如果有空我想读建筑")
    result = batch(memory, [source], "读建筑", quote="如果有空我想读建筑")
    assert result["rejected"][0]["reason_code"] == "QUALIFIER_LOST"


def test_q10_tombstone_invalidates_recursive_projections(memory):
    repo = memory[0]
    source = ingest(memory, "我不吃辣")
    claim = batch(memory, [source], "不吃辣")["claim_ids"][0]
    for n in (1, 2):
        repo.connection.execute(
            "INSERT INTO yy_projections VALUES(?,1,1,1,'summary',?,'scope','member','PRIVATE_CANARY','','',?,'active')",
            (f"projection-{n}", SCOPE_A, n),
        )
    repo.connection.execute(
        "INSERT INTO yy_projection_dependencies VALUES('projection-1','claim',?,1)",
        (claim,),
    )
    repo.connection.execute(
        "INSERT INTO yy_projection_dependencies VALUES('projection-2','projection','projection-1',1)"
    )
    asyncio.run(
        Evidence(repo, lambda: 300).tombstone(
            command_id="delete", evidence_id=source, scope=SCOPE_A, expected_revision=1
        )
    )
    assert repo.connection.execute(
        "SELECT status,value_json FROM yy_claims"
    ).fetchone()[:] == ("redacted", "null")
    assert all(
        row["text"] == "" and row["status"] == "redacted"
        for row in repo.connection.execute("SELECT * FROM yy_projections")
    )
    assert (
        Recall(repo).recall(scope=SCOPE_A, subject_ids=(), query="饮食")["items"] == []
    )
    with pytest.raises(StoreError, match="SCOPE_DENIED"):
        batch(memory, [source], "不吃辣", expected=1)


def test_late_arrival_uses_ingestion_cursor_not_occurrence_time(memory):
    recent = ingest(memory, "较新发生的闲聊", occurred_at=500)
    batch(memory, [recent])
    late = ingest(memory, "较旧发生但现在到达的闲聊", occurred_at=100)
    assert batch(memory, [late], expected=1)["watermark_revision"] == 2
    assert (
        memory[0]
        .connection.execute("SELECT through_seq FROM yy_memory_watermarks")
        .fetchone()[0]
        == 2
    )


def test_batch_cannot_skip_unprocessed_evidence(memory):
    ingest(memory, "不能跳过的消息")
    later = ingest(memory, "后面的消息", occurred_at=200)
    with pytest.raises(StoreError, match="INCOMPLETE_BATCH"):
        batch(memory, [later])
    assert (
        memory[0]
        .connection.execute("SELECT count(*) FROM yy_memory_watermarks")
        .fetchone()[0]
        == 0
    )


def test_q10_backup_requires_deletion_replay_before_recall(memory, tmp_path):
    repo = memory[0]
    source = ingest(memory, "我不吃辣")
    batch(memory, [source], "不吃辣")
    path = tmp_path / "old-backup.db"
    repo.backup(path)
    asyncio.run(
        Evidence(repo, lambda: 300).tombstone(
            command_id="delete-before-restore",
            evidence_id=source,
            scope=SCOPE_A,
            expected_revision=1,
        )
    )
    manifest = tuple(
        dict(row) for row in repo.connection.execute("SELECT * FROM yy_deletions")
    )
    restored = Repository(path)
    try:
        restored.migrate(now_ms=400)
        evidence = Evidence(restored, lambda: 400)
        first = asyncio.run(evidence.replay_deletions(manifest))
        assert first == {"applied": 1, "absent": 0}
        assert asyncio.run(evidence.replay_deletions(manifest)) == first
        assert (
            Recall(restored).recall(
                scope=SCOPE_A, subject_ids=(), query="饮食", max_tokens=1000
            )["items"]
            == []
        )
    finally:
        restored.close()


def test_command_replay_after_delete_returns_original_without_rereading_payload(memory):
    repo, claims, payloads, calls = memory
    source = ingest(memory, "我不吃辣")
    command = ConsolidationBatch(
        command_id="repeat", expected_revision=0, scope=SCOPE_A, evidence_ids=(source,)
    )
    first = asyncio.run(claims.consolidate(command))
    asyncio.run(
        Evidence(repo, lambda: 300).tombstone(
            command_id="delete-repeat",
            evidence_id=source,
            scope=SCOPE_A,
            expected_revision=1,
        )
    )
    payloads.clear()
    calls.clear()
    assert asyncio.run(claims.consolidate(command)) == first
    assert calls == []


def test_verified_support_span_enables_chinese_query_without_scope_leak(memory):
    ref = ingest(memory, "我喜欢紫色的纸鹤")
    item = ClaimCandidate(
        subject_id=SUBJECT,
        aspect="color preference for paper cranes",
        value="紫色",
        support=(Support(evidence_id=ref, quote="我喜欢紫色的纸鹤"),),
    )
    result = asyncio.run(
        memory[1].consolidate(
            ConsolidationBatch(
                command_id="paper",
                expected_revision=0,
                scope=SCOPE_A,
                evidence_ids=(ref,),
                claims=(item,),
            )
        )
    )
    claim = result["claim_ids"][0]
    recall = Recall(memory[0])
    found = recall.recall(
        scope=SCOPE_A,
        subject_ids=(SUBJECT,),
        query="我喜欢什么颜色的纸鹤",
        max_tokens=1000,
    )
    assert [x["claim_id"] for x in found["items"]] == [claim]
    assert ref in found["root_evidence_refs"]
    assert not recall.recall(
        scope=SCOPE_B, subject_ids=(SUBJECT,), query="纸鹤", max_tokens=1000
    )["items"]
    assert not recall.recall(
        scope=SCOPE_A, subject_ids=("test-qq/other",), query="纸鹤", max_tokens=1000
    )["items"]
    assert not recall.recall(
        scope=SCOPE_A, subject_ids=(SUBJECT,), query="今天天气怎样", max_tokens=1000
    )["items"]
    assert not recall.recall(
        scope=SCOPE_A, subject_ids=(SUBJECT,), query="我喜欢什么饮料", max_tokens=1000
    )["items"]
