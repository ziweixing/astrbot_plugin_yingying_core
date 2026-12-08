"""Exercise raw-body ownership, atomic ingress, retention and real redaction."""

import asyncio
import hashlib
import sqlite3

import pytest
from astrbot_plugin_yingying_core.contracts import (
    Actor,
    InputEvent,
    QuotedSource,
    RecipientRef,
    ScopeKey,
)
from astrbot_plugin_yingying_core.ingress import Ingress
from astrbot_plugin_yingying_core.memory.claims import (
    ClaimCandidate,
    Claims,
    ConsolidationBatch,
    Support,
)
from astrbot_plugin_yingying_core.memory.evidence import Evidence
from astrbot_plugin_yingying_core.memory.index import MemoryIndex
from astrbot_plugin_yingying_core.memory.links import link_evidence, scan_orphans
from astrbot_plugin_yingying_core.memory.payloads import Payloads
from astrbot_plugin_yingying_core.memory.recall import Recall
from astrbot_plugin_yingying_core.store import Repository, StoreError

SCOPE = str(ScopeKey("fixture", "bot", "group", "A"))
OTHER_SCOPE = str(ScopeKey("fixture", "bot", "group", "B"))


@pytest.fixture
def bodies(tmp_path):
    repo = Repository(tmp_path / "memory.db")
    repo.migrate(now_ms=1)
    payloads = Payloads(repo, lambda: 100)
    text = "我不吃辣"
    ref = payloads.stage(scope=SCOPE, text=text)
    quoted = payloads.stage(scope=SCOPE, text="独立引文内容")
    event = InputEvent(
        command_id="ingest",
        scope=SCOPE,
        actor=Actor(platform_instance="fixture", account_id="member", kind="member"),
        kind="message",
        occurred_at=1,
        payload_ref=ref,
        digest=hashlib.sha256(text.encode()).hexdigest(),
        external_message_id="message-1",
        quoted_sources=(
            QuotedSource(
                actor=Actor(
                    platform_instance="fixture", account_id="quoted", kind="member"
                ),
                payload_ref=quoted,
            ),
        ),
    )
    yield repo, payloads, event
    repo.close()


def test_payload_and_evidence_and_job_roll_back_together(bodies):
    repo, payloads, event = bodies
    repo.connection.execute(
        "CREATE TRIGGER fail_job BEFORE INSERT ON yy_jobs BEGIN SELECT RAISE(ABORT,'fixture failure'); END"
    )
    ingress = Ingress(repo, lambda: 100, payloads=payloads)
    with pytest.raises(sqlite3.IntegrityError):
        asyncio.run(ingress.accept(event))
    for table in ("yy_evidence", "yy_payloads", "yy_jobs", "yy_commands"):
        assert (
            repo.connection.execute(f"SELECT count(*) FROM {table}").fetchone()[0] == 0
        )
    assert event.payload_ref in payloads.staged
    repo.connection.execute("DROP TRIGGER fail_job")
    result = asyncio.run(ingress.accept(event))
    assert payloads.read(event.payload_ref, scope=SCOPE) == "我不吃辣"
    assert payloads.staged == {}
    assert asyncio.run(ingress.accept(event)) == result
    with pytest.raises(StoreError, match="SCOPE_DENIED"):
        payloads.read(event.payload_ref, scope=OTHER_SCOPE)


def test_forged_cross_scope_payload_pointer_is_not_archived(bodies):
    repo, payloads, event = bodies
    ingress = Ingress(repo, lambda: 100, payloads=payloads)
    asyncio.run(ingress.accept(event))
    fake = event.model_copy(
        update={
            "scope": OTHER_SCOPE,
            "command_id": "other",
            "external_message_id": "other",
        }
    )
    with pytest.raises(StoreError, match="SCOPE_DENIED"):
        asyncio.run(ingress.accept(fake))
    assert (
        repo.connection.execute("SELECT count(*) FROM yy_evidence").fetchone()[0] == 1
    )


def test_q10_raw_and_quoted_bodies_and_claims_are_cleared(bodies):
    repo, payloads, event = bodies
    result = asyncio.run(Ingress(repo, lambda: 100, payloads=payloads).accept(event))
    claims = Claims(repo, lambda: 200, payloads.read)
    candidate = ClaimCandidate(
        subject_id="fixture/member",
        aspect="饮食",
        value="不吃辣",
        support=(Support(evidence_id=result.evidence_id, quote="不吃辣"),),
    )
    asyncio.run(
        claims.consolidate(
            ConsolidationBatch(
                command_id="consolidate",
                expected_revision=0,
                scope=SCOPE,
                evidence_ids=(result.evidence_id,),
                claims=(candidate,),
            )
        )
    )
    assert (
        len(
            Recall(repo).recall(
                scope=SCOPE, subject_ids=(), query="饮食", max_tokens=1000
            )["items"]
        )
        == 1
    )
    asyncio.run(
        Evidence(repo, lambda: 300).tombstone(
            command_id="delete",
            evidence_id=result.evidence_id,
            scope=SCOPE,
            expected_revision=1,
        )
    )
    assert (
        repo.connection.execute(
            "SELECT count(*) FROM yy_claim_spans WHERE evidence_id=?",
            (result.evidence_id,),
        ).fetchone()[0]
        == 0
    )
    assert [
        (row[0], row[1])
        for row in repo.connection.execute("SELECT text,status FROM yy_payloads")
    ] == [("", "redacted"), ("", "redacted")]
    for ref in (event.payload_ref, event.quoted_sources[0].payload_ref):
        with pytest.raises(StoreError, match="SCOPE_DENIED"):
            payloads.read(ref, scope=SCOPE)
    assert Recall(repo).recall(scope=SCOPE, subject_ids=(), query="饮食")["items"] == []
    assert scan_orphans(repo.connection) == []


@pytest.mark.parametrize(
    "owner_kind,table", [("desire", "yy_desires"), ("commitment", "yy_commitments")]
)
def test_q09_registered_obligation_reference_protects_old_body(
    bodies, owner_kind, table
):
    repo, payloads, event = bodies
    result = asyncio.run(Ingress(repo, lambda: 100, payloads=payloads).accept(event))
    from astrbot_plugin_yingying_core.commitments import Commitments, CommitmentSpec
    from astrbot_plugin_yingying_core.contracts import EvidenceRef
    from astrbot_plugin_yingying_core.delivery import Delivery, SpeechRequest
    from astrbot_plugin_yingying_core.mind import DesireProposal, Mind, MindSignal
    from astrbot_plugin_yingying_core.scheduler import Scheduler

    repo.connection.execute("UPDATE yy_jobs SET state='completed'")
    evidence = Evidence(repo, lambda: 100)
    assert evidence.retention_candidates(before=10000) == [result.evidence_id]
    reference = EvidenceRef(id=result.evidence_id, revision=1)
    if owner_kind == "desire":
        owner = Mind(repo, lambda: 100).propose(
            MindSignal(
                command_id="fixture-desire",
                scope=SCOPE,
                evidence_refs=(reference,),
                proposals=(DesireProposal(topic_key="fixture", text="read source"),),
            )
        )[0]["id"]
    else:
        ingress = Ingress(repo, lambda: 100, payloads=payloads)
        delivery = Delivery(
            repo, lambda: 100, Scheduler(repo, lambda: 100), ingress, payloads
        )
        speech = delivery.enqueue(
            SpeechRequest(
                command_id="fixture-speech",
                scope=SCOPE,
                cause_id="fixture",
                purpose="direct",
                text="我答应交付摘要",
                expected_conversation_revision=1,
                expires_at=10000,
                evidence_refs=(reference,),
            )
        )
        owner = Commitments(repo, lambda: 100, payloads).register(
            CommitmentSpec(
                self_attributed=True,
                command_id="fixture-commitment",
                scope=SCOPE,
                recipient=RecipientRef(kind="person", id=event.actor.key, scope=SCOPE),
                deliverable="交付摘要",
                quote="我答应交付摘要",
                source_speech_id=speech["id"],
            )
        )["id"]
    assert evidence.retention_candidates(before=10000) == []
    assert scan_orphans(repo.connection) == []
    # Simulate an orphan in a corrupt temporary fixture, never production cleanup.
    repo.connection.execute(f"DELETE FROM {table} WHERE id=?", (owner,))
    assert scan_orphans(repo.connection)[0]["reason_code"] == "MISSING_OWNER"
    assert evidence.retention_candidates(before=10000) == []


@pytest.mark.parametrize(
    "owner_kind,reason",
    [("task", "INVALID_INPUT"), ("operation", "CAPABILITY_UNAVAILABLE")],
)
def test_unregistered_owner_or_wrong_scope_cannot_add_links(bodies, owner_kind, reason):
    repo, payloads, event = bodies
    result = asyncio.run(Ingress(repo, lambda: 100, payloads=payloads).accept(event))
    with repo.transaction() as conn:
        with pytest.raises(StoreError, match="INVALID_INPUT"):
            link_evidence(
                conn,
                owner_kind="nickname_admin",
                owner_id="owner",
                evidence_id=result.evidence_id,
                relation="source",
            )
        with pytest.raises(StoreError, match=reason):
            link_evidence(
                conn,
                owner_kind=owner_kind,
                owner_id="owner",
                evidence_id=result.evidence_id,
                relation="source",
            )
    assert (
        repo.connection.execute("SELECT count(*) FROM yy_evidence_links").fetchone()[0]
        == 0
    )


def test_fts_and_vectors_filter_scope_before_candidates_and_delete_physically(
    bodies, monkeypatch
):
    repo, payloads, event = bodies
    ingress = Ingress(repo, lambda: 100, payloads=payloads)
    first = asyncio.run(ingress.accept(event))
    claims = Claims(repo, lambda: 200, payloads.read)
    own = ClaimCandidate(
        subject_id="fixture/member",
        aspect="饮食",
        value="不吃辣",
        support=(Support(evidence_id=first.evidence_id, quote="不吃辣"),),
    )
    first_claim = asyncio.run(
        claims.consolidate(
            ConsolidationBatch(
                command_id="claim-a",
                expected_revision=0,
                scope=SCOPE,
                evidence_ids=(first.evidence_id,),
                claims=(own,),
            )
        )
    )["claim_ids"][0]
    other_text = "喜欢B_PRIVATE_CANARY"
    other_ref = payloads.stage(scope=OTHER_SCOPE, text=other_text)
    other_event = event.model_copy(
        update={
            "command_id": "input-b",
            "scope": OTHER_SCOPE,
            "payload_ref": other_ref,
            "external_message_id": "input-b",
            "quoted_sources": (),
            "digest": hashlib.sha256(other_text.encode()).hexdigest(),
        }
    )
    other = asyncio.run(ingress.accept(other_event))
    other_candidate = ClaimCandidate(
        subject_id="fixture/member",
        aspect="饮食",
        value=other_text,
        support=(Support(evidence_id=other.evidence_id, quote=other_text),),
    )
    other_claim = asyncio.run(
        claims.consolidate(
            ConsolidationBatch(
                command_id="claim-b",
                expected_revision=0,
                scope=OTHER_SCOPE,
                evidence_ids=(other.evidence_id,),
                claims=(other_candidate,),
            )
        )
    )["claim_ids"][0]
    index = MemoryIndex(repo, lambda: 200)
    for key, scope, claim in (
        ("a", SCOPE, first_claim),
        ("b", OTHER_SCOPE, other_claim),
    ):
        index.put_vector(
            command_id="vector-" + key,
            expected_revision=0,
            scope=scope,
            claim_id=claim,
            claim_revision=1,
            model_version="fixture-embed-v1",
            vector=(1.0, 0.0),
        )
    recall = Recall(repo)
    observed = []
    original_fts = recall.index.fts_candidates

    def capture(rows, terms, bodies=None):
        observed.extend(dict(row) for row in rows)
        return original_fts(rows, terms, bodies)

    monkeypatch.setattr(recall.index, "fts_candidates", capture)
    result = recall.recall(
        scope=SCOPE, subject_ids=(), query="你记得我不吃辣吗", max_tokens=1000
    )
    assert result["backend"] == "fts5" and result["items"][0]["claim_id"] == first_claim
    vector_result = recall.recall(
        scope=SCOPE,
        subject_ids=(),
        query="another_topic",
        max_tokens=1000,
        query_vector=(1.0, 0.0),
        model_version="fixture-embed-v1",
        min_similarity=0.8,
    )
    assert [item["claim_id"] for item in vector_result["items"]] == [first_claim]
    assert all(
        row["scope"] == SCOPE and "B_PRIVATE" not in row["value_json"]
        for row in observed
    )
    assert all(
        "B_PRIVATE" not in row[0]
        for row in repo.connection.execute("SELECT body FROM temp.yy_claim_fts")
    )
    assert (
        recall.recall(
            scope=SCOPE,
            subject_ids=(),
            query="another_topic",
            query_vector=(-1.0, 0.0),
            model_version="fixture-embed-v1",
            min_similarity=0.8,
        )["items"]
        == []
    )
    asyncio.run(
        Evidence(repo, lambda: 300).tombstone(
            command_id="delete-index",
            evidence_id=first.evidence_id,
            scope=SCOPE,
            expected_revision=1,
        )
    )
    assert (
        repo.connection.execute(
            "SELECT count(*) FROM yy_embeddings WHERE scope=?", (SCOPE,)
        ).fetchone()[0]
        == 0
    )
    assert (
        repo.connection.execute(
            "SELECT count(*) FROM yy_embeddings WHERE scope=?", (OTHER_SCOPE,)
        ).fetchone()[0]
        == 1
    )
    assert (
        repo.connection.execute("SELECT count(*) FROM temp.yy_claim_fts").fetchone()[0]
        == 0
    )


def test_fts_unavailable_uses_scoped_lexical_fallback(bodies):
    repo, payloads, event = bodies
    accepted = asyncio.run(Ingress(repo, lambda: 100, payloads=payloads).accept(event))
    candidate = ClaimCandidate(
        subject_id="fixture/member",
        aspect="饮食",
        value="不吃辣",
        support=(Support(evidence_id=accepted.evidence_id, quote="不吃辣"),),
    )
    asyncio.run(
        Claims(repo, lambda: 200, payloads.read).consolidate(
            ConsolidationBatch(
                command_id="claim",
                expected_revision=0,
                scope=SCOPE,
                evidence_ids=(accepted.evidence_id,),
                claims=(candidate,),
            )
        )
    )
    original = repo.connection

    class WithoutFTS:
        def execute(self, sql, *args):
            if sql.startswith("CREATE VIRTUAL TABLE"):
                raise sqlite3.OperationalError("no such module: fts5")
            return original.execute(sql, *args)

        def __getattr__(self, name):
            return getattr(original, name)

    repo.connection = WithoutFTS()
    try:
        result = Recall(repo).recall(
            scope=SCOPE, subject_ids=(), query="不吃辣", max_tokens=1000
        )
        assert (
            result["backend"] == "unavailable"
            and result["items"][0]["value"] == "不吃辣"
        )
    finally:
        repo.connection = original


def test_corrupt_mixed_roots_never_enter_fts_cache(bodies):
    repo, payloads, event = bodies
    ingress = Ingress(repo, lambda: 100, payloads=payloads)
    accepted = asyncio.run(ingress.accept(event))
    candidate = ClaimCandidate(
        subject_id="fixture/member",
        aspect="饮食",
        value="不吃辣",
        support=(Support(evidence_id=accepted.evidence_id, quote="不吃辣"),),
    )
    claim = asyncio.run(
        Claims(repo, lambda: 200, payloads.read).consolidate(
            ConsolidationBatch(
                command_id="claim",
                expected_revision=0,
                scope=SCOPE,
                evidence_ids=(accepted.evidence_id,),
                claims=(candidate,),
            )
        )
    )["claim_ids"][0]
    other_ref = payloads.stage(scope=OTHER_SCOPE, text="fixture")
    other_event = event.model_copy(
        update={
            "command_id": "other",
            "external_message_id": "other",
            "scope": OTHER_SCOPE,
            "payload_ref": other_ref,
            "quoted_sources": (),
            "digest": hashlib.sha256(b"fixture").hexdigest(),
        }
    )
    other = asyncio.run(ingress.accept(other_event))
    # Simulate an unsafe imported link to prove recall independently rejects it.
    repo.connection.execute(
        "INSERT INTO yy_evidence_links VALUES('claim',?,?,'supports')",
        (claim, other.evidence_id),
    )
    result = Recall(repo).recall(
        scope=SCOPE, subject_ids=(), query="不吃辣", max_tokens=1000
    )
    assert result["items"] == []
    assert (
        repo.connection.execute("SELECT count(*) FROM temp.yy_claim_fts").fetchone()[0]
        == 0
    )
    assert scan_orphans(repo.connection)[0]["reason_code"] == "SCOPE_MISMATCH"
