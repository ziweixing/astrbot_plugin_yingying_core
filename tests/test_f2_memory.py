"""Offline F2 integration for source, decay, reinforcement and projections."""

import asyncio
import hashlib
import json

from astrbot_plugin_yingying_core.contracts import Actor
from astrbot_plugin_yingying_core.memory.claims import (
    ClaimCandidate,
    ConsolidationBatch,
    Support,
)
from astrbot_plugin_yingying_core.memory.evidence import Evidence
from astrbot_plugin_yingying_core.memory.recall import Recall
from test_claims import SCOPE_A, SCOPE_B, ingest, memory as memory
from test_memory_continuity import setup_shared, packet


def test_general_fact_without_vocabulary_crosses_with_source(memory):
    repo, _, _, _, _, target = setup_shared(memory, automatic=True, general=True)
    text = "樱花节将在海滨剧场开幕"
    source = ingest(memory, text, actor="alice-a")
    db = repo.connection
    row = db.execute(
        "SELECT payload_ref FROM yy_evidence WHERE id=?", (source,)
    ).fetchone()
    db.execute(
        "INSERT INTO yy_payloads VALUES(?,1,1,1,?,?,?,?, 'active')",
        (row[0], SCOPE_A, source, text, hashlib.sha256(text.encode()).hexdigest()),
    )
    db.execute(
        "INSERT INTO yy_m3x_routes VALUES(?,?,?,?,?,?,'passive',?,?)",
        (source, SCOPE_A, "account-a", 1, source, SCOPE_A, 10000, 1),
    )
    candidate = ClaimCandidate(
        subject_id="test-qq/alice-a",
        aspect="樱花节地点",
        value="海滨剧场",
        audience="ordinary_group_general",
        support=(Support(evidence_id=source, quote=text),),
    )
    result = asyncio.run(
        memory[1].consolidate(
            ConsolidationBatch(
                command_id="f2-general",
                expected_revision=1,
                scope=SCOPE_A,
                evidence_ids=(source,),
                claims=(candidate,),
            )
        )
    )
    projection_kinds = {
        row[0]
        for row in db.execute(
            "SELECT p.kind FROM yy_projections p JOIN yy_projection_dependencies d ON d.projection_id=p.id WHERE d.source_id=? AND p.status='active'",
            (result["claim_ids"][0],),
        )
    }
    assert projection_kinds == {"self"}  # A public fact is not a personal relationship.
    out = packet(repo, target, topic="樱花节在哪里")
    data = json.dumps(out.model_dump(mode="json"), ensure_ascii=False)
    assert result["claim_ids"][0] in data and "海滨剧场" in data and source in data
    assert "source_subject_id" in data and "support" in data and "scope" in data
    assert text not in json.dumps(
        [m for m in out.messages if m.get("role") == "assistant"], ensure_ascii=False
    )
    correction_text = "更正：樱花节以前在海滨剧场，现在在城市剧场"
    correction = ingest(
        memory, correction_text, scope=SCOPE_B, actor="alice-b", occurred_at=200
    )
    ref = db.execute(
        "SELECT payload_ref FROM yy_evidence WHERE id=?", (correction,)
    ).fetchone()[0]
    db.execute(
        "INSERT INTO yy_payloads VALUES(?,1,1,1,?,?,?,?, 'active')",
        (
            ref,
            SCOPE_B,
            correction,
            correction_text,
            hashlib.sha256(correction_text.encode()).hexdigest(),
        ),
    )
    db.execute(
        "INSERT INTO yy_m3x_routes VALUES(?,?,?,?,?,?,'passive',?,?)",
        (correction, SCOPE_B, "account-b", 1, correction, SCOPE_B, 10000, 1),
    )
    corrected = ClaimCandidate(
        subject_id="test-qq/alice-b",
        aspect="樱花节地点",
        value="城市剧场",
        audience="ordinary_group_general",
        support=(Support(evidence_id=correction, quote=correction_text),),
    )
    asyncio.run(
        memory[1].consolidate(
            ConsolidationBatch(
                command_id="f2-correct",
                expected_revision=0,
                scope=SCOPE_B,
                evidence_ids=(target, correction),
                claims=(corrected,),
            )
        )
    )
    assert (
        db.execute(
            "SELECT status FROM yy_claims WHERE id=?", (result["claim_ids"][0],)
        ).fetchone()[0]
        == "superseded"
    )
    data = json.dumps(
        packet(repo, target, topic="樱花节在哪里").messages, ensure_ascii=False
    )
    assert "城市剧场" in data and "海滨剧场" not in data
    asyncio.run(
        Evidence(repo, lambda: 300).tombstone(
            command_id="f2-delete",
            scope=SCOPE_A,
            evidence_id=source,
            expected_revision=1,
        )
    )
    assert "海滨剧场" not in json.dumps(
        packet(repo, target, topic="樱花节在哪里").messages, ensure_ascii=False
    )


def test_stability_reinforcement_association_and_projection_invalidation(memory):
    repo, claims, _, _ = memory
    first = ingest(memory, "paper festival", occurred_at=100)
    trivial = ingest(memory, "paper receipt", occurred_at=100)
    subject = Actor(platform_instance="test-qq", account_id="member", kind="member").key

    def candidate(evidence, aspect, value, kind, importance):
        return ClaimCandidate(
            subject_id=subject,
            aspect=aspect,
            value=value,
            support=(Support(evidence_id=evidence, quote=value),),
            memory_kind=kind,
            importance=importance,
        )

    batch = ConsolidationBatch(
        command_id="f2-first",
        expected_revision=0,
        scope=SCOPE_A,
        evidence_ids=(first, trivial),
        claims=(
            candidate(first, "paper event", "paper festival", "important", 80),
            candidate(trivial, "paper item", "paper receipt", "trivial", 30),
        ),
    )
    result = asyncio.run(claims.consolidate(batch))
    important, minor = result["claim_ids"]
    clock = [40 * 86400000]
    recall = Recall(repo, clock=lambda: clock[0])
    before = recall.recall(
        scope=SCOPE_A, subject_ids=(subject,), query="paper", max_tokens=None
    )
    assert [item["claim_id"] for item in before["items"]][:2] == [important, minor]
    assert (
        repo.connection.execute(
            "SELECT count(*) FROM yy_projections WHERE status='active' AND kind IN ('self','relationship')"
        ).fetchone()[0]
        == 2
    )
    second = ingest(memory, "paper receipt", occurred_at=clock[0])
    asyncio.run(
        claims.consolidate(
            ConsolidationBatch(
                command_id="f2-repeat",
                expected_revision=1,
                scope=SCOPE_A,
                evidence_ids=(second,),
                claims=(
                    candidate(second, "paper item", "paper receipt", "trivial", 30),
                ),
            )
        )
    )
    state = tuple(
        repo.connection.execute(
            "SELECT last_cue_at,root_support_count FROM yy_claims WHERE id=?", (minor,)
        ).fetchone()
    )
    assert state == (clock[0], 2)
    assert (
        repo.connection.execute(
            "SELECT strength FROM yy_claim_dynamics WHERE claim_id=?", (minor,)
        ).fetchone()[0]
        == 1
    )
    recalled = recall.associate(
        scope=SCOPE_A,
        subject_ids=(subject,),
        cues=("unrelated", "paper receipt"),
        max_tokens=None,
    )
    assert recalled["items"][0]["claim_id"] == minor
    recall.recall(
        scope=SCOPE_A, subject_ids=(subject,), query="paper receipt", max_tokens=None
    )
    assert (
        tuple(
            repo.connection.execute(
                "SELECT last_cue_at,root_support_count FROM yy_claims WHERE id=?",
                (minor,),
            ).fetchone()
        )
        == state
    )
    assert (
        repo.connection.execute(
            "SELECT strength FROM yy_claim_dynamics WHERE claim_id=?", (minor,)
        ).fetchone()[0]
        == 1
    )
    asyncio.run(
        Evidence(repo, lambda: clock[0] + 1).tombstone(
            command_id="f2-delete-projection",
            scope=SCOPE_A,
            evidence_id=second,
            expected_revision=1,
        )
    )
    assert not repo.connection.execute(
        "SELECT 1 FROM yy_projections p JOIN yy_projection_dependencies d ON d.projection_id=p.id WHERE d.source_id=? AND p.status='active'",
        (minor,),
    ).fetchone()


def test_person_preference_without_allowlist_requires_verified_person(memory):
    repo, _, _, _, _, target = setup_shared(memory)
    text = "我喜欢学习口琴"
    source = ingest(memory, text, actor="alice-a")
    db = repo.connection
    ref = db.execute(
        "SELECT payload_ref FROM yy_evidence WHERE id=?", (source,)
    ).fetchone()[0]
    db.execute(
        "INSERT INTO yy_payloads VALUES(?,1,1,1,?,?,?,?, 'active')",
        (ref, SCOPE_A, source, text, hashlib.sha256(text.encode()).hexdigest()),
    )
    db.execute(
        "INSERT INTO yy_m3x_routes VALUES(?,?,?,?,?,?,'passive',?,?)",
        (source, SCOPE_A, "account-a", 1, source, SCOPE_A, 10000, 1),
    )
    candidate = ClaimCandidate(
        subject_id="test-qq/alice-a",
        aspect="口琴爱好",
        value="口琴",
        audience="ordinary_group",
        support=(Support(evidence_id=source, quote=text),),
    )
    result = asyncio.run(
        memory[1].consolidate(
            ConsolidationBatch(
                command_id="f2-person",
                expected_revision=1,
                scope=SCOPE_A,
                evidence_ids=(source,),
                claims=(candidate,),
            )
        )
    )
    assert result["claim_ids"][0] in json.dumps(
        packet(repo, target, topic="口琴爱好").model_dump(mode="json"),
        ensure_ascii=False,
    )
    db.execute(
        "UPDATE yy_person_accounts SET person_id=NULL,revision=revision+1 WHERE id='account-b'"
    )
    from astrbot_plugin_yingying_core.context import Context, ContextRequest
    from astrbot_plugin_yingying_core.contracts import EvidenceRef

    actor = Actor(platform_instance="test-qq", account_id="alice-b", kind="member")
    request = ContextRequest(
        purpose="chat",
        scope=SCOPE_B,
        actor=actor,
        topic="口琴爱好",
        input_cap=None,
        persona_version="v1",
        system_prompt="persona",
        state_revision=0,
        history_evidence_refs=(EvidenceRef(id=target, revision=1),),
        current_message={"role": "user", "content": "口琴爱好"},
    )
    out = Context(repo, lambda: 200).build(
        request,
        memory_subject_ids=(actor.key,),
        memory_target_identity={
            "evidence_id": target,
            "actor_id": actor.key,
            "account_id": "account-b",
            "account_revision": 2,
            "person_id": None,
        },
    )
    assert "口琴" not in json.dumps(out.messages[:-1], ensure_ascii=False)


def test_retrieved_tool_result_is_not_independent_reinforcement(memory):
    from uuid import uuid4
    from astrbot_plugin_yingying_core.contracts import InputEvent
    from astrbot_plugin_yingying_core.ingress import Ingress

    repo, claims, payloads, _ = memory
    identity = str(uuid4())
    text = "retrieved paper"
    payloads[identity] = text
    actor = Actor(platform_instance="test-qq", account_id="reader", kind="service")
    event = InputEvent(
        command_id=identity,
        scope=SCOPE_A,
        actor=actor,
        kind="tool_result",
        occurred_at=100,
        payload_ref=identity,
        digest=hashlib.sha256(text.encode()).hexdigest(),
        adapter_event_id=identity,
    )
    source = asyncio.run(Ingress(repo, lambda: 200).accept(event)).evidence_id
    candidate = ClaimCandidate(
        subject_id=actor.key,
        aspect="paper",
        value=text,
        support=(Support(evidence_id=source, quote=text),),
    )
    result = asyncio.run(
        claims.consolidate(
            ConsolidationBatch(
                command_id="f2-retrieval",
                expected_revision=0,
                scope=SCOPE_A,
                evidence_ids=(source,),
                claims=(candidate,),
            )
        )
    )
    claim = result["claim_ids"][0]
    assert (
        repo.connection.execute(
            "SELECT root_support_count FROM yy_claims WHERE id=?", (claim,)
        ).fetchone()[0]
        == 0
    )
    assert not repo.connection.execute(
        "SELECT 1 FROM yy_projection_dependencies WHERE source_id=?", (claim,)
    ).fetchone()
