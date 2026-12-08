"""Local due-window fairness and atomic extraction-output persistence."""

import asyncio
import hashlib

import pytest
from astrbot_plugin_yingying_core.contracts import Actor, InputEvent, ScopeKey
from astrbot_plugin_yingying_core.ingress import Ingress
from astrbot_plugin_yingying_core.memory.claims import Claims, ConsolidationBatch
from astrbot_plugin_yingying_core.memory.consolidation import (
    ConsolidationPlanner,
    ExtractionOutput,
)
from astrbot_plugin_yingying_core.memory.evidence import Evidence
from astrbot_plugin_yingying_core.memory.links import scan_orphans
from astrbot_plugin_yingying_core.memory.payloads import Payloads
from astrbot_plugin_yingying_core.store import Repository, StoreError
from pydantic import ValidationError


@pytest.fixture
def pipeline(tmp_path):
    repo = Repository(tmp_path / "memory.db")
    repo.migrate(now_ms=1)
    clock = [1000]
    payloads = Payloads(repo, lambda: clock[0])
    ingress = Ingress(repo, lambda: clock[0], payloads=payloads)
    yield repo, clock, payloads, ingress
    repo.close()


def add(pipeline, group, text="普通闲聊"):
    _, clock, payloads, ingress = pipeline
    scope = str(ScopeKey("fixture", "bot", "group", group))
    ref = payloads.stage(scope=scope, text=text)
    event = InputEvent(
        command_id=ref,
        scope=scope,
        actor=Actor(platform_instance="fixture", account_id="member", kind="member"),
        kind="message",
        occurred_at=clock[0],
        payload_ref=ref,
        digest=hashlib.sha256(text.encode()).hexdigest(),
        external_message_id=ref,
    )
    return asyncio.run(ingress.accept(event))


def test_idle_scans_and_thresholds_do_not_create_model_work(pipeline):
    repo, clock, _, _ = pipeline
    planner = ConsolidationPlanner(repo, lambda: clock[0])
    for tick in range(0, 86400000, 5000):
        clock[0] = tick
        assert planner.next_window() is None
    assert (
        repo.connection.execute("SELECT count(*) FROM yy_model_calls").fetchone()[0]
        == 0
    )
    clock[0] = 86400000
    add(pipeline, "A")
    assert planner.next_window() is None
    clock[0] += 1800000
    assert planner.next_window().reason_code == "MAX_WAIT"


def test_high_value_cue_is_priority_not_automatic_commitment(pipeline):
    repo, clock, _, _ = pipeline
    add(pipeline, "A", "转发别人说：我答应明天发图")
    window = ConsolidationPlanner(repo, lambda: clock[0]).next_window()
    assert window.reason_code == "HIGH_VALUE_CUE"
    assert repo.connection.execute("SELECT count(*) FROM yy_claims").fetchone()[0] == 0
    assert (
        repo.connection.execute("SELECT count(*) FROM yy_model_calls").fetchone()[0]
        == 0
    )


def test_busy_scope_does_not_starve_other_ready_scope(pipeline):
    repo, clock, payloads, _ = pipeline
    for group in ("A", "B"):
        for _ in range(24):
            add(pipeline, group)
    planner = ConsolidationPlanner(repo, lambda: clock[0])
    first = planner.next_window()
    assert first.scope.endswith("/A") and len(first.evidence_ids) == 24
    claims = Claims(repo, lambda: clock[0], payloads.read)
    asyncio.run(
        claims.consolidate(
            ConsolidationBatch(
                command_id="consume-a",
                expected_revision=0,
                scope=first.scope,
                evidence_ids=first.evidence_ids,
            )
        )
    )
    for _ in range(24):
        add(pipeline, "A")
    assert planner.next_window().scope.endswith("/B")
    with pytest.raises(StoreError, match="INVALID_INPUT"):
        planner.next_window(max_items=49)


def test_output_proposals_are_durable_derived_and_removed_with_source(pipeline):
    repo, clock, payloads, _ = pipeline
    source = add(pipeline, "A", "读过建筑资料，想继续了解")
    scope = str(ScopeKey("fixture", "bot", "group", "A"))
    import json

    output = ExtractionOutput.model_validate_json(
        json.dumps(
            {
                "claims": [],
                "episodes": [
                    {
                        "text": "成员读过资料",
                        "support": [
                            {"evidence_id": source.evidence_id, "quote": "读过建筑资料"}
                        ],
                    }
                ],
                "desire_candidates": [
                    {
                        "text": "了解建筑",
                        "support": [
                            {"evidence_id": source.evidence_id, "quote": "想继续了解"}
                        ],
                    }
                ],
            },
            ensure_ascii=False,
        )
    )
    batch = ConsolidationBatch(
        command_id="extract",
        expected_revision=0,
        scope=scope,
        evidence_ids=(source.evidence_id,),
        claims=output.claims,
        episodes=output.episodes,
        desire_candidates=output.desire_candidates,
    )
    service = Claims(repo, lambda: clock[0], payloads.read)
    result = asyncio.run(service.consolidate(batch))
    assert len(result["proposal_ids"]) == 2 and result["claim_ids"] == []
    assert asyncio.run(service.consolidate(batch)) == result
    assert (
        repo.connection.execute("SELECT count(*) FROM yy_evidence").fetchone()[0] == 1
    )
    assert [
        row[0]
        for row in repo.connection.execute("SELECT state FROM yy_memory_proposals")
    ] == ["candidate", "candidate"]
    assert (
        repo.connection.execute(
            "SELECT count(*) FROM yy_jobs WHERE kind IN ('episode_candidate','desire_candidate')"
        ).fetchone()[0]
        == 2
    )
    assert scan_orphans(repo.connection) == []
    asyncio.run(
        Evidence(repo, lambda: clock[0]).tombstone(
            command_id="delete",
            scope=scope,
            evidence_id=source.evidence_id,
            expected_revision=1,
        )
    )
    assert all(
        row[0] == "" and row[1] == "redacted"
        for row in repo.connection.execute("SELECT text,state FROM yy_memory_proposals")
    )
    assert all(
        row[0] == "cancelled"
        for row in repo.connection.execute(
            "SELECT state FROM yy_jobs WHERE kind IN ('episode_candidate','desire_candidate')"
        )
    )
    with pytest.raises(ValidationError):
        ExtractionOutput.model_validate_json('{"claims":[],"grant":"forged"}')
