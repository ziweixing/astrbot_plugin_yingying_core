"""Offline reset preserves obligations while retiring old recollection."""

import asyncio
import json

import pytest
from astrbot_plugin_yingying_core.contracts import Actor
from astrbot_plugin_yingying_core.memory.claims import (
    ClaimCandidate,
    Claims,
    ConsolidationBatch,
    Support,
)
from astrbot_plugin_yingying_core.memory.consolidation import ConsolidationPlanner
from astrbot_plugin_yingying_core.memory.recall import Recall
from astrbot_plugin_yingying_core.memory_reset import reset
from astrbot_plugin_yingying_core.store import Repository, StoreError
from test_consolidation import add, pipeline as pipeline
from test_f2_memory_tool import scripted_http
from test_f3_native_kb import configured
from test_m3x_qq_native import drain, event


def test_reset_boundary_preserves_obligations_and_new_memory(pipeline):
    repo, clock, payloads, _ = pipeline
    actor = Actor(platform_instance="fixture", account_id="member", kind="member")
    old = add(pipeline, "A", "记住：我喜欢旧糖果")
    scope = "fixture/bot/group/A"
    service = Claims(repo, lambda: clock[0], payloads.read, emit_proposal_jobs=False)

    def batch(command, source, revision, text):
        return ConsolidationBatch(
            command_id=command,
            expected_revision=revision,
            scope=scope,
            evidence_ids=(source.evidence_id,),
            claims=(
                ClaimCandidate(
                    subject_id=actor.key,
                    aspect="糖果偏好",
                    value=text,
                    support=(
                        Support(evidence_id=source.evidence_id, quote="我喜欢" + text),
                    ),
                ),
            ),
        )

    asyncio.run(service.consolidate(batch("old-claim", old, 0, "旧糖果")))
    db = repo.connection
    db.execute(
        "INSERT INTO yy_commitments(id,revision,created_at,updated_at,scope,recipient_id,deliverable,state,due_at,timezone,source_speech_id,source_evidence_id,next_check_at,task_id,source_key,summary_digest,recipient_classification) VALUES('c',1,1,1,?,'member','原有承诺','active',999999,'UTC',NULL,?,999999,NULL,'origin','digest','legacy_unresolved')",
        (scope, old.evidence_id),
    )
    db.execute(
        "INSERT INTO yy_reminders(id,scope,requester_id,recipient_external_id,source_evidence_id,latest_evidence_id,body,due_at,timezone,revision,state,created_at,updated_at) VALUES('r',?,'member','member',?,?,'原有提醒',999999,'UTC',1,'submitted',1,1)",
        (scope, old.evidence_id, old.evidence_id),
    )
    db.execute(
        "INSERT INTO yy_tasks(id,revision,created_at,updated_at,origin,origin_id,scope,goal,spec_json,spec_digest,state,priority,deadline_at) VALUES('t',1,1,1,'user_request','request',?,'授权任务','{}','digest','uncertain',20,999999)",
        (scope,),
    )
    db.execute(
        "INSERT INTO yy_outbox(id,revision,created_at,updated_at,kind,entity_id,payload_ref,state,attempt_count,next_run_at,fence,segment_no) VALUES('o',1,1,1,'task_dispatch','t','t','uncertain',1,1,1,0)"
    )
    db.execute(
        "INSERT INTO yy_speeches(id,revision,created_at,updated_at,scope,cause_id,purpose,text_ref,state,expected_context_revision,expires_at,source_refs_json) VALUES('promise',1,1,1,?,'cause','proactive','promise','queued',0,999999,'[]')",
        (scope,),
    )
    db.execute("UPDATE yy_commitments SET source_speech_id='promise' WHERE id='c'")
    db.execute(
        "INSERT INTO yy_outbox(id,revision,created_at,updated_at,kind,entity_id,payload_ref,state,attempt_count,next_run_at,fence,segment_no) VALUES('promise-out',1,1,1,'speech','promise','promise','prepared',0,1,0,0)"
    )
    tables = (
        "yy_evidence",
        "yy_payloads",
        "yy_commitments",
        "yy_reminders",
        "yy_tasks",
        "yy_outbox",
        "yy_speeches",
    )
    preserved = {
        name: db.execute("SELECT * FROM " + name).fetchall() for name in tables
    }
    cutoff = db.execute("SELECT max(ingest_seq) FROM yy_evidence").fetchone()[0]
    result = reset(repo, command_id="offline-reset", cutoff_seq=cutoff, now=clock[0])
    assert result["counts"]["claims"] == 1
    assert all(
        [tuple(r) for r in db.execute("SELECT * FROM " + name)]
        == [tuple(r) for r in rows]
        for name, rows in preserved.items()
    )
    assert not Recall(repo, clock=lambda: clock[0]).recall(
        scope=scope, subject_ids=(actor.key,), query="旧糖果"
    )["items"]
    assert ConsolidationPlanner(repo, lambda: clock[0]).next_window() is None
    with pytest.raises(StoreError, match="MEMORY_RESET_OLD_SOURCE"):
        asyncio.run(service.consolidate(batch("old-again", old, 1, "旧糖果")))
    clock[0] += 1000
    fresh = add(pipeline, "A", "记住：我喜欢新糖果")
    assert ConsolidationPlanner(repo, lambda: clock[0]).next_window()
    revision = db.execute(
        "SELECT revision FROM yy_memory_watermarks WHERE scope=?", (scope,)
    ).fetchone()[0]
    asyncio.run(service.consolidate(batch("new-claim", fresh, revision, "新糖果")))
    assert reset(repo, command_id="offline-reset", cutoff_seq=cutoff, now=clock[0])[
        "duplicate"
    ]
    assert Recall(repo, clock=lambda: clock[0]).recall(
        scope=scope, subject_ids=(actor.key,), query="新糖果"
    )["items"]
    reopened = Repository(repo.path)
    try:
        assert (
            reopened.connection.execute(
                "SELECT cutoff_seq FROM yy_memory_reset"
            ).fetchone()[0]
            == cutoff
        )
        assert Recall(reopened, clock=lambda: clock[0]).recall(
            scope=scope, subject_ids=(actor.key,), query="新糖果"
        )["items"]
        assert not Recall(reopened, clock=lambda: clock[0]).recall(
            scope=scope, subject_ids=(actor.key,), query="旧糖果"
        )["items"]
    finally:
        reopened.close()


def test_reset_excludes_old_native_history_from_new_prompt(tmp_path, monkeypatch):
    async def run():
        runtime, plugin, _, _ = await configured(tmp_path, monkeypatch, memory=True)
        calls = scripted_http(
            monkeypatch,
            [
                {"role": "assistant", "content": "旧答复"},
                {"role": "assistant", "content": "新答复"},
            ],
        )
        old = event("before-reset", [])
        old.get_message_str = lambda: "独有旧内容火山彩虹"
        await plugin.ingress_event(old)
        await drain(runtime)
        assert (await runtime.send_next())["state"] == "submitted"
        await drain(runtime)
        cutoff = runtime.repository.connection.execute(
            "SELECT max(ingest_seq) FROM yy_evidence"
        ).fetchone()[0]
        reset(
            runtime.repository,
            command_id="native-reset",
            cutoff_seq=cutoff,
            now=runtime.clock(),
        )
        new = event("after-reset", [])
        new.get_message_str = lambda: "请聊聊新话题"
        await plugin.ingress_event(new)
        await drain(runtime)
        serialized = json.dumps(calls[-1]["messages"], ensure_ascii=False)
        assert "独有旧内容火山彩虹" not in serialized and "旧答复" not in serialized
        assert "请聊聊新话题" in serialized
        await plugin.terminate()

    asyncio.run(run())


def test_pending_direct_input_and_changed_cutoff_stop_reset(pipeline):
    repo, clock, _, _ = pipeline
    result = add(pipeline, "A", "需要保留的未处理请求")
    db = repo.connection
    db.execute(
        "INSERT INTO yy_input_routes(evidence_id,directed) VALUES(?,1)",
        (result.evidence_id,),
    )
    cutoff = db.execute("SELECT max(ingest_seq) FROM yy_evidence").fetchone()[0]
    with pytest.raises(StoreError, match="MEMORY_RESET_CUTOFF_CHANGED"):
        reset(repo, command_id="check", cutoff_seq=cutoff + 1, now=clock[0])
    with pytest.raises(StoreError, match="PENDING_DIRECT_INPUT_REQUIRES_REVIEW"):
        reset(repo, command_id="check", cutoff_seq=cutoff, now=clock[0])
    assert not db.execute("SELECT 1 FROM yy_memory_reset").fetchone()
    assert (
        db.execute("SELECT state FROM yy_jobs WHERE id=?", (result.job_id,)).fetchone()[
            0
        ]
        == "pending"
    )
