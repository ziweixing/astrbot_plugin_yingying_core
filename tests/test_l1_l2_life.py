"""Offline continuity of private thoughts, local KB tasks and evidence return."""

import asyncio
import json

import pytest

from astrbot_plugin_yingying_core.contracts import Actor, EvidenceRef
from astrbot_plugin_yingying_core.memory.claims import (
    Claims,
    ConsolidationBatch,
    DerivedCandidate,
    Support,
)
from test_f2_memory_tool import scripted_http
from test_f3_native_kb import configured
from test_m3x_qq_native import event


def decision(action, query="", next_review_at=None):
    return {
        "role": "assistant",
        "content": json.dumps(
            {"action": action, "query": query, "next_review_at": next_review_at},
            ensure_ascii=False,
        ),
    }


async def add_candidate(runtime, plugin):
    message = event("life-source", [])
    message.get_message_str = lambda: "雁门关的故事让我好奇"
    await plugin.ingress_event(message)
    row = runtime.repository.connection.execute(
        "SELECT * FROM yy_evidence WHERE external_id='life-source'"
    ).fetchone()
    proposal = DerivedCandidate(
        text="想了解雁门关的故事",
        support=(Support(evidence_id=row["id"], quote="雁门关的故事让我好奇"),),
    )
    claims = Claims(
        runtime.repository,
        runtime.clock,
        runtime.payloads.read,
        emit_proposal_jobs=False,
    )
    result = await claims.consolidate(
        ConsolidationBatch(
            command_id="life-material",
            expected_revision=0,
            scope=row["scope"],
            evidence_ids=(row["id"],),
            desire_candidates=(proposal,),
        )
    )
    return row, result["proposal_ids"][0]


def test_thought_survives_restart_wakes_and_returns_real_result(tmp_path, monkeypatch):
    from astrbot_plugin_yingying_core.assembly_plugin import assemble_plugin_mvp0
    from test_lifecycle import plugin_class

    async def run():
        runtime, plugin, manager, path = await configured(
            tmp_path, monkeypatch, memory=True
        )
        source, proposal = await add_candidate(runtime, plugin)
        calls = scripted_http(
            monkeypatch,
            [
                decision("later", next_review_at=runtime.clock() + 100000),
                decision("ready", "雁门关"),
                decision("satisfied"),
                decision("ready", "雁门关"),
                decision("later"),
            ],
        )
        assert runtime.life.consume_candidate()
        assert await runtime.life.run_next()
        thought = runtime.repository.connection.execute(
            "SELECT * FROM yy_desires"
        ).fetchone()
        assert thought["state"] == "later" and len(calls) == 1
        assert not await runtime.life.run_next() and len(calls) == 1
        context = plugin.context
        await plugin.terminate()
        runtime, binding, deletions, probe = assemble_plugin_mvp0(context, path)
        plugin = plugin_class()(context, {"enabled": True})
        plugin.bind_runtime(
            runtime, binding, deletion_manifest=deletions, legacy_writer_probe=probe
        )
        await plugin.initialize()
        runtime.background.cancel()
        await asyncio.gather(runtime.background, return_exceptions=True)
        row = runtime.repository.connection.execute(
            "SELECT * FROM yy_desires"
        ).fetchone()
        assert row["id"] == thought["id"] and row["state"] == "later"
        follow = event("new-clue", [])
        follow.get_message_str = lambda: "我又看到雁门关的一段资料"
        await plugin.ingress_event(follow)
        assert await runtime.life.run_next()
        task = runtime.repository.connection.execute(
            "SELECT * FROM yy_tasks WHERE origin='desire'"
        ).fetchone()
        assert (
            task["state"] == "ready"
            and json.loads(task["spec_json"])["query"] == "雁门关"
        )
        assert await runtime.life.run_next()
        task = runtime.repository.connection.execute(
            "SELECT * FROM yy_tasks WHERE id=?", (task["id"],)
        ).fetchone()
        assert task["state"] == "succeeded" and len(manager.calls) == 1
        step = runtime.repository.connection.execute(
            "SELECT result_ref FROM yy_task_steps WHERE task_id=?", (task["id"],)
        ).fetchone()
        evidence = runtime.repository.connection.execute(
            "SELECT * FROM yy_evidence WHERE id=?", (step[0],)
        ).fetchone()
        body = runtime.payloads.read(evidence["payload_ref"], scope=evidence["scope"])
        assert json.loads(body)["observation"]["results"][0]["chunk_id"] == "chunk-7"
        assert runtime.repository.connection.execute(
            "SELECT 1 FROM yy_evidence_dependencies WHERE derived_evidence_id=? AND source_evidence_id=?",
            (evidence["id"], source["id"]),
        ).fetchone()
        assert (
            runtime.repository.connection.execute(
                "SELECT count(*) FROM yy_task_events WHERE task_id=?", (task["id"],)
            ).fetchone()[0]
            == 1
        )
        assert await runtime.life.run_next()
        assert (
            runtime.repository.connection.execute(
                "SELECT state FROM yy_desires WHERE id=?", (thought["id"],)
            ).fetchone()[0]
            == "satisfied"
        )
        assert (
            len(calls) == 3
            and not runtime.repository.connection.execute(
                "SELECT 1 FROM yy_speeches"
            ).fetchone()
        )
        assert not await runtime.life.run_next()
        # A later relevant clue may lead to a distinct continuation task.
        continuation = event("continue-clue", [])
        continuation.get_message_str = lambda: "又看到雁门关的资料"
        await plugin.ingress_event(continuation)
        assert await runtime.life.run_next() and await runtime.life.run_next()
        assert await runtime.life.run_next()
        assert (
            runtime.repository.connection.execute(
                "SELECT count(*) FROM yy_tasks WHERE state='succeeded'"
            ).fetchone()[0]
            == 2
        )
        assert len(calls) == 5 and len(manager.calls) == 2
        from astrbot_plugin_yingying_core.context import ContextRequest

        actor = Actor(
            platform_instance="official", account_id="user-openid", kind="member"
        )
        follow_source = runtime.repository.connection.execute(
            "SELECT id,revision FROM yy_evidence WHERE external_id='continue-clue'"
        ).fetchone()
        request = ContextRequest(
            purpose="chat",
            scope=source["scope"],
            actor=actor,
            topic="雁门关",
            input_cap=None,
            persona_version=runtime.persona_version,
            system_prompt="persona",
            state_revision=0,
            history_evidence_refs=(
                EvidenceRef(id=follow_source["id"], revision=follow_source["revision"]),
            ),
            current_message={"role": "user", "content": "雁门关"},
        )
        context_packet = runtime.context.build(
            request, include_memory=False, include_cards=True
        )
        assert "chunk-7" in json.dumps(context_packet.messages, ensure_ascii=False)
        await runtime.evidence.tombstone(
            command_id="delete-life-root",
            scope=source["scope"],
            evidence_id=source["id"],
            expected_revision=source["revision"],
        )
        assert "chunk-7" not in json.dumps(
            runtime.context.build(
                request, include_memory=False, include_cards=True
            ).messages,
            ensure_ascii=False,
        )
        await plugin.terminate()

    asyncio.run(run())


def test_failed_read_and_cancel_leave_no_false_experience(tmp_path, monkeypatch):
    async def run():
        runtime, plugin, manager, _ = await configured(
            tmp_path, monkeypatch, memory=True
        )
        source, _ = await add_candidate(runtime, plugin)
        calls = scripted_http(monkeypatch, [decision("ready", "雁门关")])
        assert runtime.life.consume_candidate() and await runtime.life.run_next()
        task = runtime.repository.connection.execute(
            "SELECT * FROM yy_tasks"
        ).fetchone()
        manager.fail = True
        assert await runtime.life.run_next()
        assert (
            runtime.repository.connection.execute(
                "SELECT state FROM yy_tasks WHERE id=?", (task["id"],)
            ).fetchone()[0]
            == "failed"
        )
        assert (
            runtime.repository.connection.execute(
                "SELECT state FROM yy_desires"
            ).fetchone()[0]
            == "later"
        )
        assert not runtime.repository.connection.execute(
            "SELECT 1 FROM yy_task_events"
        ).fetchone()
        assert not runtime.repository.connection.execute(
            "SELECT 1 FROM yy_speeches"
        ).fetchone()
        assert not await runtime.life.run_next() and len(calls) == 1
        thought = runtime.repository.connection.execute(
            "SELECT * FROM yy_desires"
        ).fetchone()
        runtime.mind.transition(
            command_id="try-again",
            scope=thought["scope"],
            desire_id=thought["id"],
            expected_revision=thought["revision"],
            state="ready",
        )
        task_id = runtime.life.create_task(thought["id"], "雁门关")
        assert runtime.life.cancel(task_id) == "cancelled"
        assert not await runtime.life.run_next() and len(manager.calls) == 1
        await plugin.terminate()

    asyncio.run(run())


def test_restart_preserves_unknown_and_recovers_result_review(tmp_path, monkeypatch):
    from astrbot_plugin_yingying_core.assembly_plugin import assemble_plugin_mvp0
    from astrbot_plugin_yingying_core.store import StoreError
    from test_lifecycle import plugin_class

    async def restart(plugin, path):
        context = plugin.context
        await plugin.terminate()
        runtime, binding, deletions, probe = assemble_plugin_mvp0(context, path)
        plugin = plugin_class()(context, {"enabled": True})
        plugin.bind_runtime(
            runtime, binding, deletion_manifest=deletions, legacy_writer_probe=probe
        )
        await plugin.initialize()
        runtime.background.cancel()
        await asyncio.gather(runtime.background, return_exceptions=True)
        return runtime, plugin

    async def run():
        runtime, plugin, manager, path = await configured(
            tmp_path, monkeypatch, memory=True
        )
        await add_candidate(runtime, plugin)
        scripted_http(monkeypatch, [decision("ready", "雁门关"), decision("satisfied")])
        assert runtime.life.consume_candidate() and await runtime.life.run_next()
        task = runtime.repository.connection.execute(
            "SELECT id FROM yy_tasks"
        ).fetchone()[0]

        def interrupted(task, evidence_id):
            raise StoreError("TEST_INTERRUPTED")

        monkeypatch.setattr(runtime.life, "_consider_result", interrupted)
        with pytest.raises(StoreError):
            await runtime.life.run_next()
        assert (
            runtime.repository.connection.execute(
                "SELECT state FROM yy_tasks WHERE id=?", (task,)
            ).fetchone()[0]
            == "succeeded"
        )
        assert len(manager.calls) == 1
        runtime, plugin = await restart(plugin, path)
        assert await runtime.life.run_next() and await runtime.life.run_next()
        assert len(manager.calls) == 1
        assert (
            runtime.repository.connection.execute(
                "SELECT count(*) FROM yy_task_events WHERE task_id=?", (task,)
            ).fetchone()[0]
            == 1
        )
        assert (
            runtime.repository.connection.execute(
                "SELECT count(*) FROM yy_jobs WHERE kind='life_execute' AND state='failed'"
            ).fetchone()[0]
            == 1
        )
        result = runtime.life.propose_exploration(
            command_id="private-exploration", text="想了解古代边关"
        )
        scripted_http(monkeypatch, [decision("ready", "边关")])
        assert await runtime.life.run_next()
        second = runtime.repository.connection.execute(
            "SELECT id FROM yy_tasks WHERE origin_id=?", (result["id"],)
        ).fetchone()[0]
        with runtime.repository.transaction() as conn:
            conn.execute("UPDATE yy_tasks SET state='running' WHERE id=?", (second,))
            conn.execute(
                "UPDATE yy_task_steps SET state='running' WHERE task_id=?", (second,)
            )
        runtime, plugin = await restart(plugin, path)
        assert (
            runtime.repository.connection.execute(
                "SELECT state FROM yy_tasks WHERE id=?", (second,)
            ).fetchone()[0]
            == "uncertain"
        )
        assert (
            runtime.repository.connection.execute(
                "SELECT state FROM yy_jobs WHERE kind='life_execute' AND payload_ref=?",
                (second,),
            ).fetchone()[0]
            == "cancelled"
        )
        assert not await runtime.life.run_next() and len(manager.calls) == 1
        assert not runtime.repository.connection.execute(
            "SELECT 1 FROM yy_speeches"
        ).fetchone()
        await plugin.terminate()

    asyncio.run(run())


def test_due_review_runs_in_background_and_later_reschedules(tmp_path, monkeypatch):
    async def run():
        runtime, plugin, manager, _ = await configured(
            tmp_path, monkeypatch, memory=True
        )
        runtime.maintenance_limit = 0
        now = runtime.clock()
        clock = [now]
        monkeypatch.setattr(runtime.life, "clock", lambda: clock[0])
        monkeypatch.setattr(runtime.scheduler, "clock", lambda: clock[0])
        monkeypatch.setattr(runtime, "clock", lambda: clock[0])
        calls = scripted_http(
            monkeypatch,
            [
                decision("later", next_review_at=now + 1000),
                decision("later", next_review_at=now + 2000),
                decision("faded"),
            ],
        )
        runtime.life.propose_exploration(
            command_id="timed-thought", text="想了解古代边关"
        )
        assert await runtime.life.run_next()
        runtime.background = asyncio.create_task(runtime._pump())
        await asyncio.sleep(0.02)
        assert len(calls) == 1
        clock[0] = now + 1000
        runtime.wakeup.set()

        async def wait_for_calls(number):
            for _ in range(200):
                if (
                    len(calls) >= number
                    and not runtime.repository.connection.execute(
                        "SELECT 1 FROM yy_jobs WHERE kind='mind_review' AND state IN ('pending','claimed')"
                    ).fetchone()
                ):
                    return
                await asyncio.sleep(0.01)
            raise AssertionError("background review did not finish")

        await wait_for_calls(2)
        row = runtime.repository.connection.execute(
            "SELECT state,next_review_at FROM yy_desires"
        ).fetchone()
        assert (row["state"], row["next_review_at"]) == ("later", now + 2000)
        clock[0] = now + 2000
        runtime.wakeup.set()
        await wait_for_calls(3)
        assert (
            runtime.repository.connection.execute(
                "SELECT state FROM yy_desires"
            ).fetchone()[0]
            == "faded"
        )
        clock[0] = now + 3000
        runtime.wakeup.set()
        await asyncio.sleep(0.05)
        assert len(calls) == 3 and not manager.calls
        assert not runtime.repository.connection.execute(
            "SELECT 1 FROM yy_speeches"
        ).fetchone()
        await plugin.terminate()

    asyncio.run(run())


def test_background_deadline_wakes_without_input(tmp_path, monkeypatch):
    async def run():
        runtime, plugin, _, _ = await configured(tmp_path, monkeypatch, memory=True)
        runtime.maintenance_limit = 0
        calls = scripted_http(
            monkeypatch,
            [
                decision("later", next_review_at=runtime.clock() + 300),
                decision("faded"),
            ],
        )
        runtime.life.propose_exploration(
            command_id="real-deadline", text="想了解古代边关"
        )
        assert await runtime.life.run_next()
        runtime.background = asyncio.create_task(runtime._pump())
        for _ in range(150):
            if (
                runtime.repository.connection.execute(
                    "SELECT state FROM yy_desires"
                ).fetchone()[0]
                == "faded"
            ):
                break
            await asyncio.sleep(0.01)
        assert len(calls) == 2
        assert (
            runtime.repository.connection.execute(
                "SELECT state FROM yy_desires"
            ).fetchone()[0]
            == "faded"
        )
        await plugin.terminate()

    asyncio.run(run())


def test_legacy_story_review_cannot_create_work(tmp_path, monkeypatch):
    async def run():
        runtime, plugin, _, _ = await configured(tmp_path, monkeypatch, memory=True)
        try:
            runtime.life.propose_exploration(
                command_id="legacy-story", text="还想写守灯人的来信"
            )
            legacy_output = {
                "action": "ready",
                "query": "写守灯人的来信",
                "source": "story",
            }
            calls = scripted_http(
                monkeypatch,
                [{"role": "assistant", "content": json.dumps(legacy_output, ensure_ascii=False)}],
            )
            assert await runtime.life.run_next()
            assert len(calls) == 1
            assert "story" not in calls[0]["messages"][0]["content"]
            db = runtime.repository.connection
            assert db.execute("SELECT active_task_id FROM yy_desires").fetchone()[0] is None
            assert not db.execute("SELECT 1 FROM yy_tasks").fetchone()
            assert not db.execute("SELECT 1 FROM yy_work_versions").fetchone()
            assert not await runtime.life.run_next()
        finally:
            await plugin.terminate()

    asyncio.run(run())
