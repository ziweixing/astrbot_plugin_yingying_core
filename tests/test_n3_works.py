"""Archived fiction isolation and life worker recovery contracts."""

import asyncio
import json

import pytest

from astrbot_plugin_yingying_core import assembly_plugin
from astrbot_plugin_yingying_core.activity_view import read_activity
from test_f2_memory_tool import scripted_http
from test_f3_native_kb import configured
from test_l1_l2_life import add_candidate, decision
from test_l3_social import setup as social_setup
from test_lifecycle import plugin_class
from test_m3x_qq_native import drain
from test_n1_n2_exploration import Web


def message(content):
    return {"role": "assistant", "content": json.dumps(content, ensure_ascii=False)}


def model_material(call):
    return json.loads(call["messages"][-1]["content"])


async def reopen(plugin, profile):
    context = plugin.context
    await plugin.terminate()
    runtime, binding, deletions, probe = assembly_plugin.assemble_plugin_mvp0(
        context, profile
    )
    plugin = plugin_class()(context, {"enabled": True})
    plugin.bind_runtime(
        runtime, binding, deletion_manifest=deletions, legacy_writer_probe=probe
    )
    await plugin.initialize()
    runtime.background.cancel()
    await asyncio.gather(runtime.background, return_exceptions=True)
    return runtime, plugin


def web_review():
    return message({"action": "ready", "source": "web", "query": "边关史料"})


@pytest.mark.parametrize("job_kind", ["mind_review", "life_execute"])
def test_life_timeout_keeps_background_running(tmp_path, monkeypatch, job_kind):
    async def run():
        runtime, plugin, _, _ = await configured(tmp_path, monkeypatch, memory=True)
        try:
            runtime.web_reading = Web()
            runtime.life.propose_exploration(
                command_id="slow", text="我想找一段边关史料"
            )
            if job_kind == "life_execute":
                scripted_http(monkeypatch, [web_review()])
                assert await runtime.life.run_next()
            db = runtime.repository.connection
            job_id = db.execute(
                "SELECT id FROM yy_jobs WHERE kind=? AND state='pending'", (job_kind,)
            ).fetchone()[0]
            runtime.lease_ms = 1200
            initial_gen = runtime.generation
            wait_until = runtime.clock() + runtime.lease_ms

            requested, expire_request = asyncio.Event(), asyncio.Event()

            async def before_response(attempt):
                if attempt == 1:
                    requested.set()
                    await expire_request.wait()
                    raise TimeoutError

            calls = scripted_http(
                monkeypatch, [None, decision("faded")], before_response=before_response
            )
            # Let the timeout escape the real model gateway with the worker running.
            runtime.background = asyncio.create_task(runtime._serve())
            async with asyncio.timeout(6):
                await requested.wait()
                runtime.life.propose_exploration(
                    command_id="next", text="想起窗边那盏灯"
                )
                expire_request.set()
                while runtime.clock() <= wait_until or len(calls) < 2:
                    await asyncio.sleep(0.01)
            runtime.require_ready()
            assert runtime.generation == initial_gen
            assert not runtime.background.done()
            expected_failure = (
                "WEB_TIMEOUT" if job_kind == "life_execute" else "LIFE_FAILED"
            )
            assert db.execute(
                "SELECT state,reason_code FROM yy_jobs WHERE id=?", (job_id,)
            ).fetchone()[:] == ("failed", expected_failure)
            failed_calls = db.execute(
                "SELECT state,failure_code FROM yy_model_calls WHERE root_task_id=?",
                (job_id,),
            ).fetchall()
            assert [tuple(call) for call in failed_calls] == [
                ("unknown", "MODEL_REQUEST_FAILED")
            ]
            assert (
                db.execute(
                    "SELECT state FROM yy_desires WHERE text=?", ("想起窗边那盏灯",)
                ).fetchone()[0]
                == "faded"
            )
            assert len(calls) == 2
            if job_kind == "life_execute":
                assert db.execute(
                    "SELECT t.state,s.state,s.operation_id FROM yy_tasks t "
                    "JOIN yy_task_steps s ON s.task_id=t.id"
                ).fetchone()[:] == ("failed", "failed", "WEB_TIMEOUT")
                assert not db.execute("SELECT 1 FROM yy_task_candidates").fetchone()
        finally:
            await plugin.terminate()

    asyncio.run(run())


@pytest.mark.parametrize(
    ("task_state", "step_state", "final_state", "reason"),
    [
        ("ready", "prepared", "cancelled", "AUTONOMOUS_FICTION_DISABLED"),
        ("running", "running", "failed", "WORK_INTERRUPTED"),
    ],
)
def test_legacy_story_task_releases_thought_after_restart(
    tmp_path, monkeypatch, task_state, step_state, final_state, reason
):
    async def run():
        runtime, plugin, _, profile = await configured(
            tmp_path, monkeypatch, memory=True
        )
        try:
            runtime.web_reading = Web()
            runtime.life.propose_exploration(
                command_id="old-story", text="我想写一封信"
            )
            scripted_http(monkeypatch, [web_review()])
            assert await runtime.life.run_next()
            # Recreate a database left by the old scheduler using a valid task envelope.
            db = runtime.repository.connection
            task_id = db.execute("SELECT id FROM yy_tasks").fetchone()[0]
            db.execute(
                "UPDATE yy_tasks SET state=?, spec_json=? WHERE id=?",
                (task_state, '{"executor":"story","operation":"compose"}', task_id),
            )
            db.execute(
                "UPDATE yy_task_steps SET state=?, capability_id='story_write' WHERE task_id=?",
                (step_state, task_id),
            )
            calls = scripted_http(monkeypatch, [])
            runtime, plugin = await reopen(plugin, profile)
            db = runtime.repository.connection
            assert db.execute(
                "SELECT t.state,s.state,s.operation_id,d.state,d.active_task_id FROM yy_tasks t "
                "JOIN yy_task_steps s ON s.task_id=t.id JOIN yy_desires d ON d.id=t.origin_id"
            ).fetchone()[:] == (final_state, final_state, reason, "later", None)
            assert (
                db.execute(
                    "SELECT state FROM yy_jobs WHERE kind='life_execute' AND payload_ref=?",
                    (task_id,),
                ).fetchone()[0]
                == "cancelled"
            )
            assert not db.execute("SELECT 1 FROM yy_work_versions").fetchone()
            assert not await runtime.life.run_next()
            assert not calls
        finally:
            await plugin.terminate()

    asyncio.run(run())


def test_legacy_story_archive_is_readable_and_never_a_share_candidate(
    tmp_path, monkeypatch
):
    async def run():
        runtime, plugin, _, _ = await social_setup(tmp_path, monkeypatch)
        profile = tmp_path / "profile.json"
        try:
            source, _ = await add_candidate(runtime, plugin)
            scripted_http(monkeypatch, [{"role": "assistant", "content": "嗯。"}])
            assert await runtime.run_next()
            assert (await runtime.send_next())["state"] == "submitted"
            await drain(runtime)
            scope = source["scope"]
            now = runtime.clock()
            title = "送给守灯人的信"
            body = "守灯人把灯往窗边推出半寸。"
            with runtime.repository.transaction() as db:
                db.execute(
                    "INSERT INTO yy_tasks(id,revision,created_at,updated_at,origin,origin_id,"
                    "scope,goal,spec_json,spec_digest,state,priority,deadline_at) "
                    "VALUES('old-task',1,?,?,'desire',?,?,?,?,'legacy','succeeded',40,?)",
                    (now, now, source["id"], scope, title, '{"executor":"story"}', now),
                )
                evidence_id = runtime.ingress.task_result(
                    db,
                    task_id="old-task",
                    event_id="story:old-task",
                    body=json.dumps(
                        {
                            "type": "story_revision",
                            "task_id": "old-task",
                            "observation": {
                                "work_id": "old-story",
                                "version": 1,
                                "title": title,
                            },
                        },
                        ensure_ascii=False,
                    ),
                )
                db.execute(
                    "INSERT INTO yy_work_versions(work_id,version,task_id,evidence_id,scope,"
                    "created_at,title,body,progress,next_intent) "
                    "VALUES('old-story',1,'old-task',?,?,?,?,?,'完成','')",
                    (evidence_id, scope, now, title, body),
                )
                db.execute(
                    "INSERT INTO yy_task_steps VALUES('old-task',0,'story_write','succeeded',NULL,?)",
                    (evidence_id,),
                )
                db.execute(
                    "INSERT INTO yy_task_candidates(task_id,evidence_id,state,social_state) "
                    "VALUES('old-task',?,'candidate','pending')",
                    (evidence_id,),
                )
            calls = scripted_http(monkeypatch, [])
            assert not runtime.social.schedule()
            runtime, plugin = await reopen(plugin, profile)
            archive = runtime.life.works.get(
                scope=scope, work_id="old-story", version=1
            )
            assert archive["title"] == title and archive["body"] == body
            assert (
                runtime.life.works.get(scope="internal/yingying", work_id="old-story")
                is None
            )
            assert read_activity(runtime)["works"][0]["body"] == body
            assert not runtime.social.schedule()
            assert not await runtime.life.run_next()
            assert not runtime.repository.connection.execute(
                "SELECT 1 FROM yy_jobs WHERE kind='social_share' OR dedup_key LIKE 'social-result:%'"
            ).fetchone()
            assert not calls

            await runtime.evidence.tombstone(
                command_id="delete-archived-story",
                scope=scope,
                evidence_id=evidence_id,
                expected_revision=1,
            )
            assert runtime.life.works.get(scope=scope, work_id="old-story") is None
            assert read_activity(runtime)["works"] == []
        finally:
            await plugin.terminate()

    asyncio.run(run())
