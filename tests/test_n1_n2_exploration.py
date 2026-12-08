"""Offline production opportunity and web exploration chain."""

import asyncio
import json

from astrbot_plugin_yingying_core.activity_view import read_activity
from test_f2_memory_tool import scripted_http
from test_f3_native_kb import configured
from test_l1_l2_life import add_candidate, decision


def reply(question, basis="来自近期经历"):
    return {
        "role": "assistant",
        "content": json.dumps(
            {"question": question, "basis": basis}, ensure_ascii=False
        ),
    }


def tool(name, arg, value, identity):
    return {
        "role": "assistant",
        "content": None,
        "tool_calls": [
            {
                "id": identity,
                "type": "function",
                "function": {
                    "name": name,
                    "arguments": json.dumps({arg: value}, ensure_ascii=False),
                },
            }
        ],
    }


class Web:
    def __init__(self, fail=False):
        self.fail = fail
        self.calls = []

    async def search(self, query):
        self.calls.append(("search", query))
        return {
            "status": "ok",
            "query": query,
            "queried_at": 123,
            "results": [
                {"url": "https://example.test/a", "title": "史料", "snippet": "摘要"}
            ],
        }

    async def read(self, url):
        self.calls.append(("read", url))
        if self.fail:
            return {"status": "error", "url": url, "read_at": 124}
        return {
            "status": "ok",
            "url": url,
            "read_at": 124,
            "range": "extracted text",
            "content": "正文 ![图](https://example.test/image.png)",
        }


def test_background_opportunity_web_result_and_reconsideration(tmp_path, monkeypatch):
    async def run():
        runtime, plugin, manager, _ = await configured(
            tmp_path, monkeypatch, memory=True
        )
        source, _ = await add_candidate(runtime, plugin)
        runtime.web_reading = web = Web()
        ready = decision("ready", "边关贸易")
        ready["content"] = json.dumps(
            {
                "action": "ready",
                "query": "边关贸易",
                "source": "web",
                "next_review_at": None,
            },
            ensure_ascii=False,
        )
        calls = scripted_http(
            monkeypatch,
            [
                reply("古代边关如何贸易？"),
                ready,
                tool("web_search", "query", "边关贸易", "s1"),
                tool("web_open", "url", "https://example.test/a", "r1"),
                {"role": "assistant", "content": "边关贸易值得继续了解"},
                decision("later"),
            ],
        )
        assert runtime.life.schedule_exploration()
        assert await runtime.life.run_next()
        thought = runtime.repository.connection.execute(
            "SELECT * FROM yy_desires WHERE origin='exploratory'"
        ).fetchone()
        assert (
            thought["text"] == "古代边关如何贸易？"
            and thought["scope"] == source["scope"]
        )
        assert await runtime.life.run_next()
        task = runtime.repository.connection.execute(
            "SELECT * FROM yy_tasks WHERE origin='desire'"
        ).fetchone()
        assert json.loads(task["spec_json"])["executor"] == "web"
        assert json.loads(task["spec_json"])["target"]["platform"] == "web"
        assert source["actor_id"] in json.dumps(
            calls[0]["messages"], ensure_ascii=False
        )
        assert await runtime.life.run_next()
        result = runtime.repository.connection.execute(
            "SELECT e.* FROM yy_task_steps s JOIN yy_evidence e ON e.id=s.result_ref WHERE s.task_id=?",
            (task["id"],),
        ).fetchone()
        observation = json.loads(
            runtime.payloads.read(result["payload_ref"], scope=result["scope"])
        )["observation"]
        assert observation["results"][0]["title"] == "史料"
        assert (
            "![图]" in observation["results"][0]["content"]
            and observation["reflection"] == "边关贸易值得继续了解"
        )
        assert web.calls == [("search", "边关贸易"), ("read", "https://example.test/a")]
        assert await runtime.life.run_next()
        assert not runtime.repository.connection.execute(
            "SELECT 1 FROM yy_speeches"
        ).fetchone()
        assert len(calls) == 6
        from test_m3x_qq_native import event

        message = event("continuation", [])
        message.get_message_str = lambda: "边关贸易的新线索"
        await plugin.ingress_event(message)
        more = scripted_http(
            monkeypatch,
            [
                ready,
                tool("web_open", "url", "https://example.test/a", "old"),
                tool("web_open", "url", "https://example.test/b", "new"),
                {"role": "assistant", "content": "继续阅读了另一份材料"},
                decision("later"),
            ],
        )
        assert (
            await runtime.life.run_next()
            and await runtime.life.run_next()
            and await runtime.life.run_next()
        )
        assert web.calls.count(("read", "https://example.test/a")) == 1
        assert web.calls[-1] == ("read", "https://example.test/b")
        assert "正文" in json.dumps(more[1]["messages"], ensure_ascii=False)
        db = runtime.repository.connection
        derived = db.execute(
            "SELECT d.derived_evidence_id FROM yy_evidence_dependencies d "
            "WHERE d.source_evidence_id=?",
            (result["id"],),
        ).fetchone()
        assert derived is not None
        await runtime.evidence.tombstone_roots(
            command_id="delete-prior-web-result",
            scope=result["scope"],
            roots=((result["id"], result["revision"]),),
        )
        deleted = db.execute(
            "SELECT status,payload_ref FROM yy_evidence WHERE id=?", (derived[0],)
        ).fetchone()
        assert tuple(deleted) == ("deleted", "")
        await plugin.terminate()

    asyncio.run(run())


def test_no_idea_and_failed_read_do_not_claim_success(tmp_path, monkeypatch):
    async def run():
        runtime, plugin, _, _ = await configured(tmp_path, monkeypatch, memory=True)
        await add_candidate(runtime, plugin)
        calls = scripted_http(monkeypatch, [reply("")])
        assert runtime.life.schedule_exploration() and await runtime.life.run_next()
        assert not runtime.life.schedule_exploration()
        assert not runtime.repository.connection.execute(
            "SELECT 1 FROM yy_desires WHERE origin='exploratory'"
        ).fetchone()
        assert len(calls) == 1
        runtime.web_reading = Web(fail=True)
        runtime.life.propose_exploration(command_id="new", text="边关贸易")
        ready = decision("ready", "边关贸易")
        ready["content"] = json.dumps(
            {
                "action": "ready",
                "query": "边关贸易",
                "source": "web",
                "next_review_at": None,
            }
        )
        scripted_http(
            monkeypatch,
            [
                ready,
                tool("web_open", "url", "https://example.test/a", "r1"),
                {"role": "assistant", "content": "没读到"},
            ],
        )
        assert await runtime.life.run_next() and await runtime.life.run_next()
        assert (
            runtime.repository.connection.execute(
                "SELECT state FROM yy_tasks WHERE origin='desire'"
            ).fetchone()[0]
            == "failed"
        )
        assert not runtime.repository.connection.execute(
            "SELECT 1 FROM yy_task_candidates"
        ).fetchone()
        await plugin.terminate()

    asyncio.run(run())


def test_actual_background_pump_creates_and_reviews_thought(tmp_path, monkeypatch):
    from test_m3x_qq_native import event

    async def run():
        runtime, plugin, _, _ = await configured(tmp_path, monkeypatch, memory=True)
        message = event("pump-source", [])
        message.get_message_str = lambda: "我刚读到古代边关的一段故事"
        await plugin.ingress_event(message)
        runtime.repository.connection.execute(
            "UPDATE yy_jobs SET state='cancelled' WHERE kind='ingress'"
        )
        runtime.maintenance_limit = 0
        scheduled = runtime.clock() + 100000
        scripted_http(
            monkeypatch,
            [reply("边关的人怎样通信？"), decision("later", next_review_at=scheduled)],
        )
        worker = asyncio.create_task(runtime._pump())
        for _ in range(500):
            await asyncio.sleep(0.01)
            row = runtime.repository.connection.execute(
                "SELECT state FROM yy_desires WHERE origin='exploratory'"
            ).fetchone()
            if row and row["state"] == "later":
                break
        worker.cancel()
        await asyncio.gather(worker, return_exceptions=True)
        assert row and row["state"] == "later"
        assert (
            runtime.repository.connection.execute(
                "SELECT state FROM yy_jobs WHERE kind='life_opportunity'"
            ).fetchone()[0]
            == "completed"
        )
        connection = runtime.repository.connection
        before = connection.total_changes
        activity = read_activity(runtime)
        interest = activity["interests"][0]
        opportunity = activity["opportunities"][0]
        assert interest["source"]["id"] == opportunity["source_id"]
        assert opportunity["state"] == "completed"
        assert activity["waiting_reviews"] == 1
        assert activity["next_review_at"] == interest["next_review_at"]
        assert connection.total_changes == before
        source = interest["source"]
        await runtime.evidence.tombstone(
            command_id="delete-observed-source",
            scope=connection.execute("SELECT scope FROM yy_evidence WHERE id=?", (source["id"],)).fetchone()[0],
            evidence_id=source["id"], expected_revision=1,
        )
        activity = read_activity(runtime)
        assert not activity["interests"] and not activity["opportunities"]
        await plugin.terminate()

    asyncio.run(run())


def test_same_question_from_new_material_is_not_recreated(tmp_path, monkeypatch):
    from test_m3x_qq_native import event

    async def run():
        runtime, plugin, _, _ = await configured(tmp_path, monkeypatch, memory=True)
        await add_candidate(runtime, plugin)
        scripted_http(monkeypatch, [reply("边关的人怎样通信？"), decision("later")])
        assert (
            runtime.life.schedule_exploration()
            and await runtime.life.run_next()
            and await runtime.life.run_next()
        )
        message = event("another-source", [])
        message.get_message_str = lambda: "今天读到海洋生态"
        await plugin.ingress_event(message)
        runtime.repository.connection.execute(
            "UPDATE yy_jobs SET created_at=created_at-? WHERE kind='life_opportunity'",
            (7 * 3600000,),
        )
        scripted_http(monkeypatch, [reply("边关的人怎样通信？")])
        assert runtime.life.schedule_exploration() and await runtime.life.run_next()
        assert (
            runtime.repository.connection.execute(
                "SELECT count(*) FROM yy_desires WHERE origin='exploratory'"
            ).fetchone()[0]
            == 1
        )
        await plugin.terminate()

    asyncio.run(run())


def test_reset_cutoff_excludes_old_material_and_delete_invalidates_thought(
    tmp_path, monkeypatch
):
    from astrbot_plugin_yingying_core.memory.evidence import Evidence
    from astrbot_plugin_yingying_core.memory_reset import reset
    from test_m3x_qq_native import event

    async def run():
        runtime, plugin, _, _ = await configured(tmp_path, monkeypatch, memory=True)
        old, _ = await add_candidate(runtime, plugin)
        runtime.repository.connection.execute(
            "UPDATE yy_jobs SET state='cancelled' WHERE kind='ingress'"
        )
        cutoff = runtime.repository.connection.execute(
            "SELECT max(ingest_seq) FROM yy_evidence"
        ).fetchone()[0]
        reset(
            runtime.repository,
            command_id="test-reset",
            cutoff_seq=cutoff,
            now=runtime.clock(),
        )
        assert not runtime.life.schedule_exploration()
        message = event("after-reset", [])
        message.get_message_str = lambda: "新资料是海洋生态"
        await plugin.ingress_event(message)
        current = runtime.repository.connection.execute(
            "SELECT * FROM yy_evidence WHERE external_id='after-reset'"
        ).fetchone()
        calls = scripted_http(monkeypatch, [reply("海洋生态如何变化？")])
        assert runtime.life.schedule_exploration() and await runtime.life.run_next()
        assert "雁门关的故事让我好奇" not in json.dumps(calls[0], ensure_ascii=False)
        thought = runtime.repository.connection.execute(
            "SELECT * FROM yy_desires WHERE origin='exploratory' AND source_invalidated=0"
        ).fetchone()
        await Evidence(runtime.repository, runtime.clock).tombstone_roots(
            command_id="delete-source",
            scope=current["scope"],
            roots=((current["id"], current["revision"]),),
        )
        assert (
            runtime.repository.connection.execute(
                "SELECT source_invalidated FROM yy_desires WHERE id=?", (thought["id"],)
            ).fetchone()[0]
            == 1
        )
        await plugin.terminate()

    asyncio.run(run())


def test_host_search_and_extraction_adapter(tmp_path, monkeypatch):
    import sys
    from types import ModuleType, SimpleNamespace
    from astrbot_plugin_yingying_core.adapters.web_reading import WebReading

    host = ModuleType("astrbot.core.tools.web_search_tools")
    seen = []

    async def search(settings, payload):
        seen.append(("search", payload))
        return [
            SimpleNamespace(url="https://example.test/a", title="题目", snippet="摘要")
        ]

    async def extract(settings, payload):
        seen.append(("extract", payload))
        return [
            {
                "url": "https://example.test/a",
                "raw_content": "正文 ![图](image.png)",
                "images": ["https://example.test/from-api.jpg"],
            }
        ]

    host._tavily_search, host._tavily_extract = search, extract
    monkeypatch.setitem(sys.modules, "astrbot.core.tools.web_search_tools", host)

    async def run():
        adapter = WebReading({"websearch_tavily_key": ["fixture"]}, lambda: 123)
        found = await adapter.search("查询")
        page = await adapter.read(found["results"][0]["url"])
        assert found["results"][0]["snippet"] == "摘要"
        assert page["content"] == "正文 ![图](image.png)" and page["read_at"] == 123
        assert page["images"] == ["https://example.test/from-api.jpg"]
        assert seen[1][1] == {
            "urls": ["https://example.test/a"],
            "extract_depth": "advanced",
            "include_images": True,
        }

    asyncio.run(run())


def test_opportunity_can_continue_through_existing_knowledge_base(
    tmp_path, monkeypatch
):
    async def run():
        runtime, plugin, manager, _ = await configured(
            tmp_path, monkeypatch, memory=True
        )
        await add_candidate(runtime, plugin)
        scripted_http(
            monkeypatch,
            [reply("雁门关为何重要？"), decision("ready", "雁门关"), decision("later")],
        )
        assert runtime.life.schedule_exploration()
        assert await runtime.life.run_next()
        assert await runtime.life.run_next()
        assert await runtime.life.run_next()
        assert (
            manager.calls
            and runtime.repository.connection.execute(
                "SELECT state FROM yy_tasks WHERE origin='desire'"
            ).fetchone()[0]
            == "succeeded"
        )
        assert await runtime.life.run_next()
        await plugin.terminate()

    asyncio.run(run())


def _web_ready():
    return {
        "role": "assistant",
        "content": json.dumps(
            {
                "action": "ready",
                "query": "边关贸易",
                "source": "web",
                "next_review_at": None,
            },
            ensure_ascii=False,
        ),
    }


def test_long_and_multiple_pages_are_archived_and_reusable(tmp_path, monkeypatch):
    from astrbot_plugin_yingying_core.memory.evidence import Evidence
    from test_m3x_qq_native import event

    class LongWeb(Web):
        async def read(self, url):
            self.calls.append(("read", url))
            return {
                "status": "ok",
                "url": url,
                "content": "长正文" * 9000 + "尾部 ![图](image.png)",
                "range": "extracted text",
                "read_at": 124,
                "images": ["https://example.test/image.png"],
            }

    async def run():
        runtime, plugin, _, _ = await configured(tmp_path, monkeypatch, memory=True)
        source, _ = await add_candidate(runtime, plugin)
        runtime.web_reading = LongWeb()
        initial_calls = scripted_http(
            monkeypatch,
            [
                reply("古代边关如何贸易？"),
                _web_ready(),
                tool("web_open", "url", "https://example.test/a", "a"),
                tool("web_open", "url", "https://example.test/b", "b"),
                {"role": "assistant", "content": "我了解到边关贸易依赖驿站运输。"},
                decision("later"),
            ],
        )
        assert (
            runtime.life.schedule_exploration()
            and await runtime.life.run_next()
            and await runtime.life.run_next()
            and await runtime.life.run_next()
        )
        db = runtime.repository.connection
        task = db.execute("SELECT * FROM yy_tasks WHERE origin='desire'").fetchone()
        assert task["state"] == "succeeded"
        evidence = db.execute(
            "SELECT e.* FROM yy_task_steps s JOIN yy_evidence e ON e.id=s.result_ref WHERE s.task_id=?",
            (task["id"],),
        ).fetchone()
        compact = json.loads(
            runtime.payloads.read(evidence["payload_ref"], scope=evidence["scope"])
        )
        assert compact["observation"]["archive_refs"]
        result = runtime.life._read_web_observation(compact, evidence["scope"])
        assert len(result["results"]) == 2 and result["results"][0]["content"].endswith(
            "尾部 ![图](image.png)"
        )
        assert result["results"][0]["images"] == ["https://example.test/image.png"]
        from astrbot_plugin_yingying_core.context import ContextRequest
        from astrbot_plugin_yingying_core.contracts import Actor

        request = ContextRequest(
            purpose="chat",
            scope=source["scope"],
            actor=Actor(
                platform_instance="official", account_id="user-openid", kind="member"
            ),
            topic="边关贸易",
            input_cap=None,
            persona_version=runtime.persona_version,
            system_prompt="persona",
            state_revision=0,
            current_message={"role": "user", "content": "边关贸易呢？"},
        )

        def chat_context():
            return json.dumps(
                runtime.context.build(
                    request, include_memory=False, include_cards=True
                ).messages,
                ensure_ascii=False,
            )

        assert "我了解到边关贸易依赖驿站运输" in chat_context()
        assert "https://example.test/a" in chat_context()
        projection = db.execute(
            "SELECT * FROM yy_projections WHERE input_watermark=?", (evidence["id"],)
        ).fetchone()
        assert db.execute(
            "SELECT 1 FROM yy_projection_dependencies WHERE projection_id=? AND source_kind='evidence' AND source_id=?",
            (projection["id"], evidence["id"]),
        ).fetchone()
        assert await runtime.life.run_next()
        assert "尾部 ![图]" in json.dumps(
            initial_calls[-1]["messages"], ensure_ascii=False
        )
        message = event("long-continue", [])
        message.get_message_str = lambda: "边关贸易的新资料"
        await plugin.ingress_event(message)
        calls = scripted_http(
            monkeypatch,
            [
                _web_ready(),
                tool("web_open", "url", "https://example.test/c", "c"),
                {"role": "assistant", "content": "续读"},
                decision("later"),
            ],
        )
        assert (
            await runtime.life.run_next()
            and await runtime.life.run_next()
            and await runtime.life.run_next()
        )
        assert "尾部 ![图]" in json.dumps(calls[1]["messages"], ensure_ascii=False)
        refs = compact["observation"]["archive_refs"]
        await Evidence(runtime.repository, runtime.clock).tombstone_roots(
            command_id="delete-long",
            scope=source["scope"],
            roots=((source["id"], source["revision"]),),
        )
        assert all(
            db.execute("SELECT status FROM yy_payloads WHERE id=?", (ref,)).fetchone()[
                0
            ]
            == "redacted"
            for ref in refs
        )
        assert (
            db.execute(
                "SELECT status FROM yy_projections WHERE id=?", (projection["id"],)
            ).fetchone()[0]
            == "redacted"
        )
        assert "我了解到边关贸易依赖驿站运输" not in chat_context()
        await plugin.terminate()

    asyncio.run(run())


def test_actual_url_deduplicated_in_current_and_previous_readings(
    tmp_path, monkeypatch
):
    from test_m3x_qq_native import event

    class RedirectWeb(Web):
        async def read(self, url):
            self.calls.append(("read", url))
            return {
                "status": "ok",
                "url": "https://example.test/canonical",
                "content": "同一正文",
                "range": "complete extraction",
                "read_at": 124,
            }

    async def run():
        runtime, plugin, _, _ = await configured(tmp_path, monkeypatch, memory=True)
        await add_candidate(runtime, plugin)
        runtime.web_reading = RedirectWeb()
        scripted_http(
            monkeypatch,
            [
                reply("古代边关如何贸易？"),
                _web_ready(),
                tool("web_open", "url", "https://example.test/a", "a"),
                tool("web_open", "url", "https://example.test/b", "b"),
                {"role": "assistant", "content": "一份材料"},
                decision("later"),
            ],
        )
        assert (
            runtime.life.schedule_exploration()
            and await runtime.life.run_next()
            and await runtime.life.run_next()
            and await runtime.life.run_next()
        )
        db = runtime.repository.connection
        row = db.execute(
            "SELECT e.* FROM yy_task_steps s JOIN yy_evidence e ON e.id=s.result_ref"
        ).fetchone()
        data = json.loads(runtime.payloads.read(row["payload_ref"], scope=row["scope"]))
        assert len(data["observation"]["results"]) == 1
        assert await runtime.life.run_next()
        message = event("redirect-continue", [])
        message.get_message_str = lambda: "边关贸易的新线索"
        await plugin.ingress_event(message)
        scripted_http(
            monkeypatch,
            [
                _web_ready(),
                tool("web_open", "url", "https://example.test/third", "c"),
                {"role": "assistant", "content": "是以前读过的"},
            ],
        )
        assert await runtime.life.run_next() and await runtime.life.run_next()
        assert (
            db.execute(
                "SELECT count(*) FROM yy_tasks WHERE state='succeeded'"
            ).fetchone()[0]
            == 1
        )
        assert (
            db.execute("SELECT count(*) FROM yy_tasks WHERE state='failed'").fetchone()[
                0
            ]
            == 1
        )
        await plugin.terminate()

    asyncio.run(run())


def test_web_requests_timeout_and_release_task(tmp_path, monkeypatch):
    import pytest
    from astrbot_plugin_yingying_core.store import StoreError

    class SlowWeb(Web):
        def __init__(self, operation):
            super().__init__()
            self.operation = operation

        async def search(self, query):
            if self.operation == "search":
                await asyncio.sleep(2)
            return await super().search(query)

        async def read(self, url):
            if self.operation == "read":
                await asyncio.sleep(2)
            return await super().read(url)

    async def run(operation, path):
        runtime, plugin, _, _ = await configured(path, monkeypatch, memory=True)
        runtime.web_reading = SlowWeb(operation)
        runtime.life.propose_exploration(
            command_id="slow-" + operation, text="边关贸易"
        )
        name, arg, value = (
            ("web_search", "query", "边关贸易")
            if operation == "search"
            else ("web_open", "url", "https://example.test/a")
        )
        scripted_http(monkeypatch, [_web_ready(), tool(name, arg, value, "slow")])
        assert await runtime.life.run_next()
        claim = runtime.scheduler.claim

        def short_claim(*args, **kwargs):
            job = claim(*args, **kwargs)
            if job and job["kind"] == "life_execute":
                deadline = runtime.clock() + 1800
                runtime.repository.connection.execute(
                    "UPDATE yy_jobs SET lease_until=? WHERE id=?", (deadline, job["id"])
                )
                job["lease_until"] = deadline
            return job

        monkeypatch.setattr(runtime.scheduler, "claim", short_claim)
        with pytest.raises(StoreError, match="WEB_TIMEOUT"):
            await runtime.life.run_next()
        db = runtime.repository.connection
        assert (
            db.execute("SELECT state FROM yy_tasks WHERE origin='desire'").fetchone()[0]
            == "failed"
        )
        assert db.execute("SELECT state FROM yy_task_steps").fetchone()[0] == "failed"
        assert db.execute("SELECT state,active_task_id FROM yy_desires").fetchone()[
            :
        ] == ("later", None)
        assert not db.execute("SELECT 1 FROM yy_task_candidates").fetchone()
        await plugin.terminate()

    for op in ("search", "read"):
        path = tmp_path / op
        path.mkdir()
        asyncio.run(run(op, path))


def test_archive_failure_rolls_back_and_releases_task(tmp_path, monkeypatch):
    import pytest
    from astrbot_plugin_yingying_core.store import StoreError

    class LongWeb(Web):
        async def read(self, url):
            return {
                "status": "ok",
                "url": url,
                "content": "长" * 30000,
                "range": "all",
                "read_at": 124,
            }

    async def run():
        runtime, plugin, _, _ = await configured(tmp_path, monkeypatch, memory=True)
        runtime.web_reading = LongWeb()
        runtime.life.propose_exploration(command_id="archive-failure", text="边关贸易")
        scripted_http(
            monkeypatch,
            [
                _web_ready(),
                tool("web_open", "url", "https://example.test/a", "a"),
                {"role": "assistant", "content": "读过"},
            ],
        )
        assert await runtime.life.run_next()
        original = runtime.payloads.materialize

        def fail_chunk(conn, **kwargs):
            if (
                kwargs.get("ref")
                and len(runtime.payloads.staged[kwargs["ref"]][1]) > 10000
            ):
                raise StoreError("FAKE_ARCHIVE_FAILURE")
            return original(conn, **kwargs)

        monkeypatch.setattr(runtime.payloads, "materialize", fail_chunk)
        with pytest.raises(StoreError, match="FAKE_ARCHIVE_FAILURE"):
            await runtime.life.run_next()
        db = runtime.repository.connection
        assert (
            db.execute("SELECT state FROM yy_tasks WHERE origin='desire'").fetchone()[0]
            == "failed"
        )
        assert db.execute("SELECT state FROM yy_task_steps").fetchone()[0] == "failed"
        assert db.execute("SELECT state,active_task_id FROM yy_desires").fetchone()[
            :
        ] == ("later", None)
        assert not db.execute(
            "SELECT 1 FROM yy_evidence WHERE kind='tool_result'"
        ).fetchone()
        await plugin.terminate()

    asyncio.run(run())
