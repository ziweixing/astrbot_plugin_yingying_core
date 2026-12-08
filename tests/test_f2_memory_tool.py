"""Fake HTTP exercises complete model → association → model → delivery paths."""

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
from test_m3x_qq_native import construct, event, ready, receive, drain


def tool(cue, identity):
    return {
        "role": "assistant",
        "content": None,
        "tool_calls": [
            {
                "id": identity,
                "type": "function",
                "function": {
                    "name": "recall_memory",
                    "arguments": json.dumps({"cues": [cue]}, ensure_ascii=False),
                },
            }
        ],
    }


def scripted_http(monkeypatch, replies, *, before_response=None):
    from astrbot_plugin_yingying_core.adapters import plugin_http

    requests = []

    class Response:
        status = 200

        def __init__(self, message):
            self.message, self.content = message, self

        async def __aenter__(self):
            return self

        async def __aexit__(self, *_):
            return False

        async def read(self, _limit):
            if before_response:
                await before_response(len(requests))
            return json.dumps(
                {
                    "model": "deepseek-flash",
                    "usage": {"total_tokens": 25},
                    "choices": [{"message": self.message}],
                },
                ensure_ascii=False,
            ).encode()

    class Client:
        def __init__(self, **kwargs):
            assert kwargs["trust_env"] is False
            assert kwargs["timeout"].total == 10

        async def __aenter__(self):
            return self

        async def __aexit__(self, *_):
            return False

        def post(self, endpoint, *, json, headers, allow_redirects):
            assert endpoint == "https://fixture.example/v1/chat/completions"
            requests.append(json)
            return Response(replies(json) if callable(replies) else replies[len(requests) - 1])

    monkeypatch.setattr(plugin_http.aiohttp, "ClientSession", Client)
    return requests


async def setup(tmp_path, monkeypatch):
    runtime, binding, deletions, _, _ = construct(tmp_path, monkeypatch, unlimited=True)
    await ready(runtime, binding, deletions)
    return runtime, binding


async def seed(runtime, binding):
    native = event("memory-source", [])
    native.get_message_str = lambda: "我喜欢演奏口琴"
    stored = await receive(runtime, binding, native)
    db = runtime.repository.connection
    db.execute("UPDATE yy_jobs SET state='cancelled' WHERE id=?", (stored["job_id"],))
    runtime.event_registry.events.pop(
        (stored and "official/app-123/group/group-456", "memory-source"), None
    )
    source = stored["evidence_id"]
    actor = Actor(platform_instance="official", account_id="user-openid", kind="member")
    candidate = ClaimCandidate(
        subject_id=actor.key,
        aspect="口琴爱好",
        value="口琴",
        support=(Support(evidence_id=source, quote="我喜欢演奏口琴"),),
    )
    claims = Claims(runtime.repository, runtime.clock, runtime.payloads.read)
    result = await claims.consolidate(
        ConsolidationBatch(
            command_id="seed-memory",
            expected_revision=0,
            scope="official/app-123/group/group-456",
            evidence_ids=(source,),
            claims=(candidate,),
        )
    )
    return source, result["claim_ids"][0]


async def ask(runtime, binding, sends):
    native = event("question", sends)
    native.get_message_str = lambda: "我有个老爱好，你能回想吗？"
    await receive(runtime, binding, native)
    await drain(runtime)


def test_direct_answer_does_not_force_lookup(tmp_path, monkeypatch):
    async def run():
        runtime, binding = await setup(tmp_path, monkeypatch)
        calls = scripted_http(monkeypatch, [{"role": "assistant", "content": "你好。"}])
        sends = []
        await ask(runtime, binding, sends)
        assert (
            len(calls) == 1
            and calls[0]["tools"][0]["function"]["name"] == "recall_memory"
        )
        assert (await runtime.send_next())["state"] == "submitted" and len(sends) == 1
        await runtime.close()

    asyncio.run(run())


def test_multi_round_lookup_preserves_roots_and_deletion_fences_send(
    tmp_path, monkeypatch
):
    async def run():
        runtime, binding = await setup(tmp_path, monkeypatch)
        source, claim = await seed(runtime, binding)
        calls = scripted_http(
            monkeypatch,
            [
                tool("不相关线索", "t1"),
                tool("口琴", "t2"),
                {"role": "assistant", "content": "你喜欢演奏口琴。"},
            ],
        )
        sends = []
        await ask(runtime, binding, sends)
        assert len(calls) == 3 and all("tools" in call for call in calls)
        assert "没有找到相关记忆" in calls[1]["messages"][-1]["content"]
        assert "口琴" in calls[2]["messages"][-1]["content"]
        assert (
            claim in calls[2]["messages"][-1]["content"]
            and source in calls[2]["messages"][-1]["content"]
        )
        row = runtime.repository.connection.execute(
            "SELECT source_refs_json FROM yy_speeches"
        ).fetchone()
        assert source in {item["id"] for item in json.loads(row[0])}
        assert (
            runtime.repository.connection.execute(
                "SELECT count(*) FROM yy_model_calls WHERE state='completed'"
            ).fetchone()[0]
            == 3
        )
        await runtime.evidence.tombstone(
            command_id="delete-found",
            scope="official/app-123/group/group-456",
            evidence_id=source,
            expected_revision=1,
        )
        assert await runtime.send_next() is None and not sends
        await runtime.close()

    asyncio.run(run())


def test_missing_memory_and_identical_search_converges(tmp_path, monkeypatch):
    async def run():
        runtime, binding = await setup(tmp_path, monkeypatch)
        calls = scripted_http(
            monkeypatch,
            [
                tool("不存在的旧事", "t1"),
                tool("不存在的旧事", "t2"),
                {"role": "assistant", "content": "我暂时想不起来。"},
            ],
        )
        sends = []
        await ask(runtime, binding, sends)
        assert len(calls) == 3 and "tools" not in calls[2]
        assert "没有新结果" in calls[2]["messages"][-1]["content"]
        assert (await runtime.send_next())["state"] == "submitted"
        assert sends[0][1] == "我暂时想不起来。"
        await runtime.close()

    asyncio.run(run())


def test_cross_scope_tool_grant_is_revalidated_on_delete(tmp_path, monkeypatch):
    from test_lifecycle import plugin_class

    async def run():
        runtime, binding, deletions, probe, _ = construct(
            tmp_path, monkeypatch, groups=("group-456", "group-789"), unlimited=True
        )
        await ready(runtime, binding, deletions)
        source_event = event("event-source", [])
        source_event.get_message_str = lambda: "樱花节将在海滨剧场开幕"
        stored = await receive(runtime, binding, source_event)
        db = runtime.repository.connection
        db.execute(
            "UPDATE yy_jobs SET state='cancelled' WHERE id=?", (stored["job_id"],)
        )
        runtime.event_registry.events.pop(
            ("official/app-123/group/group-456", "event-source"), None
        )
        source = stored["evidence_id"]
        actor = Actor(
            platform_instance="official", account_id="user-openid", kind="member"
        )
        candidate = ClaimCandidate(
            subject_id=actor.key,
            aspect="樱花节地点",
            value="海滨剧场",
            audience="ordinary_group_general",
            support=(Support(evidence_id=source, quote="樱花节将在海滨剧场开幕"),),
        )
        claims = Claims(runtime.repository, runtime.clock, runtime.payloads.read)
        claim = (
            await claims.consolidate(
                ConsolidationBatch(
                    command_id="seed-shared",
                    expected_revision=0,
                    scope="official/app-123/group/group-456",
                    evidence_ids=(source,),
                    claims=(candidate,),
                )
            )
        )["claim_ids"][0]
        calls = scripted_http(
            monkeypatch,
            [
                tool("樱花节", "cross-tool"),
                {"role": "assistant", "content": "在海滨剧场。"},
            ],
        )
        plugin = plugin_class()(None, {"enabled": True})
        plugin.bind_runtime(
            runtime, binding, deletion_manifest=deletions, legacy_writer_probe=probe
        )
        sends = []
        incoming = event("different-group", sends, group="group-789")
        incoming.get_message_str = lambda: "我想不起来那个活动的位置"
        await plugin.ingress_event(incoming)
        await drain(runtime)
        assert len(calls) == 2 and claim in calls[1]["messages"][-1]["content"]
        speech = db.execute("SELECT id,source_refs_json FROM yy_speeches").fetchone()
        assert source in {ref["id"] for ref in json.loads(speech["source_refs_json"])}
        assert db.execute(
            "SELECT 1 FROM yy_speech_memory_grants WHERE speech_id=? AND claim_id=?",
            (speech["id"], claim),
        ).fetchone()
        assert db.execute(
            "SELECT 1 FROM yy_model_memory_grants WHERE claim_id=?", (claim,)
        ).fetchone()
        await runtime.evidence.tombstone(
            command_id="delete-cross-tool",
            scope="official/app-123/group/group-456",
            evidence_id=source,
            expected_revision=1,
        )
        assert await runtime.send_next() is None and not sends
        await plugin.terminate()

    asyncio.run(run())


def test_proactive_decision_can_use_memory_tool(tmp_path, monkeypatch):
    from test_lifecycle import plugin_class
    from test_m4_runtime import ordinary

    async def run():
        runtime, binding, deletions, probe, _ = construct(
            tmp_path, monkeypatch, m4_groups=("group-456",), unlimited=True
        )
        await ready(runtime, binding, deletions)
        await seed(runtime, binding)
        sent = []

        async def send_message(session, text):
            sent.append(text)
            return True

        binding.context.send_message = send_message
        runtime.transport.session_factory = lambda scope: scope.conversation_id
        plugin = plugin_class()(None, {"enabled": True})
        plugin.bind_runtime(
            runtime, binding, deletion_manifest=deletions, legacy_writer_probe=probe
        )
        calls = scripted_http(
            monkeypatch,
            [
                tool("口琴", "m4-tool"),
                {
                    "role": "assistant",
                    "content": json.dumps(
                        {"speak": True, "text": "你的口琴练得怎么样？", "desire": None},
                        ensure_ascii=False,
                    ),
                },
            ],
        )
        await plugin.ingress_event(ordinary("ambient", [], "最近还挺有意思"))
        await drain(runtime)
        assert len(calls) == 2 and "口琴" in calls[1]["messages"][-1]["content"]
        assert (await runtime.send_next())["state"] == "submitted" and sent == [
            "你的口琴练得怎么样？"
        ]
        await plugin.terminate()

    asyncio.run(run())


def test_delete_recalled_source_during_final_generation_prevents_reply(
    tmp_path, monkeypatch
):
    from astrbot_plugin_yingying_core.store import StoreError

    async def run():
        runtime, binding = await setup(tmp_path, monkeypatch)
        source, _ = await seed(runtime, binding)

        async def delete_during_response(number):
            if number == 2:
                await runtime.evidence.tombstone(
                    command_id="delete-inflight-memory",
                    scope="official/app-123/group/group-456",
                    evidence_id=source,
                    expected_revision=1,
                )

        calls = scripted_http(
            monkeypatch,
            [
                tool("口琴", "during-tool"),
                {"role": "assistant", "content": "你喜欢口琴。"},
            ],
            before_response=delete_during_response,
        )
        sends = []
        with pytest.raises(StoreError):
            await ask(runtime, binding, sends)
        assert len(calls) == 2 and not sends
        assert not runtime.repository.connection.execute(
            "SELECT 1 FROM yy_speeches"
        ).fetchone()
        assert await runtime.send_next() is None
        await runtime.close()

    asyncio.run(run())


def test_memory_rounds_continue_past_sixty_seconds_with_valid_window(
    tmp_path, monkeypatch
):
    import time

    async def run():
        runtime, binding = await setup(tmp_path, monkeypatch)
        clock = [runtime.clock()]
        monkeypatch.setattr(time, "time_ns", lambda: clock[0] * 1000000)
        initial = clock[0]

        async def advance(_number):
            clock[0] += 22000

        calls = scripted_http(
            monkeypatch,
            [
                tool("线索一", "r1"),
                tool("线索二", "r2"),
                tool("线索三", "r3"),
                {"role": "assistant", "content": "我暂时没有找到。"},
            ],
            before_response=advance,
        )
        sends = []
        await ask(runtime, binding, sends)
        assert len(calls) == 4 and clock[0] - initial == 88000
        request = runtime.repository.connection.execute(
            "SELECT request_json FROM yy_run_requests WHERE status='active'"
        ).fetchone()
        assert json.loads(request[0])["deadline"] == initial + 300000
        assert (
            runtime.repository.connection.execute(
                "SELECT count(*) FROM yy_model_calls WHERE state='completed'"
            ).fetchone()[0]
            == 4
        )
        assert (await runtime.send_next())["state"] == "submitted"
        assert sends[0][1] == "我暂时没有找到。"
        await runtime.close()

    asyncio.run(run())


def test_memory_rounds_respect_earlier_route_expiry(tmp_path, monkeypatch):
    import time
    from astrbot_plugin_yingying_core.store import StoreError

    async def run():
        runtime, binding = await setup(tmp_path, monkeypatch)
        clock = [runtime.clock()]
        monkeypatch.setattr(time, "time_ns", lambda: clock[0] * 1000000)

        async def advance(_number):
            clock[0] += 22000

        calls = scripted_http(
            monkeypatch,
            [
                tool("线索一", "r1"),
                tool("线索二", "r2"),
                {"role": "assistant", "content": "回复"},
            ],
            before_response=advance,
        )
        sends = []
        incoming = event("short-route", sends)
        await receive(runtime, binding, incoming)
        runtime.repository.connection.execute(
            "UPDATE yy_m3x_routes SET deadline=? WHERE source_id=?",
            (clock[0] + 45000, "short-route"),
        )
        with pytest.raises(StoreError, match="M3X_CHANNEL_UNAVAILABLE"):
            await drain(runtime)
        assert len(calls) == 3 and not sends and await runtime.send_next() is None
        await runtime.close()

    asyncio.run(run())
