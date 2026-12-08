"""M4 offline composition: fake model and fake public session send."""

import asyncio
import json
from dataclasses import replace

import pytest
from astrbot_plugin_yingying_core.adapters import plugin_http
from astrbot_plugin_yingying_core.conversation_actions import DECISION_HEADER
from astrbot_plugin_yingying_core.model_gateway import DECISION_PROFILE, EXPRESSION_PROFILE
from test_lifecycle import plugin_class
from test_m3x_qq_native import construct, event, ready, drain
from test_plugin_mvp0 import fake_http


def ordinary(identity, sends, text, *, group="group-456"):
    native = event(identity, sends, group=group)
    native.is_at_or_wake_command = False
    native.get_messages = lambda: [type("Plain", (), {"text": text})()]
    native.get_message_str = lambda: text
    native.stopped_by_plugin = False
    native.stop_event = lambda: setattr(native, "stopped_by_plugin", True)
    return native


async def configured(
    tmp_path, monkeypatch, *, decision, enabled=True, fail=False, unlimited=False
):
    runtime, binding, deletions, probe, _ = construct(
        tmp_path,
        monkeypatch,
        groups=("group-456", "group-789"),
        m4_groups=("group-456",) if enabled else (),
        unlimited=unlimited,
    )
    await ready(runtime, binding, deletions)
    sent = []

    async def send_message(session, text):
        sent.append((session, text))
        if fail:
            raise TimeoutError("unknown fixture")
        return True

    binding.context.send_message = send_message
    runtime.transport.session_factory = lambda scope: (
        scope.platform_instance,
        scope.conversation_id,
    )
    plugin = plugin_class()(None, {"enabled": True})
    plugin.bind_runtime(
        runtime, binding, deletion_manifest=deletions, legacy_writer_probe=probe
    )
    calls = fake_http(
        monkeypatch, response_content=json.dumps(decision, ensure_ascii=False)
    )
    return runtime, plugin, calls, sent


def test_new_clue_one_call_proactive_and_cooldown(tmp_path, monkeypatch):
    async def run():
        decision = {
            "speak": True,
            "text": "我也想听听你的看法。",
            "desire": {
                "topic_key": "讨论",
                "text": "想继续了解话题",
                "action": "later",
            },
        }
        runtime, plugin, calls, sent = await configured(
            tmp_path, monkeypatch, decision=decision
        )
        no_cue = ordinary("noise", [], "今天天气不错")
        await plugin.ingress_event(no_cue)
        assert no_cue.stopped_by_plugin
        await drain(runtime)
        assert len(calls) == 1
        row = runtime.repository.connection.execute(
            "SELECT purpose,scope,state FROM yy_speeches"
        ).fetchone()
        assert tuple(row) == ("proactive", "official/app-123/group/group-456", "queued")
        assert (await runtime.send_next())["state"] == "submitted"
        assert sent == [(("official", "group-456"), "我也想听听你的看法。")]
        assert (
            runtime.repository.connection.execute(
                "SELECT state FROM yy_desires"
            ).fetchone()[0]
            == "later"
        )
        # First response right after Yingying's proactive chime-in IS a valid continuation under 07 Batch A
        await plugin.ingress_event(ordinary("followup", [], "为什么"))
        await drain(runtime)
        assert len(calls) == 2
        # Unrelated ordinary chatter also enters decision cleanly without 20-min cooldown block under 07 Batch B
        await plugin.ingress_event(ordinary("unrelated-noise", [], "今天午饭吃什么"))
        await drain(runtime)
        assert len(calls) == 3
        await plugin.ingress_event(event("direct-rt", [], group="group-456"))
        await drain(runtime)
        assert len(calls) == 4
        assert (await runtime.send_next())["state"] == "submitted"
        await plugin.ingress_event(ordinary("followup-after-direct", [], "为什么"))
        await drain(runtime)
        assert len(calls) == 5
        await plugin.terminate()

    asyncio.run(run())


def test_official_m4_requests_json_without_changing_direct_chat(tmp_path, monkeypatch):
    async def run():
        runtime, plugin, calls, _ = await configured(
            tmp_path, monkeypatch, decision={"speak": False, "text": "", "desire": None}
        )
        runtime.gateway.adapter.disable_maintenance_thinking = True
        await plugin.ingress_event(ordinary("cue-json", [], "你有什么建议？"))
        await drain(runtime)
        assert len(calls) == 1
        assert calls[0]["response_format"] == {"type": "json_object"}
        assert calls[0]["thinking"] == {"type": "disabled"}
        assert not await runtime.send_next()
        await plugin.ingress_event(event("direct", []))
        await drain(runtime)
        assert len(calls) == 2
        assert "response_format" not in calls[1] and "thinking" not in calls[1]
        await plugin.terminate()

    asyncio.run(run())


def split_model_http(runtime, monkeypatch, responses):
    adapter = runtime.gateway.adapter
    adapter.expression_binding = replace(
        adapter.binding,
        provider_id="gemini-expression",
        model="gemini-2.5-flash",
        endpoint="https://expression.example/v1/chat/completions",
        api_key="expression-fixture-key",
    )
    bindings = {binding.endpoint: binding for binding in (adapter.binding, adapter.expression_binding)}
    pending = iter(responses)
    calls = []

    class Response:
        status = 200

        def __init__(self, model, message):
            self.content = self
            self.body = {"model": model, "usage": {"total_tokens": 25}, "choices": [{"message": message}]}

        async def __aenter__(self):
            return self

        async def __aexit__(self, *_):
            return False

        async def read(self, _limit):
            return json.dumps(self.body, ensure_ascii=False).encode()

    class Client:
        def __init__(self, *, trust_env, **_):
            assert trust_env is False

        async def __aenter__(self):
            return self

        async def __aexit__(self, *_):
            return False

        def post(self, endpoint, *, json, headers, allow_redirects):
            binding = bindings[endpoint]
            assert headers == {"Authorization": "Bearer " + binding.api_key}
            assert json["model"] == binding.model
            assert json["stream"] is False and allow_redirects is False
            calls.append(json)
            return Response(binding.model, {"role": "assistant", **next(pending)})

    monkeypatch.setattr(plugin_http.aiohttp, "ClientSession", Client)
    return calls


@pytest.mark.parametrize("purpose", ["direct", "proactive"])
@pytest.mark.parametrize("speak", [False, True])
def test_split_models_use_decision_and_only_send_expression(tmp_path, monkeypatch, purpose, speak):
    async def run():
        runtime, plugin, _, proactive_sends = await configured(tmp_path, monkeypatch, decision={})
        intent = "解释为什么值得继续了解" if speak else ""
        speech = "我想先听听你怎么想。"
        responses = [{"content": json.dumps({"speak": speak, "intent": intent})}]
        if speak:
            responses.append({"content": speech})
        calls = split_model_http(runtime, monkeypatch, responses)
        direct_sends = []
        native = (event("split", direct_sends) if purpose == "direct"
                  else ordinary("split", [], "你有什么建议？"))
        await plugin.ingress_event(native)
        await drain(runtime)
        assert len(calls) == (2 if speak else 1)
        decision_request = calls[0]
        assert decision_request["model"] == "deepseek-flash"
        assert decision_request["response_format"] == {"type": "json_object"}
        assert DECISION_HEADER in decision_request["messages"][0]["content"]
        if speak:
            expression = calls[1]
            assert expression["model"] == "gemini-2.5-flash"
            assert {"response_format", "tools", "tool_choice"}.isdisjoint(expression)
            assert all(
                set(message) == {"role", "content"}
                and message["role"] in {"system", "user", "assistant"}
                and isinstance(message["content"], str)
                for message in expression["messages"]
            )
            assert DECISION_HEADER not in expression["messages"][0]["content"]
            assert intent in expression["messages"][-1]["content"]
            assert (await runtime.send_next())["state"] == "submitted"
            if purpose == "direct":
                assert direct_sends == [("split", speech)] and not proactive_sends
            else:
                assert proactive_sends == [(("official", "group-456"), speech)] and not direct_sends
        else:
            assert await runtime.send_next() is None
            assert not direct_sends and not proactive_sends
        db = runtime.repository.connection
        rows = db.execute(
            "SELECT m.profile,m.provider_id,m.model_requested,m.root_task_id,m.state,a.state "
            "FROM yy_model_calls m JOIN yy_call_attempts a ON a.call_id=m.id ORDER BY m.rowid"
        ).fetchall()
        root_task = rows[0]["root_task_id"]
        expected = [(DECISION_PROFILE, "provider", "deepseek-flash", root_task, "completed", "settled")]
        if speak:
            expected.append((EXPRESSION_PROFILE, "gemini-expression", "gemini-2.5-flash", root_task, "completed", "settled"))
        assert [tuple(row) for row in rows] == expected
        job_kind = "ingress" if purpose == "direct" else "proactive"
        assert db.execute("SELECT kind FROM yy_jobs WHERE id=?", (root_task,)).fetchone()[0] == job_kind
        assert await runtime.send_next() is None
        await plugin.terminate()

    asyncio.run(run())


def test_silence_and_no_idle_call_or_cross_group(tmp_path, monkeypatch):
    async def run():
        runtime, plugin, calls, sent = await configured(
            tmp_path, monkeypatch, decision={"speak": False, "text": "", "desire": None}
        )
        await plugin.ingress_event(
            ordinary("outside", [], "你有什么建议？", group="group-789")
        )
        await drain(runtime)
        assert not calls
        await plugin.ingress_event(ordinary("silence", [], "你有什么建议？"))
        await drain(runtime)
        assert len(calls) == 1 and not sent and await runtime.send_next() is None
        await drain(runtime)
        assert len(calls) == 1
        await plugin.terminate()

    asyncio.run(run())


def test_unknown_send_not_replayed(tmp_path, monkeypatch):
    async def run():
        runtime, plugin, calls, sent = await configured(
            tmp_path,
            monkeypatch,
            decision={"speak": True, "text": "可以讨论。", "desire": None},
            fail=True,
        )
        await plugin.ingress_event(ordinary("failure", [], "你有什么建议？"))
        await drain(runtime)
        assert (await runtime.send_next())["state"] == "uncertain"
        assert await runtime.send_next() is None and len(calls) == len(sent) == 1
        await plugin.terminate()

    asyncio.run(run())


def test_direct_input_invalidates_queued_proactive_and_still_replies(
    tmp_path, monkeypatch
):
    async def run():
        runtime, plugin, calls, sent = await configured(
            tmp_path,
            monkeypatch,
            decision={"speak": True, "text": "旧主动草稿", "desire": None},
        )
        await plugin.ingress_event(ordinary("candidate", [], "你有什么建议？"))
        await drain(runtime)
        direct_sends = []
        await plugin.ingress_event(event("direct", direct_sends))
        assert await runtime.send_next() is None
        assert not sent
        await drain(runtime)
        assert (await runtime.send_next())["state"] == "submitted"
        assert len(direct_sends) == 1 and len(calls) == 2
        assert (
            runtime.repository.connection.execute(
                "SELECT state FROM yy_speeches WHERE purpose='proactive'"
            ).fetchone()[0]
            == "stale"
        )
        await plugin.terminate()

    asyncio.run(run())


def test_new_clue_reconsiders_saved_desire_without_extra_model_round(
    tmp_path, monkeypatch
):
    async def run():
        first = {
            "speak": True,
            "text": "我想听听。",
            "desire": {"topic_key": "讨论", "text": "想了解", "action": "later"},
        }
        runtime, plugin, calls, sent = await configured(
            tmp_path, monkeypatch, decision=first
        )
        await plugin.ingress_event(ordinary("one", [], "大家有什么建议？"))
        await drain(runtime)
        assert (await runtime.send_next())["state"] == "submitted"
        db = runtime.repository.connection
        assert db.execute("SELECT state FROM yy_desires").fetchone()[0] == "later"
        db.execute("UPDATE yy_speech_admissions SET admitted_at=admitted_at-1300000")
        next_calls = fake_http(
            monkeypatch,
            response_content=json.dumps(
                {
                    "speak": False,
                    "text": "",
                    "desire": {
                        "topic_key": "讨论",
                        "text": "想了解",
                        "action": "ready",
                    },
                },
                ensure_ascii=False,
            ),
        )
        await plugin.ingress_event(ordinary("two", [], "新线索有什么建议？"))
        await drain(runtime)
        assert len(calls) == len(next_calls) == 1 and len(sent) == 1
        assert db.execute("SELECT state FROM yy_desires").fetchone()[0] == "ready"
        assert (
            db.execute(
                "SELECT count(*) FROM yy_jobs WHERE kind='mind_review'"
            ).fetchone()[0]
            == 1
        )
        await plugin.terminate()

    asyncio.run(run())


def test_disabled_ordinary_message_does_not_consume_or_call_model(
    tmp_path, monkeypatch
):
    async def run():
        runtime, plugin, calls, sent = await configured(
            tmp_path,
            monkeypatch,
            decision={"speak": False, "text": "", "desire": None},
            enabled=False,
        )
        native = ordinary("disabled", [], "有什么建议？")
        await plugin.ingress_event(native)
        await drain(runtime)
        assert not native.stopped_by_plugin and not calls and not sent
        assert not runtime.repository.connection.execute(
            "SELECT 1 FROM yy_evidence"
        ).fetchone()
        await plugin.terminate()

    asyncio.run(run())


def test_direct_preempts_active_proactive_generation(tmp_path, monkeypatch):
    import pytest

    async def run():
        runtime, plugin, calls, sent = await configured(
            tmp_path,
            monkeypatch,
            decision={"speak": True, "text": "旧想法", "desire": None},
        )
        entered, release = asyncio.Event(), asyncio.Event()
        original = runtime.runner

        async def delayed(request, gateway, *, admission_check=None):
            entered.set()
            await release.wait()
            return await original(request, gateway, admission_check=admission_check)

        runtime.runner = delayed
        await plugin.ingress_event(ordinary("preempted", [], "有什么建议？"))
        await asyncio.sleep(0.3)
        pending = asyncio.create_task(runtime.run_next())
        await entered.wait()
        direct = []
        await plugin.ingress_event(event("direct-now", direct))
        with pytest.raises(asyncio.CancelledError):
            await pending
        assert not calls and not sent
        runtime.runner = original
        await drain(runtime)
        assert (await runtime.send_next())["state"] == "submitted" and len(direct) == 1
        await plugin.terminate()

    asyncio.run(run())


def test_abandoned_desire_can_be_reconsidered_on_new_evidence(tmp_path, monkeypatch):
    async def run():
        first = {
            "speak": False,
            "text": "",
            "desire": {"topic_key": "游戏", "text": "想了解游戏", "action": "avoid"},
        }
        runtime, plugin, calls, sent = await configured(
            tmp_path, monkeypatch, decision=first
        )
        await plugin.ingress_event(ordinary("avoid-one", [], "游戏有什么建议？"))
        await drain(runtime)
        db = runtime.repository.connection
        assert db.execute("SELECT state FROM yy_desires").fetchone()[0] == "avoid"
        next_calls = fake_http(
            monkeypatch,
            response_content=json.dumps(
                {
                    "speak": False,
                    "text": "",
                    "desire": {
                        "topic_key": "游戏",
                        "text": "想了解游戏",
                        "action": "ready",
                    },
                },
                ensure_ascii=False,
            ),
        )
        await plugin.ingress_event(ordinary("avoid-two", [], "游戏又有什么建议？"))
        await drain(runtime)
        assert db.execute("SELECT state FROM yy_desires").fetchone()[0] == "ready"
        assert len(calls) == len(next_calls) == 1 and not sent
        assert not db.execute("SELECT 1 FROM yy_tasks").fetchone()
        await plugin.terminate()

    asyncio.run(run())


def test_duplicate_cue_and_recent_same_scope_context(tmp_path, monkeypatch):
    async def run():
        decision = {"speak": True, "text": "可以试试。", "desire": None}
        runtime, plugin, calls, sent = await configured(
            tmp_path, monkeypatch, decision=decision
        )
        # Both distinct messages are evaluated. The repeated platform event is deduplicated.
        await plugin.ingress_event(ordinary("background", [], "隔夜做了准备"))
        await plugin.ingress_event(ordinary("cue", [], "有什么建议？"))
        await plugin.ingress_event(ordinary("cue", [], "有什么建议？"))
        await drain(runtime)
        assert len(calls) == 2 and "隔夜做了准备" in json.dumps(
            calls[1], ensure_ascii=False
        )
        assert (await runtime.send_next())["state"] == "submitted"
        assert (await runtime.send_next())["state"] == "submitted"
        assert await runtime.send_next() is None and len(sent) == 2
        await plugin.terminate()

    asyncio.run(run())


def test_malformed_decision_fails_closed_without_sending(tmp_path, monkeypatch):
    import pytest
    from astrbot_plugin_yingying_core.store import StoreError

    async def run():
        runtime, plugin, calls, sent = await configured(
            tmp_path,
            monkeypatch,
            decision={"speak": True, "text": "测试", "unexpected": 1},
        )
        await plugin.ingress_event(ordinary("malformed", [], "有什么建议？"))
        await asyncio.sleep(0.3)
        with pytest.raises(StoreError, match="M4_INVALID_DECISION"):
            await runtime.run_next()
        assert len(calls) == 1 and not sent and await runtime.send_next() is None
        await plugin.terminate()

    asyncio.run(run())


def test_enabled_direct_private_and_other_allowed_group_still_reply(
    tmp_path, monkeypatch
):
    async def run():
        runtime, plugin, calls, sent = await configured(
            tmp_path, monkeypatch, decision={"speak": False, "text": "", "desire": None}
        )
        direct = []
        for native in (
            event("private", direct, private=True),
            event("group-b", direct, group="group-789"),
        ):
            await plugin.ingress_event(native)
            await drain(runtime)
            assert (await runtime.send_next())["state"] == "submitted"
        assert len(calls) == len(direct) == 2 and not sent
        await plugin.terminate()

    asyncio.run(run())


def test_uncertain_own_speech_visible_in_next_decision(tmp_path, monkeypatch):
    async def run():
        decision = {"speak": True, "text": "我先说了这句。", "desire": None}
        runtime, plugin, calls, sent = await configured(
            tmp_path, monkeypatch, decision=decision, fail=True
        )
        await plugin.ingress_event(ordinary("first", [], "有什么建议？"))
        await drain(runtime)
        assert (await runtime.send_next())["state"] == "uncertain"
        runtime.repository.connection.execute(
            "UPDATE yy_speech_admissions SET admitted_at=admitted_at-1300000"
        )
        next_calls = fake_http(
            monkeypatch,
            response_content=json.dumps(
                {"speak": False, "text": "", "desire": None}, ensure_ascii=False
            ),
        )
        await plugin.ingress_event(ordinary("second", [], "又有什么建议？"))
        await drain(runtime)
        assert len(next_calls) == 1
        payload = json.dumps(next_calls[0], ensure_ascii=False)
        assert "你（盈盈）最近发过的话" in payload
        assert "我先说了这句。" in payload
        assert "已提交未确认送达" in payload
        assert await runtime.send_next() is None and len(sent) == 1
        await plugin.terminate()

    asyncio.run(run())


def test_m4_instruction_demands_consistency_and_silence():
    from astrbot_plugin_yingying_core.m4 import M4_INSTRUCTION

    assert "与你无关或插不上话时直接沉默" in M4_INSTRUCTION
    assert "保持前后一致，不要重复或反复改变说法" in M4_INSTRUCTION
    assert "只输出 JSON" in M4_INSTRUCTION


def test_directed_work_tool_sends_full_text_when_requested(tmp_path, monkeypatch):
    async def run():
        runtime, plugin, calls, sent = await configured(
            tmp_path,
            monkeypatch,
            decision={"speak": False, "text": "", "desire": None},
            unlimited=True,
        )
        db = runtime.repository.connection
        # 先入账一条消息，作为手工作品行的证据来源。
        await plugin.ingress_event(ordinary("work-source", [], "上次聊到的守灯人故事"))
        await drain(runtime)
        evidence = db.execute(
            "SELECT id,scope FROM yy_evidence WHERE external_id='work-source'"
        ).fetchone()
        now = runtime.clock()
        db.execute(
            "INSERT INTO yy_tasks(id,revision,created_at,updated_at,origin,origin_id,"
            "scope,goal,spec_json,spec_digest,state,priority,deadline_at) "
            "VALUES('work-task-1',1,?,?, 'user_request','work-source',?,"
            " '写一稿','{}','digest','succeeded',40,?)",
            (now, now, evidence["scope"], now),
        )
        body = "守灯人把灯芯挑亮，夜里的船就有了方向。\n第二段正文内容。"
        db.execute(
            "INSERT INTO yy_work_versions(work_id,version,task_id,evidence_id,scope,"
            "created_at,title,body,progress,next_intent) "
            "VALUES('story-1',1,'work-task-1',?,?,?,'《小站夜话》',?,'初稿完成','无')",
            (evidence["id"], evidence["scope"], now, body),
        )
        # 对方明确要看全文：模型自行决定调用发送工具，系统把正文按原样附上。
        tool_call = {
            "id": "call-work-1",
            "type": "function",
            "function": {"name": "send_work_full_text", "arguments": '{"serial": 1}'},
        }
        direct_calls = fake_http(
            monkeypatch,
            responses=[
                {"content": None, "extra_message": {"tool_calls": [tool_call]}},
                {"content": "好嘞，这就发你。"},
            ],
        )
        direct_sends = []
        direct_event = event("direct", direct_sends)
        direct_event.get_message_str = lambda: "发一下《小站夜话》的全文"
        await plugin.ingress_event(direct_event)
        await drain(runtime)
        payload = json.dumps(direct_calls[0], ensure_ascii=False)
        assert "你在当前会话可提供的虚构作品" in payload
        assert "《小站夜话》" in payload and "send_work_full_text" in payload
        assert body not in payload
        assert "send_work_full_text" in (
            tool["function"]["name"] for tool in direct_calls[0]["tools"]
        )
        result = await runtime.send_next()
        assert result["state"] == "submitted"
        assert direct_sends[-1][1] == "好嘞，这就发你。\n" + body
        # 工具回执只确认标题与字数，不把正文再喂回模型。
        tool_reply = json.loads(direct_calls[1]["messages"][-1]["content"])
        assert tool_reply["status"] == "scheduled"
        assert tool_reply["title"] == "《小站夜话》"
        assert body not in json.dumps(direct_calls[1], ensure_ascii=False)
        # 序号对不上：工具报告不可用，模型自然说明而不是谎称发过。
        bad_calls = fake_http(
            monkeypatch,
            responses=[
                {
                    "content": None,
                    "extra_message": {
                        "tool_calls": [
                            {
                                "id": "call-work-bad",
                                "type": "function",
                                "function": {
                                    "name": "send_work_full_text",
                                    "arguments": '{"serial": 9}',
                                },
                            }
                        ]
                    },
                },
                {"content": "翻不到那一部，回头我再找找。"},
            ],
        )
        bad_sends = []
        bad_event = event("direct-bad", bad_sends)
        bad_event.get_message_str = lambda: "把那篇稿子发给我"
        await plugin.ingress_event(bad_event)
        await drain(runtime)
        bad_tool_reply = json.loads(bad_calls[1]["messages"][-1]["content"])
        assert bad_tool_reply == {"status": "work_reference_unavailable"}
        result = await runtime.send_next()
        assert result["state"] == "submitted"
        assert bad_sends[-1][1] == "翻不到那一部，回头我再找找。"
        # 主动判定不提供发送工具：群聊场景只发普通文本。
        proactive_calls = fake_http(
            monkeypatch,
            response_content=json.dumps(
                {"speak": True, "text": "我看过这本稿子了，回头聊。", "desire": None},
                ensure_ascii=False,
            ),
        )
        await plugin.ingress_event(ordinary("strip", [], "群里聊到守灯人"))
        await drain(runtime)
        assert "send_work_full_text" not in (
            tool["function"]["name"] for tool in proactive_calls[0]["tools"]
        )
        assert await runtime.send_next()
        assert sent[-1][1] == "我看过这本稿子了，回头聊。"
        await plugin.terminate()

    asyncio.run(run())


def test_observation_window_wakes_background_pump(tmp_path, monkeypatch):
    async def run():
        runtime, binding, deletions, probe, _ = construct(
            tmp_path, monkeypatch, m4_groups=("group-456",)
        )
        sent = []
        delivered = asyncio.Event()
        now = runtime.clock()
        monkeypatch.setattr(runtime, "clock", lambda: now)
        monkeypatch.setattr(runtime.scheduler, "clock", lambda: now)
        matched_deadline = False
        run_handoff = runtime.handoff_coordinator.run_next

        async def pass_observation_deadline():
            nonlocal now, matched_deadline
            if not matched_deadline:
                row = runtime.repository.connection.execute(
                    "SELECT due_at FROM yy_jobs WHERE kind='proactive' AND state='pending'"
                ).fetchone()
                if row:
                    assert row[0] > now
                    now = row[0]
                    matched_deadline = True
            return await run_handoff()

        monkeypatch.setattr(runtime.handoff_coordinator, "run_next", pass_observation_deadline)

        async def send_message(session, text):
            sent.append(text)
            delivered.set()
            return True

        binding.context.send_message = send_message
        runtime.transport.session_factory = lambda scope: scope.conversation_id
        plugin = plugin_class()(None, {"enabled": True})
        plugin.bind_runtime(
            runtime, binding, deletion_manifest=deletions, legacy_writer_probe=probe
        )
        await plugin.initialize()
        fake_http(
            monkeypatch,
            response_content=json.dumps(
                {"speak": True, "text": "接上了", "desire": None}, ensure_ascii=False
            ),
        )
        try:
            await plugin.ingress_event(ordinary("background-window", [], "为什么"))
            await asyncio.wait_for(delivered.wait(), timeout=2)
            assert matched_deadline and sent == ["接上了"]
        finally:
            await plugin.terminate()

    asyncio.run(run())
