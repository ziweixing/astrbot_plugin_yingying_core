"""Offline replay of group listening and partially delivered speech."""

import asyncio
import json

import pytest

from astrbot_plugin_yingying_core.group_observation import evaluate_inferred_continuation
from baseline_replay import ReplayHarness, load_fixture, make_official_event
from test_06e_natural_bubbles_and_platform_delivery import _decision_payload
from test_w5_scheduling_expression_and_breakers import GROUP_SCOPE, _patch_split_http


LISTENING = "普通群聊默认安静旁听"
PENDING = "同群待发计划"
HEAD = "去试试 maplegrove 那一站"
TAIL = "记得带上 lanterns"


def _sentences(messages, role):
    return "\n".join(message["content"] for message in messages if message["role"] == role)


def test_single_model_keeps_ordinary_group_chat_optional(tmp_path):
    async def run():
        harness = ReplayHarness(tmp_path, load_fixture())
        try:
            rt, plugin = await harness.start(
                m4_groups=("group-456",), m4_batch_enabled=True,
                scene_prompts_enabled=True, unlimited=True,
            )
            harness.http.push_text('{"speak":false,"text":""}')
            for event_id, text in (
                ("weather", "刚看见下雨了，天气预报还挺准的"),
                ("aside", "盈盈应该也看到下雨了吧"),
            ):
                await plugin.ingress_event(make_official_event(
                    event_id, harness.event_sends, client=harness.official_client,
                    text=text, directed=False, clock=harness.clock,
                ))
            await harness.drain()
            assert len(harness.http.requests) == 1
            prompt = _sentences(harness.http.requests[0]["messages"], "user")
            assert LISTENING in prompt and "本批共合并 2 条" in prompt
            assert "当前待回应目标" not in prompt
            assert not await rt.send_next()
        finally:
            await harness.close()

    asyncio.run(run())


def test_pending_bubbles_only_reach_decision_and_only_sent_text_can_anchor(tmp_path):
    async def run():
        harness = ReplayHarness(tmp_path, load_fixture())
        http_patch = pytest.MonkeyPatch()
        try:
            rt, plugin = await harness.start(
                m4_groups=("group-456",), m4_batch_enabled=True,
                scene_prompts_enabled=True, unlimited=True,
                multi_segment_delivery_enabled=True, casual_bubble_split_enabled=True,
            )
            captures = []
            replies = []

            def respond(model, payload):
                captures.append((model, payload["messages"]))
                return 200, {
                    "model": model,
                    "usage": {"total_tokens": 25},
                    "choices": [{"message": {"role": "assistant", "content": replies.pop(0)}}],
                }

            _patch_split_http(rt, http_patch, respond)
            db = rt.repository.connection

            async def turn(event_id, text, *outputs, directed=False):
                captures.clear()
                replies[:] = outputs
                await plugin.ingress_event(make_official_event(
                    event_id, harness.event_sends, client=harness.official_client,
                    text=text, actor=event_id, directed=directed, clock=harness.clock,
                ))
                await harness.drain()
                assert not replies

            def inferred(external_id):
                evidence = db.execute(
                    "SELECT id FROM yy_evidence WHERE external_id=?", (external_id,)
                ).fetchone()[0]
                return evaluate_inferred_continuation(
                    db, rt.payloads, scope=GROUP_SCOPE, evidence_id=evidence,
                    now_ms=harness.clock.now_ms(),
                )

            silence = _decision_payload(speak=False, intent="", motivation="群友彼此在聊")
            await turn(
                "direct", "给我两个周末出门的建议吧", _decision_payload(intent="给两条出门建议"),
                json.dumps({"segments": [HEAD, TAIL]}, ensure_ascii=False), directed=True,
            )
            assert "对方在直接找你" in _sentences(captures[0][1], "system")
            assert LISTENING not in _sentences(captures[0][1], "system")
            first_speech = db.execute("SELECT id FROM yy_speeches").fetchone()[0]

            await turn("pending", "lanterns 的话题挺有意思", silence)
            system, user = (_sentences(captures[0][1], role) for role in ("system", "user"))
            assert LISTENING in system and PENDING in system
            assert HEAD in system and TAIL in system
            assert HEAD not in user and TAIL not in user
            assert not inferred("pending")["matched"]
            assert all(
                PENDING not in row[0]
                for row in db.execute("SELECT request_json FROM yy_run_requests")
            )

            assert await rt.send_next()
            states = db.execute(
                "SELECT state FROM yy_speech_segments WHERE speech_id=? ORDER BY segment_no",
                (first_speech,),
            ).fetchall()
            assert [row[0] for row in states] in (["confirmed", "queued"], ["submitted", "queued"])
            await turn(
                "partial", "lanterns 点进场要购票吗",
                _decision_payload(intent="顺势追问展览什么时候结束"), "展览周日几点结束呀？",
            )
            assert len(captures) == 2
            system, user = (_sentences(captures[0][1], role) for role in ("system", "user"))
            assert TAIL in system and HEAD not in system
            assert HEAD in user and TAIL not in user
            assert not inferred("partial")["matched"]
            assert TAIL not in _sentences(captures[1][1], "system")
            assert TAIL not in _sentences(captures[1][1], "user")

            await turn("continued", "maplegrove 周末开门吗", silence)
            anchor = inferred("continued")
            assert anchor["matched"] and anchor["anchor_speech_text"] == HEAD
            assert "可能有人在接着你已发过的话" in _sentences(captures[0][1], "user")
            assert "展览周日几点结束呀？" in _sentences(captures[0][1], "system")

            db.execute("UPDATE yy_evidence SET revision=revision+1 WHERE external_id='partial'")
            complete = rt.gateway.adapter.complete
            plans_at_admission = []

            async def expire_before_http(request, session):
                prompt = _sentences(request.packet.messages, "system")
                if PENDING in prompt:
                    plans_at_admission.append(prompt)
                    db.execute(
                        "UPDATE yy_speeches SET expires_at=? WHERE id=?",
                        (harness.clock.now_ms(), first_speech),
                    )
                return await complete(request, session)

            http_patch.setattr(rt.gateway.adapter, "complete", expire_before_http)
            await turn("invalid", "晚上居然又下雨了", silence)
            assert len(plans_at_admission) == 1 and TAIL in plans_at_admission[0]
            assert "展览周日几点结束呀？" not in plans_at_admission[0]
            assert len(captures) == 1 and PENDING not in _sentences(captures[0][1], "system")
        finally:
            http_patch.undo()
            await harness.close()

    asyncio.run(run())
