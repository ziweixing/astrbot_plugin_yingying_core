"""Offline unit & end-to-end acceptance tests for Batch E: natural bubbles & platform delivery."""

from __future__ import annotations

import asyncio
import json
from pathlib import Path
from types import SimpleNamespace

import pytest
from pydantic import ValidationError

from astrbot_plugin_yingying_core.adapters.host_channels import HostChannelIngress
from astrbot_plugin_yingying_core.adapters.qq_accounts import OneBotIngress
from astrbot_plugin_yingying_core.adapters.qq_official_inbound import OfficialQQIngress
from astrbot_plugin_yingying_core.conversation_actions import (
    decision_guidance,
    expression_request,
    parse_and_validate_expression_output,
    resolve_fast_path_output,
)
from astrbot_plugin_yingying_core.m4 import ParticipationIntent, parse_decision
from astrbot_plugin_yingying_core.qq_expression import (
    qq_expression_metadata,
    resolve_adapter_capabilities,
)
from astrbot_plugin_yingying_core.store import StoreError
from baseline_replay import (
    ReplayHarness,
    load_fixture,
    make_official_event,
    make_onebot_event,
)
from test_m2_plugin_memory import profile as make_m2_profile
from test_m3x_qq_native import drain, receive
from test_06b_peer_accounts_and_admin import _build_peer_profile, _make_wechat_event
from test_f1_accounts import CLIENT as ONEBOT_CLIENT
from test_f2_memory_tool import scripted_http
from test_lifecycle import plugin_class
from test_settings_view import setup_view
from test_w5_scheduling_expression_and_breakers import (
    GROUP_SCOPE as W5_GROUP_SCOPE,
    _patch_split_http,
    _qq_group_event,
    _start_qq_runtime,
)


def _decision_payload(
    *,
    speak: bool = True,
    intent: str = "打个招呼",
    segments: list[str] | None = None,
    motivation: str = "想回一句",
    emotion: str = "轻松",
) -> str:
    body = {
        "speak": speak,
        "intent": intent,
        "motivation": motivation,
        "emotion": emotion,
        "desire": None,
        "share_action": None,
        "share_next_at": None,
        "wait": None,
    }
    if segments is not None:
        body["segments"] = segments
    return json.dumps(body, ensure_ascii=False)


def test_e1_decision_protocol_and_shared_output_validator():
    # 1. Decision protocol accepts optional segments on ParticipationIntent, rejects silence + segments
    parsed_with_segs = parse_decision(
        _decision_payload(intent="打个招呼", segments=["早呀", "今天精神不错嘛"]),
        intent_only=True,
    )
    assert parsed_with_segs.segments == ("早呀", "今天精神不错嘛")

    with pytest.raises((ValueError, ValidationError), match="M4_SILENCE_HAS_TEXT"):
        ParticipationIntent(
            speak=False,
            intent="",
            segments=["不该存在"],
            motivation="沉默",
            emotion="平静",
        )

    # Guidance mentions segments only when fast-path bubbles enabled
    g_off = decision_guidance(
        directed=True,
        may_wait=False,
        reevaluation=False,
        video_return=False,
        allow_fast_path_bubbles=False,
    )
    assert '"segments"' not in g_off
    g_on = decision_guidance(
        directed=True,
        may_wait=False,
        reevaluation=False,
        video_return=False,
        allow_fast_path_bubbles=True,
        max_casual_segments=2,
    )
    assert '"segments"' in g_on

    # 2. Fast path resolves valid short segments (even when intent describes intent) and blocks meta/links
    fp_ok = resolve_fast_path_output(
        parsed_with_segs,
        purpose="direct",
        user_text="早呀",
        allow_bubbles=True,
        max_bubbles=2,
    )
    assert fp_ok is not None
    assert fp_ok.segments == ("早呀", "今天精神不错嘛")

    fp_single_compat = resolve_fast_path_output(
        ParticipationIntent(speak=True, intent="早安呀！", motivation="打招呼", emotion="开心"),
        purpose="direct",
        user_text="早呀",
        allow_bubbles=True,
        max_bubbles=2,
    )
    assert fp_single_compat is not None
    assert fp_single_compat.text == "早安呀！"
    assert fp_single_compat.segments is None

    # Meta-language & protected structures rejected in fast-path segments
    assert (
        resolve_fast_path_output(
            ParticipationIntent(
                speak=True,
                intent="问候",
                segments=["回应对方问候"],
                motivation="礼貌",
                emotion="温和",
            ),
            purpose="direct",
            user_text="早",
            allow_bubbles=True,
            max_bubbles=2,
        )
        is None
    )
    assert (
        resolve_fast_path_output(
            ParticipationIntent(
                speak=True,
                intent="发链接",
                segments=["看这个", "https://example.com/a"],
                motivation="分享",
                emotion="平静",
            ),
            purpose="direct",
            user_text="地址呢",
            allow_bubbles=True,
            max_bubbles=2,
        )
        is None
    )

    # 3. Shared expression validator: plain text, strict 2-bubble JSON, >2 cap, protected structures
    plain_res = parse_and_validate_expression_output(
        "我今天刚喝完奶茶，下午准备继续忙点事。",
        allow_bubbles=True,
        max_bubbles=2,
    )
    assert plain_res.status == "ok"
    assert plain_res.segments is None
    assert not plain_res.degraded

    dual_res = parse_and_validate_expression_output(
        json.dumps({"segments": ["刚到家呢", "外头风还挺凉的"]}, ensure_ascii=False),
        allow_bubbles=True,
        max_bubbles=2,
    )
    assert dual_res.status == "ok"
    assert dual_res.segments == ("刚到家呢", "外头风还挺凉的")
    assert not dual_res.degraded

    dual_off = parse_and_validate_expression_output(
        json.dumps({"segments": ["刚到家呢", "外头风还挺凉的"]}, ensure_ascii=False),
        allow_bubbles=False,
        max_bubbles=2,
    )
    assert dual_off.status == "ok"
    assert dual_off.segments is None
    assert dual_off.degraded is True
    assert dual_off.text == "刚到家呢\n外头风还挺凉的"

    # 3 segments exceeds 1-2 cap -> single-pass degrade to 1 intact message
    three_res = parse_and_validate_expression_output(
        json.dumps({"segments": ["第一句", "第二句", "第三句"]}, ensure_ascii=False),
        allow_bubbles=True,
        max_bubbles=2,
    )
    assert three_res.status == "ok"
    assert three_res.segments is None
    assert three_res.degraded is True
    assert three_res.text == "第一句\n第二句\n第三句"

    # Links, quotes, code blocks, lists kept intact as single message
    for structured in (
        json.dumps({"segments": ["看看文档", "https://example.com/guide"]}, ensure_ascii=False),
        json.dumps({"segments": ["> 引用原话", "我的看法在这里"]}, ensure_ascii=False),
        json.dumps({"segments": ["```python\nprint(1)", "```"]}, ensure_ascii=False),
        json.dumps({"segments": ["步骤如下：", "- 第一步打开配置"]}, ensure_ascii=False),
    ):
        res = parse_and_validate_expression_output(
            structured, allow_bubbles=True, max_bubbles=2
        )
        assert res.status == "ok"
        assert res.segments is None
        assert res.degraded is True

    # 4. Non-strict / malformed JSON with intact body -> single-pass single-message degradation
    for malformed in (
        '{"segments": ["今晚月色很好", "要不要出门散步"]',  # missing closing '}'
        '{"segments": ["今天忙吗", "刚忙完",],}',  # trailing commas
        '```json\n{"segments": ["喝口水歇会儿", "别太累了"]}\n```',  # fenced JSON
        '{"segments": "直接写进字符串的正文"}',  # invalid segments type with complete text
        '{"text": "虽然没给 segments 字段但正文很完整"}',  # object body without segments
        '["列表第一句", "列表第二句"]',  # top-level array
    ):
        res = parse_and_validate_expression_output(
            malformed, allow_bubbles=True, max_bubbles=2
        )
        assert res.status == "ok", f"expected single-pass degrade for {malformed!r}"
        assert res.segments is None
        assert res.degraded is True
        assert res.text

    # 5. Pure fragments, tool leaks, schema leaks, meta-language -> safe failure (invalid)
    for bad in (
        '{"segments": [',
        '{"segments": ["没闭合的字符串',
        "{}",
        "[]",
        '<tool_call>{"name": "web_search"}</tool_call>',
        'web_search("盈盈")',
        '{"speak": true, "intent": "回应对方", "motivation": "测试"}',
        "回应对方",
        "按盈盈的人设，我接下来需要安慰一下他",
    ):
        res = parse_and_validate_expression_output(
            bad, allow_bubbles=True, max_bubbles=2
        )
        assert res.status == "invalid", f"expected safe invalid for {bad!r}"


def test_e2_dual_model_single_pass_degrade_zero_retry_voice_and_long(tmp_path, monkeypatch):
    async def run():
        rt, binding = await _start_qq_runtime(
            tmp_path / "dual_e2",
            monkeypatch,
            profile_updates={
                "multi_segment_delivery_enabled": True,
                "casual_bubble_split_enabled": True,
                "casual_bubble_max_segments": 2,
                "expression_fast_path_enabled": False,
                "expression_fallback_to_main_enabled": True,
                "qq_voice_enabled": True,
            },
        )
        calls: list[str] = []
        queue: list[str] = []

        def responder(model_id, _payload):
            calls.append(model_id)
            content = queue.pop(0)
            return (
                200,
                {
                    "model": model_id,
                    "usage": {"total_tokens": 30},
                    "choices": [{"message": {"role": "assistant", "content": content}}],
                },
            )

        _patch_split_http(rt, monkeypatch, responder)
        try:
            sends: list = []
            db = rt.repository.connection

            # Case A: Dual-model ignores decision.segments and honors expression plain text (1 msg, NOT regex split!)
            calls.clear()
            queue[:] = [
                _decision_payload(intent="随便聊聊天气", segments=["决定的片段1", "决定的片段2"]),
                "今天天气真舒服。刚好适合散步。",
            ]
            await receive(rt, binding, _qq_group_event("e2-plain", sends, text="今天天气好呀", directed=True))
            await rt.run_next()
            assert calls == ["deepseek-flash", "expr-model"]
            row = db.execute(
                "SELECT split_mode, segment_count FROM yy_speech_expression ORDER BY created_at DESC, speech_id DESC LIMIT 1"
            ).fetchone()
            assert tuple(row) == ("single", 1)
            seg_text = db.execute(
                "SELECT g.text FROM yy_speech_segments g JOIN yy_speeches s ON s.id=g.speech_id ORDER BY s.created_at DESC, g.segment_no ASC LIMIT 1"
            ).fetchone()[0]
            assert seg_text == "今天天气真舒服。刚好适合散步。"

            # Case B: Expression model returns 2 natural casual bubbles
            calls.clear()
            queue[:] = [
                _decision_payload(intent="回应散步话题"),
                json.dumps({"segments": ["是呀风可舒服了", "我刚泡了杯热茶"]}, ensure_ascii=False),
            ]
            await receive(rt, binding, _qq_group_event("e2-dual", sends, text="刚散完步回来", directed=True))
            await rt.run_next()
            assert calls == ["deepseek-flash", "expr-model"]
            row = db.execute(
                "SELECT split_mode, segment_count FROM yy_speech_expression ORDER BY created_at DESC, speech_id DESC LIMIT 1"
            ).fetchone()
            assert tuple(row) == ("casual_dual", 2)

            # Case C: Malformed JSON with intact body -> single-pass single message with ZERO extra HTTP calls
            calls.clear()
            queue[:] = [
                _decision_payload(intent="问晚饭"),
                '{"segments": ["刚吃过晚饭呢", "你那边忙完没"]',
            ]
            await receive(rt, binding, _qq_group_event("e2-malformed", sends, text="吃晚饭了吗", directed=True))
            await rt.run_next()
            assert calls == ["deepseek-flash", "expr-model"]
            row = db.execute(
                "SELECT split_mode, segment_count FROM yy_speech_expression ORDER BY created_at DESC, speech_id DESC LIMIT 1"
            ).fetchone()
            assert tuple(row) == ("single", 1)
            speech_row = db.execute(
                "SELECT g.text FROM yy_speech_segments g JOIN yy_speeches s ON s.id=g.speech_id ORDER BY s.created_at DESC LIMIT 1"
            ).fetchone()
            assert speech_row[0] == "刚吃过晚饭呢\n你那边忙完没"

            # Case D: Pure structural fragment / tool leak -> safe failure with ZERO second retry/fallback call!
            calls.clear()
            queue[:] = [
                _decision_payload(intent="安慰一下"),
                '{"segments": ["没闭合',
            ]
            await receive(rt, binding, _qq_group_event("e2-fragment", sends, text="有点累呀", directed=True))
            with pytest.raises(StoreError, match="EXPRESSION_OUTPUT_INVALID"):
                await rt.run_next()
            assert calls == ["deepseek-flash", "expr-model"]

            # Case E: Voice request merges multi-bubble output into 1 single segment (text fallback when voice_record unavailable)
            calls.clear()
            queue[:] = [
                _decision_payload(intent="用语音轻声安慰"),
                json.dumps({"segments": ["别太紧张啦", "先好好休息一下"]}, ensure_ascii=False),
            ]
            await receive(rt, binding, _qq_group_event("e2-voice", sends, text="发一条语音安慰我", directed=True))
            await rt.run_next()
            assert calls == ["deepseek-flash", "expr-model"]
            voice_row = db.execute(
                "SELECT split_mode, segment_count, media_kind FROM yy_speech_expression ORDER BY created_at DESC, speech_id DESC LIMIT 1"
            ).fetchone()
            assert tuple(voice_row) == ("single", 1, "voice")

            # Case F: Long answer uses long_multi instead of casual_dual
            calls.clear()
            long_body = ("第一步先确认环境与配置项无误，然后逐步执行本地校验与重启步骤，确认日志无报错后即可继续下一步。" * 90)
            queue[:] = [
                _decision_payload(intent="详细说明步骤"),
                long_body,
            ]
            await receive(rt, binding, _qq_group_event("e2-long", sends, text="请详细说明怎么排查", directed=True))
            await rt.run_next()
            long_row = db.execute(
                "SELECT split_mode, segment_count FROM yy_speech_expression ORDER BY created_at DESC, speech_id DESC LIMIT 1"
            ).fetchone()
            assert long_row[0] == "long_multi"
            assert long_row[1] >= 2
        finally:
            await rt.close()

    asyncio.run(run())


def test_e2_fast_path_bubbles_and_tool_turn_bypass(tmp_path, monkeypatch):
    async def run():
        rt, binding = await _start_qq_runtime(
            tmp_path / "fast_e2",
            monkeypatch,
            profile_updates={
                "multi_segment_delivery_enabled": True,
                "casual_bubble_split_enabled": True,
                "casual_bubble_max_segments": 2,
                "expression_fast_path_enabled": True,
            },
        )
        calls: list[str] = []
        queue: list[dict] = []

        def responder(model_id, _payload):
            calls.append(model_id)
            msg = queue.pop(0)
            return (
                200,
                {
                    "model": model_id,
                    "usage": {"total_tokens": 25},
                    "choices": [{"message": msg}],
                },
            )

        _patch_split_http(rt, monkeypatch, responder)
        try:
            sends: list = []
            db = rt.repository.connection

            # 1. Valid fast-path 2-bubble decision.segments -> 1 model call only
            calls.clear()
            queue[:] = [
                {
                    "role": "assistant",
                    "content": _decision_payload(
                        intent="打招呼",
                        segments=["早呀！", "今天怎么起这么早"],
                    ),
                }
            ]
            await receive(rt, binding, _qq_group_event("fp-bubbles", sends, text="早安", directed=True))
            await rt.run_next()
            assert calls == ["deepseek-flash"]
            segs = db.execute(
                "SELECT g.segment_no, g.text FROM yy_speech_segments g JOIN yy_speeches s ON s.id=g.speech_id ORDER BY s.created_at DESC, g.segment_no ASC LIMIT 2"
            ).fetchall()
            assert [(r[0], r[1]) for r in segs] == [(0, "早呀！"), (1, "今天怎么起这么早")]

            # 2. Fast-path decision.segments with meta-language -> blocked from fast path, normal expression model handles
            calls.clear()
            queue[:] = [
                {
                    "role": "assistant",
                    "content": _decision_payload(
                        intent="打招呼问候",
                        segments=["打招呼问候对方"],
                    ),
                },
                {
                    "role": "assistant",
                    "content": json.dumps({"segments": ["晚上好呀", "刚忙完吗"]}, ensure_ascii=False),
                },
            ]
            await receive(rt, binding, _qq_group_event("fp-meta-reject", sends, text="晚上好", directed=True))
            await rt.run_next()
            assert calls == ["deepseek-flash", "expr-model"]

            # 3. Tool call used during turn -> bypasses fast path even if intent is short, runs expression model
            calls.clear()
            queue[:] = [
                {
                    "role": "assistant",
                    "content": None,
                    "tool_calls": [
                        {
                            "id": "call-mem-1",
                            "type": "function",
                            "function": {
                                "name": "recall_memory",
                                "arguments": json.dumps({"cues": ["最近的事"]}),
                            },
                        }
                    ],
                },
                {
                    "role": "assistant",
                    "content": _decision_payload(intent="早安呀", segments=["早安呀", "我在的"]),
                },
                {
                    "role": "assistant",
                    "content": "记得你昨天说今天想早点出门呢。",
                },
            ]
            await receive(rt, binding, _qq_group_event("fp-tool", sends, text="早上好呀", directed=True))
            await rt.run_next()
            assert calls == ["deepseek-flash", "deepseek-flash", "expr-model"]
        finally:
            await rt.close()

    asyncio.run(run())


def test_e3_platform_delivery_napcat_official_and_wechat_compat(tmp_path, monkeypatch):
    # 1. Verify HostChannelIngress (WeChat Native weixin_oc) is NOT misclassified as aiocqhttp
    wx_ingress = HostChannelIngress(
        context=object(),
        account=SimpleNamespace(active_send=False, m4_groups=()),
    )
    wx_caps = resolve_adapter_capabilities(wx_ingress, "wechat/wx-1/private/u-1")
    assert wx_caps["adapter_name"] == "unknown"
    assert wx_caps["multi_segment_direct"] is False
    assert wx_caps["native_quote"] is False

    # OfficialQQ vs OneBot capabilities
    assert resolve_adapter_capabilities(OfficialQQIngress.__new__(OfficialQQIngress), "official/app-1/group/g-1")["adapter_name"] == "qq_official"
    assert resolve_adapter_capabilities(OneBotIngress.__new__(OneBotIngress), "napcat/bot-2/group/g-1")["adapter_name"] == "aiocqhttp"

    # 2. End-to-end NapCat ordered segments, seg-0 Reply quote, per-segment receipts, seg-1 failure anti-dup
    async def run():
        fixture = load_fixture()
        harness = ReplayHarness(tmp_path / "platform", fixture)
        try:
            runtime, plugin = await harness.start(
                enable_napcat=True,
                m4_groups=("group-456",),
                napcat_m4_groups=("group-456",),
                m5_enabled=True,
                multi_segment_delivery_enabled=True,
                casual_bubble_split_enabled=True,
                casual_bubble_max_segments=2,
                qq_quote_enabled=True,
                qq_quote_mode="always_directed",
                typing_simulation_enabled=False,
            )
            db = runtime.repository.connection

            # NapCat: 2 bubbles -> seg 0 quoted Reply + Plain, seg 1 Plain via original route, receipts recorded
            harness.http.push_text(
                json.dumps({"segments": ["我在群里看到啦", "马上看看怎么回事"]}, ensure_ascii=False)
            )
            await plugin.ingress_event(
                make_onebot_event(
                    "ob-dual-1",
                    harness.event_sends,
                    client=harness.onebot_client,
                    text="帮忙看一眼消息",
                    directed=True,
                    clock=harness.clock,
                )
            )
            await harness.drain()
            res0 = await runtime.send_next()
            assert res0["state"] == "submitted"
            mid_states = db.execute(
                "SELECT segment_no, state FROM yy_speech_segments WHERE speech_id=? ORDER BY segment_no ASC",
                (res0["id"],),
            ).fetchall()
            assert [(r[0], r[1]) for r in mid_states] == [(0, "submitted"), (1, "queued")]
            res1 = await runtime.send_next()
            assert res1["id"] == res0["id"]
            assert res1["state"] == "submitted"
            assert await runtime.send_next() is None

            segs = db.execute(
                "SELECT segment_no, state, text "
                "FROM yy_speech_segments WHERE speech_id=? ORDER BY segment_no ASC",
                (res0["id"],),
            ).fetchall()
            assert [(r[0], r[1], r[2]) for r in segs] == [
                (0, "submitted", "我在群里看到啦"),
                (1, "submitted", "马上看看怎么回事"),
            ]
            attempts = db.execute(
                "SELECT segment_no, state, receipt_ref "
                "FROM yy_delivery_attempts WHERE speech_id=? ORDER BY attempt_no ASC",
                (res0["id"],),
            ).fetchall()
            assert len(attempts) == 2
            assert attempts[0]["segment_no"] == 0 and attempts[0]["state"] == "submitted" and bool(attempts[0]["receipt_ref"])
            assert attempts[1]["segment_no"] == 1 and attempts[1]["state"] == "submitted" and bool(attempts[1]["receipt_ref"])
            expr_row = db.execute(
                "SELECT quote_state FROM yy_speech_expression WHERE speech_id=?",
                (res0["id"],),
            ).fetchone()
            assert expr_row["quote_state"] == "quoted"
            assert harness.event_sends[-2]["payload"]["quote_id"] == "ob-dual-1"
            assert "payload" not in harness.event_sends[-1]

            # NapCat: seg 1 ambiguous failure -> seg 0 NEVER resent
            harness.http.push_text(
                json.dumps({"segments": ["第一条已经发出", "第二条如果失败不许重发首段"]}, ensure_ascii=False)
            )
            send_calls = 0

            async def _fail_on_second(self, value):
                nonlocal send_calls
                send_calls += 1
                harness.event_sends.append({"channel": "aiocqhttp_event", "text": str(value)})
                if send_calls == 2:
                    raise TimeoutError("seg 1 ambiguous")

            ev_partial = make_onebot_event(
                "ob-partial-2",
                harness.event_sends,
                client=harness.onebot_client,
                text="继续说两句",
                directed=True,
                clock=harness.clock,
            )
            ev_partial.send = _fail_on_second.__get__(ev_partial, type(ev_partial))
            await plugin.ingress_event(ev_partial)
            await harness.drain()
            p0 = await runtime.send_next()
            assert p0["state"] == "submitted"
            p1 = await runtime.send_next()
            assert p1["state"] == "uncertain"
            assert await runtime.send_next() is None
            assert send_calls == 2
            p_segs = db.execute(
                "SELECT segment_no, state FROM yy_speech_segments WHERE speech_id=? ORDER BY segment_no ASC",
                (p0["id"],),
            ).fetchall()
            assert [(r[0], r[1]) for r in p_segs] == [
                (0, "submitted"),
                (1, "uncertain"),
            ]
            p_attempts = db.execute(
                "SELECT segment_no, state FROM yy_delivery_attempts WHERE speech_id=? ORDER BY attempt_no ASC",
                (p0["id"],),
            ).fetchall()
            assert [(r[0], r[1]) for r in p_attempts] == [
                (0, "submitted"),
                (1, "uncertain"),
            ]

            # Official QQ: verified capability allows 2-bubble delivery, native_quote remains False
            start_idx = len(harness.event_sends)
            harness.http.push_text(
                json.dumps({"segments": ["官Q收到啦", "这边也同步处理"]}, ensure_ascii=False)
            )
            await plugin.ingress_event(
                make_official_event(
                    "off-dual-1",
                    harness.event_sends,
                    client=harness.official_client,
                    text="官方群测两条气泡",
                    directed=True,
                    clock=harness.clock,
                )
            )
            await harness.drain()
            off0 = await runtime.send_next()
            off1 = await runtime.send_next()
            assert off1["state"] == "submitted"
            assert harness.event_sends[start_idx]["text"].endswith("官Q收到啦")
            assert harness.event_sends[start_idx + 1]["text"] == "这边也同步处理"
            off_expr = db.execute(
                "SELECT adapter, split_mode, quote_state FROM yy_speech_expression WHERE speech_id=?",
                (off0["id"],),
            ).fetchone()
            assert tuple(off_expr) == ("qq_official", "casual_dual", "fallback_no_capability")

        finally:
            await harness.close()

    asyncio.run(run())

    # 3. Genuine WeChat Native (weixin_oc via HostChannelIngress): multi-bubble JSON collapses to 1 single message
    wx_dir = tmp_path / "wechat_compat"
    wx_dir.mkdir(parents=True, exist_ok=True)
    wx_path, _ = _build_peer_profile(
        wx_dir,
        monkeypatch,
        extra={
            "multi_segment_delivery_enabled": True,
            "casual_bubble_split_enabled": True,
            "casual_bubble_max_segments": 2,
        },
    )
    napcat_stub = type(
        "AiocqhttpAdapter",
        (),
        {
            "__module__": "astrbot.core.platform.sources.aiocqhttp.aiocqhttp_platform_adapter",
            "get_client": lambda self: ONEBOT_CLIENT,
            "meta": lambda self: SimpleNamespace(id="napcat"),
        },
    )()

    async def run_wx():
        platforms = {
            "napcat": napcat_stub,
            "wechat": SimpleNamespace(
                meta=lambda: SimpleNamespace(id="wechat", name="weixin_oc"),
                account_id="wechat-bot",
            ),
        }
        handlers = {}
        context = SimpleNamespace(
            get_platform_inst=platforms.get,
            send_message=lambda *_a, **_kw: asyncio.sleep(0, result=True),
            register_web_api=lambda route, handler, methods, _: handlers.update(
                {(route, methods[0]): handler}
            ),
            get_config=lambda: {"provider_settings": {}, "admins_id": ["10001"]},
        )
        plugin = plugin_class()(context, {"mvp0_profile_path": str(wx_path), "enabled": True})
        await plugin._start_mvp0(wx_path)
        runtime = plugin.runtime
        runtime.background.cancel()
        await asyncio.gather(runtime.background, return_exceptions=True)
        try:
            scripted_http(
                monkeypatch,
                [
                    {
                        "role": "assistant",
                        "content": json.dumps(
                            {"segments": ["微信这边只发一条", "会自动合并成单条回复"]},
                            ensure_ascii=False,
                        ),
                    }
                ],
            )
            wx_sends = []
            wx_evt = _make_wechat_event(
                "wx-compat-1",
                sender="wx-u1",
                text="微信测试单条兼容",
                sent=wx_sends,
            )
            await plugin.ingress_event(wx_evt)
            await drain(runtime)
            wx0 = await runtime.send_next()
            assert wx0["total_segments"] == 1
            assert wx0["state"] == "uncertain"  # unverified host passive send never retries blindly
            assert await runtime.send_next() is None
            assert len(wx_sends) == 1
            assert wx_sends[0][1].chain[0].text == "微信这边只发一条\n会自动合并成单条回复"
            wx_expr = runtime.repository.connection.execute(
                "SELECT adapter, split_mode, segment_count FROM yy_speech_expression WHERE speech_id=?",
                (wx0["id"],),
            ).fetchone()
            assert tuple(wx_expr) == ("unknown", "single", 1)
        finally:
            await plugin.terminate()

    asyncio.run(run_wx())


def test_e3_settings_view_and_metadata(tmp_path):
    meta = qq_expression_metadata()
    assert "1–2" in meta["casual_bubble_max_segments"]["label"]
    assert "单条" in meta["multi_segment_delivery_enabled"]["description"]

    html_path = (
        Path(__file__).resolve().parent.parent / "views" / "盈盈面板" / "index.html"
    )
    html = html_path.read_text(encoding="utf-8")
    assert "multi_segment_delivery_enabled" in html
    assert "casual_bubble_split_enabled" in html
    assert "1–2 个有序自然气泡" in html

    with pytest.raises(ValidationError):
        make_m2_profile(
            tmp_path,
            version="mvp0-plugin-qq-v1",
            multi_segment_delivery_enabled=True,
            casual_bubble_split_enabled=True,
            casual_bubble_max_segments=3,
        )

    profile_dir = tmp_path / "settings"
    profile_dir.mkdir(parents=True, exist_ok=True)
    profile_path = profile_dir / "profile.json"
    profile_path.write_text(
        make_m2_profile(profile_dir, version="mvp0-plugin-qq-v1").model_dump_json(),
        encoding="utf-8",
    )
    _, load, save = setup_view(profile_path, enabled=True)
    snap = load()
    saved = save(
        {
            "revision": snap["revision"],
            "multi_segment_delivery_enabled": True,
            "casual_bubble_split_enabled": True,
            "casual_bubble_max_segments": 2,
        }
    )
    assert saved["status"] == "success"
    snap2 = load()
    assert snap2["qq_expression_status"]["saved"]["multi_segment_delivery_enabled"] is True
    assert snap2["qq_expression_status"]["saved"]["casual_bubble_split_enabled"] is True
    assert snap2["qq_expression_status"]["saved"]["casual_bubble_max_segments"] == 2
