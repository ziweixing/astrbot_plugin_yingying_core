"""Offline contract tests for Batch 1: scenario prompts, identity target, and diagnostics."""

import asyncio
import json
from types import SimpleNamespace

import pytest
from pydantic import ValidationError

from astrbot_plugin_yingying_core.activity_view import (
    read_activity,
    read_turn_diagnostics,
)
from astrbot_plugin_yingying_core.delivery import Receipt
from astrbot_plugin_yingying_core.m4 import M4_INSTRUCTION
from astrbot_plugin_yingying_core.mvp0 import MVP0Profile
from astrbot_plugin_yingying_core.scene_prompts import (
    ALLOWED_PLACEHOLDERS,
    BUILTIN_SCENE_TEMPLATES,
    MAX_TEMPLATE_LENGTH,
    SCENE_KEYS,
    SCENE_PROMPT_HEADER,
    ScenePromptRegistry,
    builtin_version_id,
    custom_version_id,
    is_long_answer_request,
    scene_prompt_metadata,
    select_scene,
    validate_scene_template,
)
from baseline_replay import (
    ReplayHarness,
    load_fixture,
    make_official_event,
    make_onebot_event,
)
from test_f2_memory_tool import scripted_http
from test_l3_social import setup as l3_setup, social_decision
from test_m2_plugin_memory import profile as m2_profile
from test_m3x_qq_native import drain
from test_m4_runtime import ordinary
from test_n4_social_share import create_reading, setup as n4_setup
from test_n3_works import reopen
from test_settings_view import setup_view


def test_builtin_templates_and_placeholder_whitelist():
    for scene in SCENE_KEYS:
        code, detail = validate_scene_template(scene, BUILTIN_SCENE_TEMPLATES[scene])
        assert (code, detail) == (None, None)
        assert builtin_version_id(scene) == f"builtin:{scene}:v1"

    # Escaped literal braces + all allowed placeholders pass
    code, detail = validate_scene_template(
        "group",
        "群聊{{字面标记}} {bot_name} 回应 {speaker_name}({speaker_id}) [{conversation_kind}/{reply_mode}]",
    )
    assert (code, detail) == (None, None)

    invalid_cases = [
        ("unknown_scene", "你好", "SCENE_PROMPT_UNKNOWN_SCENE"),
        ("group", 123, "SCENE_PROMPT_INVALID_TYPE"),
        ("group", "   \n  ", "SCENE_PROMPT_EMPTY"),
        ("group", "x" * (MAX_TEMPLATE_LENGTH + 1), "SCENE_PROMPT_TOO_LONG"),
        ("group", "你好 {} ", "SCENE_PROMPT_SYNTAX_ERROR"),
        ("group", "你好 {0}", "SCENE_PROMPT_SYNTAX_ERROR"),
        ("group", "你好 {bot_name", "SCENE_PROMPT_SYNTAX_ERROR"),
        ("group", "你好 bot_name}", "SCENE_PROMPT_SYNTAX_ERROR"),
        ("group", "你好 {speaker_name!r}", "SCENE_PROMPT_SYNTAX_ERROR"),
        ("group", "你好 {speaker_name:10}", "SCENE_PROMPT_SYNTAX_ERROR"),
        ("group", "你好 {speaker_id.real}", "SCENE_PROMPT_INVALID_PLACEHOLDER"),
        ("group", "你好 {bot_name[0]}", "SCENE_PROMPT_INVALID_PLACEHOLDER"),
        ("group", "你好 {secret_key}", "SCENE_PROMPT_INVALID_PLACEHOLDER"),
        ("group", "上限 {max_chars}", "SCENE_PROMPT_INVALID_PLACEHOLDER"),
        ("proactive_share", "对 {speaker_name} 说", "SCENE_PROMPT_INVALID_PLACEHOLDER"),
    ]
    for scene, template, expected_code in invalid_cases:
        code, _ = validate_scene_template(scene, template)
        assert code == expected_code

    # Braces inside variable values (like user display names) never fail or inject
    registry = ScenePromptRegistry(clock=lambda: 1000)
    rendered = registry.render(
        "group",
        {
            "bot_name": "盈盈",
            "conversation_kind": "群聊",
            "speaker_name": "{evil_name}{0}",
            "speaker_id": "uid-9",
            "reply_mode": "直接回应",
        },
    )
    assert "{evil_name}{0}" in rendered.text
    assert rendered.template_version == builtin_version_id("group")

    meta = scene_prompt_metadata()
    assert meta["scene_prompts_enabled"]["default"] is False
    assert set(meta["scenes"]) == set(SCENE_KEYS)
    for scene in SCENE_KEYS:
        names = {item["name"] for item in meta["scenes"][scene]["allowed_placeholders"]}
        assert names == ALLOWED_PLACEHOLDERS[scene]


def test_long_answer_classifier_positive_and_negative():
    positives = [
        "请详细说明一下 Python asyncio 事件循环是怎么调度的",
        "能帮我分析一下这两个方案的优缺点吗？",
        "如何配置 Nginx 反向代理，给个入门步骤和示例",
        "写一段代码实现带超时的令牌桶限流器",
        "这段报错怎么排查：\nTraceback (most recent call last):\n  File \"a.py\", line 1",
        "看看这段代码为什么死循环：\n```python\nwhile True:\n    pass\n```",
    ]
    for sample in positives:
        assert is_long_answer_request(sample), f"expected long_answer for: {sample}"
        assert (
            select_scene(conversation_type="group", purpose="direct", text=sample)
            == "long_answer"
        )
        assert (
            select_scene(conversation_type="private", purpose="direct", text=sample)
            == "long_answer"
        )

    negatives = [
        "今天加班写代码好累啊",
        "晚上吃什么比较好",
        "哈哈太离谱了",
        "你觉得这个配色怎么样",
        "早上好呀",
        "",
    ]
    for sample in negatives:
        assert not is_long_answer_request(sample), f"unexpected long_answer: {sample}"

    # Proactive non-directed messages do not promote to long_answer unless social candidate
    assert (
        select_scene(
            conversation_type="group",
            purpose="proactive",
            text="请详细说明一下这个架构设计",
        )
        == "group"
    )
    assert (
        select_scene(
            conversation_type="private",
            purpose="proactive",
            text="聊到一半",
            has_social_candidate=True,
        )
        == "proactive_share"
    )


def test_registry_fallback_preserves_last_valid_and_audits_errors():
    audited = []
    registry = ScenePromptRegistry(
        overrides={
            "group": "无效模板 {not_allowed}",
            "private": "私聊定版：{speaker_name}({speaker_id})",
        },
        clock=lambda: 5000,
        audit_sink=audited.append,
    )
    assert len(audited) == 1
    assert audited[0].scene == "group"
    assert audited[0].code == "SCENE_PROMPT_INVALID_PLACEHOLDER"
    assert audited[0].fallback_version == builtin_version_id("group")

    snap = registry.snapshot()
    assert snap["active"]["group"]["version"] == builtin_version_id("group")
    assert snap["active"]["group"]["fallback"] is True
    assert snap["active"]["private"]["version"] == custom_version_id(
        "private", "私聊定版：{speaker_name}({speaker_id})"
    )
    assert snap["active"]["private"]["fallback"] is False

    # Now update group to a valid custom template, then try breaking it: must retain last valid custom
    valid_custom_group = "群聊定版：{speaker_name}说 {reply_mode}"
    errors = registry.apply_overrides({"group": valid_custom_group}, now_ms=6000)
    assert errors == []
    custom_ver = custom_version_id("group", valid_custom_group)
    assert registry.snapshot()["active"]["group"]["version"] == custom_ver

    bad_errors = registry.apply_overrides({"group": "坏掉了 {unclosed"}, now_ms=7000)
    assert len(bad_errors) == 1
    assert bad_errors[0].code == "SCENE_PROMPT_SYNTAX_ERROR"
    assert bad_errors[0].fallback_version == custom_ver
    rendered = registry.render(
        "group",
        {
            "bot_name": "盈盈",
            "conversation_kind": "群聊",
            "speaker_name": "阿青",
            "speaker_id": "u-1",
            "reply_mode": "直接回应",
        },
        now_ms=7001,
    )
    assert rendered.text == "群聊定版：阿青说 直接回应"
    assert rendered.template_version == custom_ver
    assert rendered.fallback_error_code == "SCENE_PROMPT_SYNTAX_ERROR"

    # Explicit None resets cleanly back to built-in
    assert registry.apply_overrides({"group": None}, now_ms=8000) == []
    assert registry.snapshot()["active"]["group"]["version"] == builtin_version_id("group")
    assert registry.snapshot()["active"]["group"]["fallback"] is False


def test_batch1_scenes_long_answer_cap_and_rollback(tmp_path, monkeypatch):
    async def run():
        fixture = load_fixture()
        harness = ReplayHarness(tmp_path / "b1_scenes", fixture)
        try:
            runtime, plugin = await harness.start(scene_prompts_enabled=True)

            # 1. Group casual chat -> group scene, cap 256, 1 model call, raw spoken text
            harness.http.push_text("哈哈晚上吃面条吧，清淡点好。")
            await plugin.ingress_event(
                make_official_event(
                    "b1-group-short",
                    harness.event_sends,
                    client=harness.official_client,
                    text="晚上吃什么好呀",
                    actor="u-group",
                    directed=True,
                    clock=harness.clock,
                )
            )
            await harness.drain()
            await runtime.send_next()

            # 2. Private chat -> private scene
            harness.http.push_text("抱抱你，加班确实太耗神了。")
            await plugin.ingress_event(
                make_official_event(
                    "b1-private",
                    harness.event_sends,
                    client=harness.official_client,
                    text="今天加班写代码好累啊",
                    actor="u-priv",
                    private=True,
                    clock=harness.clock,
                )
            )
            await harness.drain()
            await runtime.send_next()

            # 3. Group explicit long answer -> long_answer scene + higher output_cap
            harness.http.push_text("1. 先定义状态机；2. 按步骤校验。\n```python\nprint('ok')\n```")
            await plugin.ingress_event(
                make_official_event(
                    "b1-long",
                    harness.event_sends,
                    client=harness.official_client,
                    text="请详细说明一下怎么配置并写一段示例代码",
                    actor="u-group",
                    directed=True,
                    clock=harness.clock,
                )
            )
            await harness.drain()
            await runtime.send_next()

            assert len(harness.http.requests) == 3
            req_group, req_priv, req_long = harness.http.requests
            assert SCENE_PROMPT_HEADER in req_group["messages"][0]["content"]
            assert "建议 1–2 句自然口语" in req_group["messages"][0]["content"]
            assert req_group["max_tokens"] == 256

            assert "顺着u-priv（ID u-priv）" in req_priv["messages"][0]["content"]
            assert "篇幅跟着对方的投入" in req_priv["messages"][0]["content"]

            assert "保留必要的结构、步骤、例子、引用与完整代码" in req_long["messages"][0]["content"]
            assert req_long["max_tokens"] > 256

            # Raw spoken output preserved without intentional typos/translation (D12-A)
            assert [item["text"] for item in harness.event_sends] == [
                "哈哈晚上吃面条吧，清淡点好。",
                "抱抱你，加班确实太耗神了。",
                "1. 先定义状态机；2. 按步骤校验。\n```python\nprint('ok')\n```",
            ]

            diag = read_turn_diagnostics(runtime, limit=None)
            by_ext = {t["external_id"]: t for t in diag["turns"]}
            assert by_ext["b1-group-short"]["template_version"] == builtin_version_id("group")
            assert by_ext["b1-group-short"]["prompt_scene"] == "group"
            assert by_ext["b1-private"]["template_version"] == builtin_version_id("private")
            assert by_ext["b1-long"]["template_version"] == builtin_version_id("long_answer")
        finally:
            await harness.close()

        # 4. Rollback via scene_prompts_enabled=False restores exact Batch 0 prompt shape
        rb_harness = ReplayHarness(tmp_path / "b1_rollback", fixture)
        try:
            runtime2, plugin2 = await rb_harness.start(scene_prompts_enabled=False)
            rb_harness.http.push_text("晚上吃面。")
            await plugin2.ingress_event(
                make_official_event(
                    "rb-1",
                    rb_harness.event_sends,
                    client=rb_harness.official_client,
                    text="晚上吃什么好呀",
                    directed=True,
                    clock=rb_harness.clock,
                )
            )
            await rb_harness.drain()
            await runtime2.send_next()
            assert rb_harness.http.requests[0]["messages"][0]["content"] == "trusted fixture persona"
            user_msg = rb_harness.http.requests[0]["messages"][-1]["content"]
            assert "\n当前消息：\n晚上吃什么好呀" in user_msg
            assert "当前待回应目标" not in user_msg
            diag2 = read_turn_diagnostics(runtime2, limit=None)["turns"][0]
            assert diag2["template_version"] is None
            assert "prompt_scene" not in diag2
        finally:
            await rb_harness.close()

    asyncio.run(run())


def test_separated_target_block_same_nickname_and_old_quote(tmp_path, monkeypatch):
    async def run():
        fixture = load_fixture()
        harness = ReplayHarness(tmp_path / "b1_identity", fixture)
        try:
            runtime, plugin = await harness.start(
                enable_napcat=True,
                napcat_m4_groups=("group-456",),
                scene_prompts_enabled=True,
            )
            client = harness.onebot_client
            # Background message from 小明 (uid-a)
            await plugin.ingress_event(
                make_onebot_event(
                    "msg-bg",
                    harness.event_sends,
                    client=client,
                    text="我想喝冰美式",
                    actor="uid-a",
                    sender_name="小明",
                    directed=False,
                    clock=harness.clock,
                )
            )
            harness.http.push_json({"speak": False, "text": "", "desire": None})
            await harness.drain()

            # Second 小明 (uid-b) speaks something else (undirected, silent)
            harness.clock.advance(1000, runtime)
            await plugin.ingress_event(
                make_onebot_event(
                    "msg-mid",
                    harness.event_sends,
                    client=client,
                    text="我想喝乌龙茶",
                    actor="uid-b",
                    sender_name="小明",
                    directed=False,
                    clock=harness.clock,
                )
            )
            harness.http.push_json({"speak": False, "text": "", "desire": None})
            await harness.drain()

            # First 小明 (uid-a) replies quoting msg-mid with a directed question
            harness.clock.advance(1000, runtime)
            Reply = type("Reply", (), {"id": "msg-mid", "sender_id": "uid-b"})
            Plain = type("Plain", (), {"text": "你觉得呢"})
            At = type("At", (), {"qq": "bot-2"})
            quoted = make_onebot_event(
                "msg-cur",
                harness.event_sends,
                client=client,
                text="你觉得呢",
                actor="uid-a",
                sender_name="小明",
                directed=True,
                parts=[Reply(), Plain(), At()],
                clock=harness.clock,
            )
            harness.http.push_text("uid-a 是美式，uid-b 是乌龙茶。")
            await plugin.ingress_event(quoted)
            await harness.drain()
            await runtime.send_next()

            user_prompt = harness.http.requests[-1]["messages"][-1]["content"]
            assert user_prompt.count("当前待回应目标") == 1
            bg_part, target_part = user_prompt.split("当前待回应目标", 1)
            assert "msg-bg" in bg_part and "msg-mid" in bg_part
            assert "msg-cur" not in bg_part
            assert "我想喝冰美式" in bg_part and "我想喝乌龙茶" in bg_part
            assert "你觉得呢" not in bg_part
            assert "说话人：小明（真实账号 ID：uid-a，消息 msg-cur，引用消息 msg-mid" in target_part
            assert "消息内容：你觉得呢" in target_part
            assert target_part.count("你觉得呢") == 1
            # Same-nickname members distinguished by real account_id
            assert "小明（ID uid-a" in bg_part and "小明（ID uid-b" in bg_part
        finally:
            await harness.close()

    asyncio.run(run())


def test_own_speech_states_and_multiturn_history_across_edits(tmp_path, monkeypatch):
    async def run():
        fixture = load_fixture()
        harness = ReplayHarness(tmp_path / "b1_history", fixture)
        try:
            runtime, plugin = await harness.start(
                m4_groups=("group-456",), scene_prompts_enabled=True
            )
            db = runtime.repository.connection

            # Round 1: Confirmed direct reply
            harness.http.push_text("第一句确认发出去。")
            await plugin.ingress_event(
                make_official_event(
                    "h1",
                    harness.event_sends,
                    client=harness.official_client,
                    text="先聊第一件事",
                    directed=True,
                    clock=harness.clock,
                )
            )
            await harness.drain()
            s1 = await runtime.send_next()
            attempt1 = db.execute(
                "SELECT id FROM yy_delivery_attempts WHERE speech_id=?", (s1["id"],)
            ).fetchone()[0]
            await runtime.delivery.record_receipt(
                Receipt(
                    command_id="h1-confirm",
                    attempt_id=attempt1,
                    scope="official/app-123/group/group-456",
                    kind="confirmed",
                    occurred_at=harness.clock.now_ms(),
                    platform_message_id="p-1",
                )
            )

            # Round 2: Submitted-only direct reply
            harness.clock.advance(1000, runtime)
            marker = "[本地发送记录：仅提交，未确认送达，不可声称用户已收到]"
            harness.http.push_text(f"{marker}\n{marker}\n第二句已提交未回执。")
            await plugin.ingress_event(
                make_official_event(
                    "h2",
                    harness.event_sends,
                    client=harness.official_client,
                    text="第二件事怎么说",
                    directed=True,
                    clock=harness.clock,
                )
            )
            await harness.drain()
            submitted = await runtime.send_next()
            assert submitted["state"] == "submitted"
            segment = db.execute("SELECT text FROM yy_speech_segments WHERE speech_id=?", (submitted["id"],)).fetchone()[0]
            assert segment == "第二句已提交未回执。"
            # Emulate an already submitted record saved by the old implementation.
            db.execute("UPDATE yy_speech_segments SET text=? WHERE speech_id=?", (f"{marker}\n{segment}", submitted["id"]))

            # Round 3: Uncertain proactive speech (ambiguous failure on send)
            harness.clock.advance(1000, runtime)
            harness.http.push_json(
                {"speak": True, "text": "第三句发送结果不明。", "desire": None}
            )
            await plugin.ingress_event(
                make_official_event(
                    "h3",
                    harness.event_sends,
                    client=harness.official_client,
                    text="顺便看看这个",
                    directed=False,
                    clock=harness.clock,
                )
            )
            await harness.drain()
            harness.context_send_fail = True
            assert (await runtime.send_next())["state"] == "uncertain"
            harness.context_send_fail = False

            # Round 4: Queued unsent draft (must stay out of both own_block and history!)
            harness.clock.advance(1000, runtime)
            harness.http.push_text("第四句还在排队拟答，尚未发出。")
            await plugin.ingress_event(
                make_official_event(
                    "h4-queued",
                    harness.event_sends,
                    client=harness.official_client,
                    text="帮我草拟一下",
                    directed=True,
                    clock=harness.clock,
                )
            )
            await harness.drain()

            # Mutate scene template between rounds to verify history survives template edits!
            runtime.scene_prompts.apply_overrides(
                {"long_answer": "自定义长答：{speaker_name} 提问 {reply_mode}"},
                now_ms=harness.clock.now_ms(),
            )

            # Round 5: Long answer query checks history & own_block states
            harness.clock.advance(1000, runtime)
            harness.http.push_text("详细说明如下。")
            await plugin.ingress_event(
                make_official_event(
                    "h5-check",
                    harness.event_sends,
                    client=harness.official_client,
                    text="请详细说明前面的结论",
                    directed=True,
                    clock=harness.clock,
                )
            )
            await harness.drain()

            req_msgs = harness.http.requests[-1]["messages"]
            assert "自定义长答：" in req_msgs[0]["content"]
            assistant_msgs = [m["content"] for m in req_msgs if m["role"] == "assistant"]
            assert any("第一句确认发出去。" in c for c in assistant_msgs)
            assert "第二句已提交未回执。" in assistant_msgs
            assert all(marker not in m["content"] for m in req_msgs)
            assert all("第三句发送结果不明。" not in c for c in assistant_msgs)
            assert all("第四句还在排队拟答" not in c for c in assistant_msgs)

            user_content = req_msgs[-1]["content"]
            assert "已确认送达）：第一句确认发出去。" in user_content
            assert "已提交待确认（不可声称对方已收到））：第二句已提交未回执。" in user_content
            assert "已提交未确认送达（不可声称对方已收到））：第三句发送结果不明。" in user_content
            assert "第四句还在排队拟答" not in json.dumps(req_msgs, ensure_ascii=False)

            # Persona change MUST still invalidate prior history rounds!
            runtime.persona_loader = lambda: SimpleNamespace(
                text="changed persona text",
                version="persona-v2",
                source_id="fixture",
            )
            harness.clock.advance(1000, runtime)
            harness.http.push_text("新人设回答。")
            await plugin.ingress_event(
                make_official_event(
                    "h6-persona-changed",
                    harness.event_sends,
                    client=harness.official_client,
                    text="你好呀",
                    directed=True,
                    clock=harness.clock,
                )
            )
            await harness.drain()
            post_persona_msgs = harness.http.requests[-1]["messages"]
            assert [m for m in post_persona_msgs if m["role"] == "assistant"] == []
        finally:
            await harness.close()

    asyncio.run(run())


def test_m4_proactive_social_share_and_tool_rounds(tmp_path, monkeypatch):
    async def run():
        # A new reading result enters the ordinary proactive conversation.
        social_dir = tmp_path / "social"
        social_dir.mkdir(parents=True, exist_ok=True)
        runtime, plugin, profile, client, _, source = await n4_setup(
            social_dir, monkeypatch
        )
        try:
            data = json.loads(profile.read_text(encoding="utf-8"))
            data["scene_prompts_enabled"] = True
            profile.write_text(json.dumps(data), encoding="utf-8")
            runtime, plugin = await reopen(plugin, profile)
            assert runtime.release_profile.scene_prompts_enabled

            await create_reading(runtime, monkeypatch, source)
            assert runtime.social.schedule()
            calls = scripted_http(monkeypatch, [social_decision(True, "刚看到个有意思的边关史料。", "share")])
            assert await runtime.run_next()

            sys_prompt = calls[0]["messages"][0]["content"]
            assert SCENE_PROMPT_HEADER in sys_prompt
            assert M4_INSTRUCTION in sys_prompt
            assert any("自己的真实进展候选" in msg["content"] for msg in calls[0]["messages"])
            assert runtime.repository.connection.execute("SELECT COUNT(*) FROM yy_conversation_shares").fetchone()[0] == 1

            activity = read_activity(runtime)
            assert activity["scene_prompts"]["enabled"] is True
            assert len(activity["scene_prompts"]["recent_shares"]) == 1
            assert activity["scene_prompts"]["recent_shares"][0][
                "template_version"
            ] == builtin_version_id("proactive_share")

            # M4 proactive follow-up in group preserves M4_INSTRUCTION JSON contract
            m4_calls = scripted_http(
                monkeypatch,
                [social_decision(False), social_decision(True, "顺路聊聊。", "share")],
            )
            await plugin.ingress_event(ordinary("m4-quiet", [], "大家在干嘛"))
            await drain(runtime)
            assert M4_INSTRUCTION in m4_calls[0]["messages"][0]["content"]
            assert SCENE_PROMPT_HEADER in m4_calls[0]["messages"][0]["content"]
        finally:
            await plugin.terminate()

        # 1b. Attached social_candidate inside M4 proactive conversation uses proactive_share
        from test_l1_l2_life import add_candidate, decision

        att_dir = tmp_path / "attached_social"
        att_dir.mkdir(parents=True, exist_ok=True)
        rt_l3, pl_l3, _, _ = await l3_setup(att_dir, monkeypatch)
        try:
            l3_prof = tmp_path / "attached_social" / "profile.json"
            pdoc = json.loads(l3_prof.read_text(encoding="utf-8"))
            pdoc["scene_prompts_enabled"] = True
            l3_prof.write_text(json.dumps(pdoc), encoding="utf-8")
            rt_l3, pl_l3 = await reopen(pl_l3, l3_prof)
            await add_candidate(rt_l3, pl_l3)
            attached_calls = scripted_http(
                monkeypatch,
                [
                    {"role": "assistant", "content": "我也好奇。"},
                    decision("ready", "雁门关"),
                    social_decision(False, action="later"),
                    social_decision(True, "我查到雁门关确实是一处古关隘。", "share"),
                ],
            )
            assert await rt_l3.run_next()
            assert (await rt_l3.send_next())["state"] == "submitted"
            assert rt_l3.life.consume_candidate() and await rt_l3.life.run_next()
            assert await rt_l3.life.run_next()
            await drain(rt_l3)
            assert rt_l3.social.schedule() and await rt_l3.run_next()
            await pl_l3.ingress_event(ordinary("occasion", [], "刚才那事怎样了"))
            await drain(rt_l3)
            assert (await rt_l3.send_next())["state"] == "submitted"
            last_sys = attached_calls[-1]["messages"][0]["content"]
            assert SCENE_PROMPT_HEADER in last_sys and "主动分享" in last_sys
            assert M4_INSTRUCTION in last_sys
            diag_l3 = read_turn_diagnostics(rt_l3, limit=None)["turns"]
            occ_turn = next(t for t in diag_l3 if t["external_id"] == "occasion")
            assert occ_turn["template_version"] == builtin_version_id("proactive_share")
            assert occ_turn["prompt_scene"] == "proactive_share"
        finally:
            await pl_l3.terminate()

        # 2. Same-turn tool rounds (send_work_full_text & recall_memory) under scene_prompts_enabled
        fixture = load_fixture()
        harness = ReplayHarness(tmp_path / "tools", fixture)
        try:
            rt, pl = await harness.start(
                memory_enabled=True, unlimited=True, scene_prompts_enabled=True
            )
            db = rt.repository.connection
            await pl.ingress_event(
                make_official_event(
                    "src-work",
                    harness.event_sends,
                    client=harness.official_client,
                    text="之前写过一篇短篇",
                    directed=True,
                    clock=harness.clock,
                )
            )
            harness.http.push_text("嗯，我记着。")
            await harness.drain()
            await rt.send_next()

            ev = db.execute(
                "SELECT id,scope FROM yy_evidence WHERE external_id='src-work'"
            ).fetchone()
            now = rt.clock()
            db.execute(
                "INSERT INTO yy_tasks(id,revision,created_at,updated_at,origin,origin_id,"
                "scope,goal,spec_json,spec_digest,state,priority,deadline_at) "
                "VALUES('t-work',1,?,?,'user_request','src-work',?,'写稿','{}','d','succeeded',40,?)",
                (now, now, ev["scope"], now),
            )
            db.execute(
                "INSERT INTO yy_work_versions(work_id,version,task_id,evidence_id,scope,"
                "created_at,title,body,progress,next_intent) "
                "VALUES('w-1',1,'t-work',?,?,?,'《夜灯》','全文第一句。','完成','无')",
                (ev["id"], ev["scope"], now),
            )
            harness.http.push_text("今天挺安静的。")
            await pl.ingress_event(
                make_official_event(
                    "casual-after-work",
                    harness.event_sends,
                    client=harness.official_client,
                    text="今天过得怎样？",
                    directed=True,
                    clock=harness.clock,
                )
            )
            await harness.drain()
            assert (await rt.send_next())["state"] == "submitted"
            casual_request = harness.http.requests[-1]
            casual_material = json.dumps(casual_request, ensure_ascii=False)
            assert "《夜灯》" not in casual_material
            assert "全文第一句。" not in casual_material
            assert "send_work_full_text" not in [
                t["function"]["name"] for t in casual_request.get("tools", [])
            ]
            harness.http.push_tool_call(
                call_id="tc-recall",
                name="recall_memory",
                arguments={"cues": ["夜灯"]},
            )
            harness.http.push_tool_call(
                call_id="tc-work",
                name="send_work_full_text",
                arguments={"serial": 1},
            )
            harness.http.push_text("请详细说明：这是原文。")
            await pl.ingress_event(
                make_official_event(
                    "ask-work-long",
                    harness.event_sends,
                    client=harness.official_client,
                    text="请详细说明并把历史短篇《夜灯》的完整正文发我看下",
                    directed=True,
                    clock=harness.clock,
                )
            )
            await harness.drain()
            result = await rt.send_next()
            assert result["state"] == "submitted"
            assert any("全文第一句。" in s["text"] for s in harness.event_sends)
            assert SCENE_PROMPT_HEADER in harness.http.requests[-1]["messages"][0]["content"]
            assert any(
                t["external_id"] == "ask-work-long"
                and t["template_version"] == builtin_version_id("long_answer")
                for t in read_turn_diagnostics(rt, limit=None)["turns"]
            )
        finally:
            await harness.close()

    asyncio.run(run())


def test_settings_validation_disk_fallback_and_read_only_activity(tmp_path):
    # 1. Old profile JSON missing new keys loads with backward-compatible defaults
    path = tmp_path / "profile.json"
    fixture = m2_profile(tmp_path, version="mvp0-plugin-qq-v1")
    raw_doc = json.loads(fixture.model_dump_json())
    raw_doc.pop("scene_prompts_enabled", None)
    raw_doc.pop("scene_prompts", None)
    path.write_text(json.dumps(raw_doc), encoding="utf-8")

    # Non-QQ profile rejects scene_prompts_enabled/scene_prompts
    non_qq = json.loads(m2_profile(tmp_path, version="mvp0-plugin-m3-v1").model_dump_json())
    non_qq["scene_prompts_enabled"] = True
    with pytest.raises(ValidationError, match="SCENE_PROMPTS_QQ_ONLY"):
        MVP0Profile.model_validate_json(json.dumps(non_qq))

    core, load, save = setup_view(path, enabled=True)
    snap = load()
    assert snap["settings"]["scene_prompts_enabled"] is False
    assert snap["settings"]["scene_prompts"] == {}
    assert "scenes" in snap["scene_prompts_schema"]
    assert snap["scene_prompts_status"]["saved"]["scenes"]["group"]["version"] == builtin_version_id("group")

    # Invalid settings edits leave file bytes and mtime intact
    before = path.read_bytes()
    mtime_before = path.stat().st_mtime_ns
    for bad_patch, expected_code, expected_field in [
        ({"scene_prompts": {"group": "非法 {unknown_var}"}}, "SCENE_PROMPT_INVALID_PLACEHOLDER", "scene_prompts.group"),
        ({"scene_prompts": {"private": "   "}}, "SCENE_PROMPT_EMPTY", "scene_prompts.private"),
        ({"scene_prompts": {"long_answer": "坏了 {open"}}, "SCENE_PROMPT_SYNTAX_ERROR", "scene_prompts.long_answer"),
        ({"scene_prompts": {"bad_scene": "hi"}}, "SCENE_PROMPT_UNKNOWN_SCENE", "scene_prompts"),
        ({"scene_prompts": "not-dict"}, "INVALID_SETTINGS", "scene_prompts"),
    ]:
        res = save({"revision": snap["revision"], **bad_patch})
        assert res["status"] == "error"
        assert res["message"].startswith(expected_code)
        assert expected_field in res["fields"]
        assert path.read_bytes() == before
        assert path.stat().st_mtime_ns == mtime_before

    # Valid edit + reset via None
    saved = save(
        {
            "revision": snap["revision"],
            "scene_prompts_enabled": True,
            "scene_prompts": {
                "group": "定制群聊：{speaker_name}",
                "private": "定制私聊：{speaker_name}",
            },
        }
    )
    assert saved["status"] == "success"
    assert saved["data"]["pending"]
    assert saved["data"]["settings"]["scene_prompts_enabled"] is True
    assert saved["data"]["scene_prompts_status"]["saved"]["scenes"]["group"]["source"] == "custom"

    reset_one = save(
        {
            "revision": saved["data"]["revision"],
            "scene_prompts": {"group": None},
        }
    )
    assert reset_one["status"] == "success"
    assert "group" not in reset_one["data"]["settings"]["scene_prompts"]
    assert reset_one["data"]["settings"]["scene_prompts"]["private"] == "定制私聊：{speaker_name}"

    # 2. Hand-edited invalid profile on disk: runtime boots safely with built-in fallback + audit
    async def run_broken_disk():
        fix = load_fixture()
        harness = ReplayHarness(tmp_path / "broken_disk", fix)
        try:
            rt, pl = await harness.start(
                scene_prompts_enabled=True,
                scene_prompts={
                    "group": "坏掉的模板 {unknown_placeholder}",
                    "private": "合法私聊：{speaker_name}",
                },
            )
            db = rt.repository.connection
            audit_rows = db.execute(
                "SELECT entity_id, to_state, reason_code FROM yy_audit WHERE entity_kind='scene_prompt'"
            ).fetchall()
            assert [(r[0], r[1], r[2]) for r in audit_rows] == [
                ("group", builtin_version_id("group"), "SCENE_PROMPT_INVALID_PLACEHOLDER")
            ]

            harness.http.push_text("稳妥回复。")
            await pl.ingress_event(
                make_official_event(
                    "fb-turn",
                    harness.event_sends,
                    client=harness.official_client,
                    text="在群里问一句",
                    directed=True,
                    clock=harness.clock,
                )
            )
            await harness.drain()
            await rt.send_next()

            changes_before = db.total_changes
            diag = read_turn_diagnostics(rt, limit=None)
            act = read_activity(rt)
            assert db.total_changes == changes_before
            turn = diag["turns"][0]
            assert turn["template_version"] == builtin_version_id("group")
            assert turn["prompt_fallback_error"] == "SCENE_PROMPT_INVALID_PLACEHOLDER"
            assert act["scene_prompts"]["active"]["group"]["fallback"] is True
            assert act["scene_prompts"]["active"]["private"]["source"] == "custom"
            assert act["scene_prompts"]["recent_errors"][0]["code"] == "SCENE_PROMPT_INVALID_PLACEHOLDER"
        finally:
            await harness.close()

    asyncio.run(run_broken_disk())
