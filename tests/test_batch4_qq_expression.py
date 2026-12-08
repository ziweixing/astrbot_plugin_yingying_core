"""Offline contract & replay tests for Batch 4: QQ quote, dual-bubble, multi-segment delivery, emoji & voice."""

import asyncio
import json
from pathlib import Path

import pytest
from pydantic import ValidationError

from astrbot_plugin_yingying_core.activity_view import (
    read_activity,
    read_turn_diagnostics,
)
from astrbot_plugin_yingying_core.adapters.qq_accounts import OneBotIngress
from astrbot_plugin_yingying_core.adapters.qq_official_inbound import OfficialQQIngress
from astrbot_plugin_yingying_core.delivery import Receipt
from astrbot_plugin_yingying_core.qq_expression import (
    resolve_adapter_capabilities,
    split_casual_bubbles,
)
from astrbot_plugin_yingying_core.store import Repository
from baseline_replay import (
    ReplayHarness,
    load_fixture,
    make_official_event,
    make_onebot_event,
)
from test_m2_plugin_memory import profile as m2_profile
from test_settings_view import setup_view


def _build_5000_work_body() -> str:
    unit = "山海卷第四章：守灯人沿着石阶缓缓向上，海风吹动长袍与旧笔记的页角。远处的灯塔还在按固定节奏闪烁，记录着今夜潮汐水位与航道变化。"
    return (unit * ((5000 // len(unit)) + 2))[:5000]


def _seed_work(runtime, *, scope: str, external_id: str, work_id: str, title: str, body: str):
    db = runtime.repository.connection
    now = runtime.clock()
    ev_id = db.execute(
        "SELECT id FROM yy_evidence WHERE scope=? AND external_id=?",
        (scope, external_id),
    ).fetchone()[0]
    with runtime.repository.transaction() as conn:
        conn.execute(
            "INSERT INTO yy_tasks(id,revision,created_at,updated_at,origin,origin_id,"
            "scope,goal,spec_json,spec_digest,state,priority,deadline_at) "
            "VALUES(?,1,?,?, 'user_request',?,?, '写一稿','{}','digest','succeeded',40,?)",
            (f"task-{work_id}", now, now, external_id, scope, now),
        )
        conn.execute(
            "INSERT INTO yy_work_versions(work_id,version,task_id,evidence_id,scope,"
            "created_at,title,body,progress,next_intent) "
            "VALUES(?,1,?,?,?,?,?,?, '完成初稿', '无')",
            (work_id, f"task-{work_id}", ev_id, scope, now, title, body),
        )


def test_adapter_capabilities_profile_migration_045_and_settings_view(tmp_path):
    official_caps = OfficialQQIngress.capabilities()
    onebot_caps = OneBotIngress.capabilities()
    assert official_caps["adapter_name"] == "qq_official"
    assert official_caps["native_quote"] is False
    assert official_caps["multi_segment_direct"] is True
    assert onebot_caps["adapter_name"] == "aiocqhttp"
    assert onebot_caps["native_quote"] is True
    assert onebot_caps["reliable_receipt"] is True

    # Profile validation bounds and QQ-only gates
    for kwargs, err in [
        ({"qq_quote_enabled": True}, "MVP0"),  # checked with non-qq version below
        (
            {"multi_segment_delivery_enabled": False, "casual_bubble_split_enabled": True},
            "CASUAL_BUBBLE_REQUIRES_MULTI_SEGMENT",
        ),
        (
            {"qq_emoji_allowed_scopes": ("",)},
            "QQ_EMOJI_SCOPES_INVALID",
        ),
        (
            {"qq_emoji_allowed_scopes": ("official/app-123/group/group-456",) * 2},
            "QQ_EMOJI_SCOPES_INVALID",
        ),
    ]:
        if err == "MVP0":
            continue
        with pytest.raises(ValidationError, match=err):
            m2_profile(tmp_path, version="mvp0-plugin-qq-v1", **kwargs)

    with pytest.raises(ValidationError, match="QQ_EXPRESSION_QQ_ONLY"):
        m2_profile(tmp_path, version="mvp0-plugin-m3-v1", qq_quote_enabled=True)

    # Incremental DB migration 044 -> 045
    migrations_dir = Path(__file__).resolve().parent.parent / "migrations"
    all_sql = sorted(migrations_dir.glob("*.sql"))
    assert len(all_sql) == 70
    pre_045 = tmp_path / "pre_045"
    pre_045.mkdir()
    for f in all_sql[:44]:
        (pre_045 / f.name).write_text(f.read_text(encoding="utf-8"), encoding="utf-8")

    repo = Repository(tmp_path / "upgrade45.db")
    try:
        repo.migrate(now_ms=1000, directory=pre_045)
        before_tables = {
            r[0]
            for r in repo.connection.execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
            ).fetchall()
        }
        assert "yy_speech_expression" not in before_tables

        repo.migrate(now_ms=2000, directory=migrations_dir)
        after_tables = {
            r[0]
            for r in repo.connection.execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
            ).fetchall()
        }
        assert "yy_speech_expression" in after_tables
        assert repo.connection.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
        assert repo.connection.execute("PRAGMA foreign_key_check").fetchall() == []
    finally:
        repo.close()

    # Old profile load + SettingsView schema/status + cascade disable
    profile_path = tmp_path / "profile.json"
    old_doc = json.loads(m2_profile(tmp_path, version="mvp0-plugin-qq-v1").model_dump_json())
    for k in (
        "qq_quote_enabled",
        "qq_quote_mode",
        "multi_segment_delivery_enabled",
        "casual_bubble_split_enabled",
        "casual_bubble_max_segments",
        "typing_simulation_enabled",
        "typing_delay_max_ms",
        "qq_emoji_enabled",
        "qq_emoji_allowed_scopes",
        "qq_voice_enabled",
    ):
        old_doc.pop(k, None)
    profile_path.write_text(json.dumps(old_doc), encoding="utf-8")

    _, load, save = setup_view(profile_path, enabled=True)
    snap = load()
    assert snap["qq_expression_status"]["saved"]["multi_segment_delivery_enabled"] is False
    assert snap["qq_expression_status"]["saved"]["qq_quote_enabled"] is False
    assert set(snap["qq_expression_schema"]) == {
        "qq_quote_enabled",
        "qq_quote_mode",
        "multi_segment_delivery_enabled",
        "casual_bubble_split_enabled",
        "casual_bubble_max_segments",
        "typing_simulation_enabled",
        "typing_delay_max_ms",
        "qq_emoji_enabled",
        "qq_emoji_allowed_scopes",
        "qq_voice_enabled",
    }

    res1 = save(
        {
            "revision": snap["revision"],
            "multi_segment_delivery_enabled": True,
            "casual_bubble_split_enabled": True,
            "qq_quote_enabled": True,
            "qq_emoji_enabled": True,
            "qq_emoji_allowed_scopes": ["official/app-123/group/group-456"],
        }
    )
    assert res1["status"] == "success"
    snap2 = load()
    assert snap2["qq_expression_status"]["saved"]["casual_bubble_split_enabled"] is True

    # Turning off multi_segment_delivery_enabled cascades casual_bubble_split_enabled to False
    res2 = save(
        {
            "revision": snap2["revision"],
            "multi_segment_delivery_enabled": False,
        }
    )
    assert res2["status"] == "success"
    snap3 = load()
    assert snap3["qq_expression_status"]["saved"]["multi_segment_delivery_enabled"] is False
    assert snap3["qq_expression_status"]["saved"]["casual_bubble_split_enabled"] is False


def test_static_risk_1_fix_5000_char_work_and_single_reply_adapters(tmp_path):
    async def run():
        fixture = load_fixture()
        harness = ReplayHarness(tmp_path / "risk1_fixed", fixture)
        try:
            runtime, plugin = await harness.start(
                enable_napcat=True,
                m4_groups=("group-456",),
                napcat_m4_groups=("group-456",),
                memory_enabled=True,
                unlimited=True,
                multi_segment_delivery_enabled=True,
            )
            db = runtime.repository.connection

            # Capability audit check through live ingress binding
            official_caps = resolve_adapter_capabilities(
                runtime.transport.binding, "official/app-123/group/group-456"
            )
            onebot_caps = resolve_adapter_capabilities(
                runtime.transport.binding, "napcat/bot-2/group/group-456"
            )
            assert official_caps["adapter_name"] == "qq_official"
            assert official_caps["native_quote"] is False
            assert onebot_caps["adapter_name"] == "aiocqhttp"
            assert onebot_caps["native_quote"] is True

            # 1. Plain >4096 response (5000 chars) succeeds in 2 segments on Official QQ
            long_plain = "甲" * 4000 + "。" + "乙" * 999
            harness.http.push_text(long_plain)
            await plugin.ingress_event(
                make_official_event(
                    "b4-long-plain",
                    harness.event_sends,
                    client=harness.official_client,
                    text="写长一点",
                    directed=True,
                    clock=harness.clock,
                )
            )
            await harness.drain()
            s0 = await runtime.send_next()
            assert s0["state"] == "submitted"
            assert (
                "official/app-123/group/group-456",
                "b4-long-plain",
            ) in runtime.event_registry.events
            s1 = await runtime.send_next()
            assert s1["state"] == "submitted"
            assert (
                "official/app-123/group/group-456",
                "b4-long-plain",
            ) not in runtime.event_registry.events
            assert "".join(item["text"] for item in harness.event_sends) == long_plain

            # 2. 5000-char original work delivers cleanly on BOTH Official QQ and OneBot
            work_body = _build_5000_work_body()
            _seed_work(
                runtime,
                scope="official/app-123/group/group-456",
                external_id="b4-long-plain",
                work_id="b4-work-1",
                title="守灯人夜记",
                body=work_body,
            )
            runtime.life.works.publish(
                work_id="b4-work-1", version=1, target_scope="napcat/bot-2/group/group-456"
            )
            for idx, (ext_id, make_ev) in enumerate(
                [
                    (
                        "b4-work-off",
                        lambda eid: make_official_event(
                            eid,
                            harness.event_sends,
                            client=harness.official_client,
                            text="发《守灯人夜记》全文",
                            directed=True,
                            clock=harness.clock,
                        ),
                    ),
                    (
                        "b4-work-ob",
                        lambda eid: make_onebot_event(
                            eid,
                            harness.event_sends,
                            client=harness.onebot_client,
                            text="发《守灯人夜记》全文",
                            directed=True,
                            clock=harness.clock,
                        ),
                    ),
                ]
            ):
                start_idx = len(harness.event_sends)
                harness.http.push_tool_call(
                    call_id=f"call-{idx}",
                    name="send_work_full_text",
                    arguments={"serial": 1},
                )
                harness.http.push_text("全文在下面：")
                await plugin.ingress_event(make_ev(ext_id))
                await harness.drain()
                seg0_res = await runtime.send_next()
                assert seg0_res["state"] == "submitted"
                seg1_res = await runtime.send_next()
                assert seg1_res["state"] == "submitted"
                assert await runtime.send_next() is None
                sent_combined = "".join(
                    item["text"] for item in harness.event_sends[start_idx:]
                )
                assert work_body in sent_combined
                assert not runtime.release_speeches

            # 3. Single-reply-only adapter WITH file_attachment capability sends full 5000-char file
            harness.onebot_platform.yy_capabilities = {
                "multi_segment_direct": False,
                "file_attachment": True,
            }
            uploaded = []
            runtime.transport.file_uploader = lambda **kw: uploaded.append(kw) or f"file://{kw['file_name']}"
            harness.http.push_tool_call(
                call_id="call-file",
                name="send_work_full_text",
                arguments={"serial": 1},
            )
            harness.http.push_text("给你的全文：")
            await plugin.ingress_event(
                make_onebot_event(
                    "b4-work-file",
                    harness.event_sends,
                    client=harness.onebot_client,
                    text="把全文发成文件",
                    directed=True,
                    clock=harness.clock,
                )
            )
            await harness.drain()
            file_res = await runtime.send_next()
            assert file_res["state"] == "submitted"
            assert len(uploaded) == 1
            assert uploaded[0]["text"].endswith(work_body)
            last_send = harness.event_sends[-1]
            assert last_send["payload"]["file_attachment"]["chars"] >= 5000
            expr_file = db.execute(
                "SELECT split_mode, delivery_mode, media_state FROM yy_speech_expression WHERE speech_id=?",
                (file_res["id"],),
            ).fetchone()
            assert tuple(expr_file) == ("file_attachment", "file_attachment", "submitted")

            # 4. Single-reply-only adapter WITHOUT file_attachment gives explicit limitation notice
            harness.official_platform.yy_capabilities = {
                "multi_segment_direct": False,
                "file_attachment": False,
            }
            harness.http.push_tool_call(
                call_id="call-cap",
                name="send_work_full_text",
                arguments={"serial": 1},
            )
            harness.http.push_text("试试看：")
            await plugin.ingress_event(
                make_official_event(
                    "b4-work-caplimit",
                    harness.event_sends,
                    client=harness.official_client,
                    text="再发一遍全文",
                    directed=True,
                    clock=harness.clock,
                )
            )
            await harness.drain()
            cap_res = await runtime.send_next()
            assert cap_res["state"] == "submitted"
            notice_text = harness.event_sends[-1]["text"]
            assert "暂不支持分段或原文文件附件" in notice_text
            assert "无法在保持原文完整的前提下直接发出" in notice_text
            assert db.execute(
                "SELECT reason_code FROM yy_audit WHERE entity_id=? AND reason_code='DELIVERY_CAPACITY_LIMITED'",
                (cap_res["id"],),
            ).fetchone()
        finally:
            await harness.close()

    asyncio.run(run())


def test_conditional_quote_multi_person_fallback_and_invalidated_anchor(tmp_path):
    async def run():
        fixture = load_fixture()
        harness = ReplayHarness(tmp_path / "quote", fixture)
        try:
            runtime, plugin = await harness.start(
                enable_napcat=True,
                qq_quote_enabled=True,
                multi_segment_delivery_enabled=True,
                casual_bubble_split_enabled=True,
            )
            db = runtime.repository.connection

            # 1. Single speaker quiet OneBot group -> skipped_not_needed (no native quote)
            harness.http.push_text("好呀，我现在去看看记录。")
            await plugin.ingress_event(
                make_onebot_event(
                    "q-single-1",
                    harness.event_sends,
                    client=harness.onebot_client,
                    actor="alice",
                    sender_name="小爱",
                    text="帮忙看一下记录",
                    directed=True,
                    clock=harness.clock,
                )
            )
            await harness.drain()
            r1 = await runtime.send_next()
            assert r1["state"] == "submitted"
            assert "payload" not in harness.event_sends[-1]
            assert (
                db.execute(
                    "SELECT quote_state FROM yy_speech_expression WHERE speech_id=?",
                    (r1["id"],),
                ).fetchone()[0]
                == "skipped_not_needed"
            )

            # 2. Second speaker on same topic (Two people same topic!) -> OneBot native quote on seg 0 ONLY!
            harness.clock.advance(5_000, runtime)
            harness.http.push_text(
                "我查到那张票已经退成功了。另一笔订单也顺手核对好放在清单里了！"
            )
            await plugin.ingress_event(
                make_onebot_event(
                    "q-bob-1",
                    harness.event_sends,
                    client=harness.onebot_client,
                    actor="bob",
                    sender_name="阿哲",
                    text="那我的那笔退成功了吗",
                    directed=True,
                    clock=harness.clock,
                )
            )
            await harness.drain()
            r2_s0 = await runtime.send_next()
            r2_s1 = await runtime.send_next()
            assert r2_s0["state"] == "submitted" and r2_s1["state"] == "submitted"
            assert harness.event_sends[-2]["payload"]["quote_id"] == "q-bob-1"
            assert "payload" not in harness.event_sends[-1]
            assert (
                db.execute(
                    "SELECT quote_state FROM yy_speech_expression WHERE speech_id=?",
                    (r2_s0["id"],),
                ).fetchone()[0]
                == "quoted"
            )

            # 3. Same two-person scenario on Official QQ (native_quote=False) -> graceful addressee fallback
            harness.http.push_text("好呀，看看哪家店近一点。")
            await plugin.ingress_event(
                make_official_event(
                    "q-off-1",
                    harness.event_sends,
                    client=harness.official_client,
                    actor="u-one",
                    text="周末我们去哪儿吃",
                    directed=True,
                    clock=harness.clock,
                )
            )
            await harness.drain()
            await runtime.send_next()
            harness.http.push_text("我觉得周六中午去吃火锅挺好！")
            await plugin.ingress_event(
                make_official_event(
                    "q-off-2",
                    harness.event_sends,
                    client=harness.official_client,
                    actor="u-two",
                    text="火锅还是烧烤好点",
                    directed=True,
                    clock=harness.clock,
                )
            )
            await harness.drain()
            r_off = await runtime.send_next()
            assert r_off["state"] == "submitted"
            assert "u-two，" in harness.event_sends[-1]["text"]
            assert (
                db.execute(
                    "SELECT quote_state FROM yy_speech_expression WHERE speech_id=?",
                    (r_off["id"],),
                ).fetchone()[0]
                == "fallback_no_capability"
            )

            # 4. Invalidated quote anchor right before send -> omits invalid quote_id & falls back safely
            runtime.event_registry.is_quote_valid = lambda scope, qid: qid != "q-bob-stale"
            harness.http.push_text("刚刚那个链接我已经重查过啦。")
            await plugin.ingress_event(
                make_onebot_event(
                    "q-bob-stale",
                    harness.event_sends,
                    client=harness.onebot_client,
                    actor="bob",
                    sender_name="阿哲",
                    text="再看一眼那个链接",
                    directed=True,
                    clock=harness.clock,
                )
            )
            await harness.drain()
            r_stale = await runtime.send_next()
            assert r_stale["state"] == "submitted"
            assert "payload" not in harness.event_sends[-1]
            assert harness.event_sends[-1]["text"].startswith("阿哲，")
            assert (
                db.execute(
                    "SELECT quote_state FROM yy_speech_expression WHERE speech_id=?",
                    (r_stale["id"],),
                ).fetchone()[0]
                == "fallback_anchor_invalid"
            )

            # 5. Native MessageChain builder compatibility check (production chain_factory path)
            from astrbot.core.message.components import File, Image, Plain, Record, Reply
            chain = runtime.transport._native_expression_chain(
                "测试正文",
                quote_id="q-100",
                emoji={"asset_name": "builtin://emoji/smile.png"},
                voice={"data": b"RIFF\x24\x00\x00\x00WAVEfmt ", "format": "wav", "mode": "voice_with_text"},
                file_attachment={"file_name": "draft.txt", "uploaded_ref": "file://draft"},
            )
            types = [type(item) for item in chain.chain]
            assert types == [Reply, Record, Plain, Image, File]
            assert chain.chain[0].id == "q-100"
            assert chain.chain[1].file.startswith("base64://")
        finally:
            await harness.close()

    asyncio.run(run())


def test_casual_dual_bubble_protection_and_nonblocking_typing_delay(tmp_path):
    # Pure splitter protection checks (brackets, code blocks, URLs, long_answer, reminders, works)
    segs_bracket, mode_bracket = split_casual_bubbles(
        "今天风不大（不过晚上出门记得带外套，不然会有点凉）。我们等会儿就出发！",
        scene_key="group",
    )
    assert mode_bracket == "casual_dual"
    assert len(segs_bracket) == 2
    assert "（不过晚上出门记得带外套，不然会有点凉）" in segs_bracket[0]

    segs_code, mode_code = split_casual_bubbles(
        "可以这样写！\n```python\nprint('hello')\nprint('world')\n```\n试一下看行不行。",
        scene_key="group",
    )
    assert mode_code == "single" and len(segs_code) == 1

    segs_url, mode_url = split_casual_bubbles(
        "我把地址发这里了！你可以点 https://example.com/docs/page1 查看说明。",
        scene_key="group",
    )
    assert mode_url == "single" and len(segs_url) == 1

    segs_long, mode_long = split_casual_bubbles(
        "第一步先把配置打开。第二步再重启看日志效果就好！",
        scene_key="long_answer",
    )
    assert mode_long == "single" and len(segs_long) == 1

    async def run():
        fixture = load_fixture()
        harness = ReplayHarness(tmp_path / "typing", fixture)
        try:
            runtime, plugin = await harness.start(
                m5_enabled=True,
                multi_segment_delivery_enabled=True,
                casual_bubble_split_enabled=True,
                typing_simulation_enabled=True,
                typing_delay_max_ms=1200,
            )

            # Casual 2-bubble message with non-blocking typing delay
            harness.http.push_text(
                "今天天气还真挺舒服的呢。我刚散完步回来正在泡热茶呢！"
            )
            await plugin.ingress_event(
                make_official_event(
                    "t-casual-1",
                    harness.event_sends,
                    client=harness.official_client,
                    text="今天天气真不错呀",
                    directed=True,
                    clock=harness.clock,
                )
            )
            await harness.drain()
            s0 = await runtime.send_next()
            assert s0["state"] == "submitted"
            assert harness.event_sends[-1]["text"] == "今天天气还真挺舒服的呢。"

            # Segment 1 is delayed in outbox.next_run_at; send_next() won't emit it prematurely
            assert await runtime.send_next() is None

            # New urgent directed message arrives while seg 1 is sleeping -> MUST run & send immediately!
            harness.http.push_text("收到，马上帮你看！")
            await plugin.ingress_event(
                make_official_event(
                    "t-urgent-2",
                    harness.event_sends,
                    client=harness.official_client,
                    text="先回答我这个",
                    actor="other-user",
                    directed=True,
                    clock=harness.clock,
                )
            )
            await harness.drain()
            urgent_res = await runtime.send_next()
            assert urgent_res["id"] != s0["id"]
            assert urgent_res["state"] == "submitted"
            assert harness.event_sends[-1]["message_id"] == "t-urgent-2"
            assert harness.event_sends[-1]["text"] == "收到，马上帮你看！"

            # Now advance clock past typing delay -> delayed segment 1 sends cleanly!
            harness.clock.advance(2000, runtime)
            s1 = await runtime.send_next()
            assert s1["id"] == s0["id"] and s1["state"] == "submitted"
            assert harness.event_sends[-1]["message_id"] == "t-casual-1"
            assert harness.event_sends[-1]["text"] == "我刚散完步回来正在泡热茶呢！"

            # Explicit tutorial/long_answer stays single unsplit bubble
            harness.http.push_text("首先打开设置。接着填入环境变量，最后再验证端口。这样就完成了。")
            await plugin.ingress_event(
                make_official_event(
                    "t-long-answer",
                    harness.event_sends,
                    client=harness.official_client,
                    text="请详细说明怎么配置环境变量",
                    directed=True,
                    clock=harness.clock,
                )
            )
            await harness.drain()
            long_res = await runtime.send_next()
            assert long_res["total_segments"] == 1
        finally:
            await harness.close()

    asyncio.run(run())


def test_partial_delivery_uncertain_seg0_expiry_and_mid_revocation(tmp_path):
    async def run():
        fixture = load_fixture()
        harness = ReplayHarness(tmp_path / "partial", fixture)
        try:
            runtime, plugin = await harness.start(
                multi_segment_delivery_enabled=True,
                casual_bubble_split_enabled=True,
            )
            db = runtime.repository.connection

            # 1. Seg 0 unknown receipt (uncertain) -> Seg 1 NEVER sent, Seg 0 NEVER resent
            harness.http.push_text("第一句话先放到前面来。第二句话绝对不该发出去！")
            await plugin.ingress_event(
                make_official_event(
                    "p-uncertain-ev",
                    harness.event_sends,
                    client=harness.official_client,
                    text="聊聊周末安排吧",
                    directed=True,
                    fail=True,
                    clock=harness.clock,
                )
            )
            await harness.drain()
            res_u = await runtime.send_next()
            assert res_u["state"] == "uncertain"
            assert await runtime.send_next() is None
            assert len(harness.event_sends) == 1
            assert not runtime.release_speeches
            assert (
                "official/app-123/group/group-456",
                "p-uncertain-ev",
            ) not in runtime.event_registry.events

            # 2. Seg 0 submitted, then later segment expires (expires_at <= now) -> speech uncertain, seg 1 dead
            harness.http.push_text("今天先发第一条消息给你看呀。第二条消息等会儿超时就停住！")
            await plugin.ingress_event(
                make_official_event(
                    "p-expire-ev",
                    harness.event_sends,
                    client=harness.official_client,
                    text="再聊聊最近的新书",
                    directed=True,
                    clock=harness.clock,
                )
            )
            await harness.drain()
            res_exp0 = await runtime.send_next()
            assert res_exp0["state"] == "submitted"
            assert res_exp0["total_segments"] == 2
            sends_before_exp = len(harness.event_sends)
            harness.clock.advance(120_000, runtime)
            assert await runtime.send_next() is None
            assert len(harness.event_sends) == sends_before_exp
            assert (
                db.execute(
                    "SELECT state FROM yy_speeches WHERE id=?", (res_exp0["id"],)
                ).fetchone()[0]
                == "uncertain"
            )
            assert (
                db.execute(
                    "SELECT state FROM yy_outbox WHERE payload_ref=? AND segment_no=1",
                    (res_exp0["id"],),
                ).fetchone()[0]
                == "dead"
            )
            assert not runtime.release_speeches

            # 3. Seg 0 submitted, then source evidence tombstoned BEFORE seg 1 sends -> speech uncertain, outbox dead, seg 1 never sent
            harness.http.push_text("前一半我已经先写出来啦。后一半要是撤权了就该停住！")
            await plugin.ingress_event(
                make_official_event(
                    "p-revoke-ev",
                    harness.event_sends,
                    client=harness.official_client,
                    text="看看这段描述",
                    directed=True,
                    clock=harness.clock,
                )
            )
            await harness.drain()
            res_rev0 = await runtime.send_next()
            assert res_rev0["state"] == "submitted"
            ev_rev = db.execute(
                "SELECT id, scope, revision FROM yy_evidence WHERE external_id='p-revoke-ev'"
            ).fetchone()
            await runtime.evidence.tombstone(
                command_id="b4-revoke-mid",
                scope=ev_rev["scope"],
                evidence_id=ev_rev["id"],
                expected_revision=ev_rev["revision"],
            )
            sends_before_rev = len(harness.event_sends)
            assert await runtime.send_next() is None
            assert len(harness.event_sends) == sends_before_rev
            assert (
                db.execute(
                    "SELECT state FROM yy_speeches WHERE id=?", (res_rev0["id"],)
                ).fetchone()[0]
                == "uncertain"
            )
            assert (
                db.execute(
                    "SELECT state FROM yy_outbox WHERE payload_ref=? AND segment_no=1",
                    (res_rev0["id"],),
                ).fetchone()[0]
                == "dead"
            )
            assert not runtime.release_speeches
            assert (
                "official/app-123/group/group-456",
                "p-revoke-ev",
            ) not in runtime.event_registry.events

            # 4. Mid-delivery scope channel revocation (seg 0 submitted -> revoke_m3x_scope -> seg 1 outbox dead / segment failed / speech uncertain)
            harness.http.push_text("触发撤权的第一句话先发出。第二句话因为通道撤销应该拦下来！")
            await plugin.ingress_event(
                make_official_event(
                    "p-scope-revoke",
                    harness.event_sends,
                    client=harness.official_client,
                    text="试试通道撤权",
                    directed=True,
                    clock=harness.clock,
                )
            )
            await harness.drain()
            res_sr0 = await runtime.send_next()
            assert res_sr0["state"] == "submitted"
            sends_before_sr = len(harness.event_sends)
            cur_rev = db.execute(
                "SELECT binding_revision FROM yy_m3x_scopes WHERE scope=?",
                ("official/app-123/group/group-456",),
            ).fetchone()[0]
            runtime.revoke_m3x_scope(
                scope="official/app-123/group/group-456",
                expected_revision=cur_rev,
            )
            assert await runtime.send_next() is None
            assert len(harness.event_sends) == sends_before_sr
            assert (
                db.execute(
                    "SELECT state FROM yy_speeches WHERE id=?", (res_sr0["id"],)
                ).fetchone()[0]
                == "uncertain"
            )
            assert (
                db.execute(
                    "SELECT state FROM yy_outbox WHERE payload_ref=? AND segment_no=1",
                    (res_sr0["id"],),
                ).fetchone()[0]
                == "dead"
            )
            assert [
                r[0]
                for r in db.execute(
                    "SELECT state FROM yy_speech_segments WHERE speech_id=? ORDER BY segment_no",
                    (res_sr0["id"],),
                ).fetchall()
            ] == ["submitted", "failed"]
            assert not runtime.release_speeches
            assert (
                "official/app-123/group/group-456",
                "p-scope-revoke",
            ) not in runtime.event_registry.events
        finally:
            await harness.close()

    asyncio.run(run())


def test_curated_emoji_voice_fallbacks_activity_view_and_rollback(tmp_path):
    async def run():
        fixture = load_fixture()
        harness = ReplayHarness(tmp_path / "media", fixture)
        try:
            runtime, plugin = await harness.start(
                enable_napcat=True,
                multi_segment_delivery_enabled=True,
                qq_emoji_enabled=True,
                qq_emoji_allowed_scopes=("official/app-123/group/group-456",),
                qq_voice_enabled=True,
            )
            db = runtime.repository.connection

            # 1. Consented scope curated emoji attaches cleanly; non-consented OneBot scope does NOT
            harness.http.push_text("好呀，没问题！")
            await plugin.ingress_event(
                make_official_event(
                    "m-emoji-ok",
                    harness.event_sends,
                    client=harness.official_client,
                    text="周末见面好不好",
                    directed=True,
                    clock=harness.clock,
                )
            )
            await harness.drain()
            em_ok = await runtime.send_next()
            assert em_ok["state"] == "submitted"
            assert harness.event_sends[-1]["payload"]["emoji"]["id"] == "nod"

            harness.http.push_text("好呀，没问题！")
            await plugin.ingress_event(
                make_onebot_event(
                    "m-emoji-denied",
                    harness.event_sends,
                    client=harness.onebot_client,
                    text="周末见面好不好",
                    directed=True,
                    clock=harness.clock,
                )
            )
            await harness.drain()
            em_denied = await runtime.send_next()
            assert em_denied["state"] == "submitted"
            assert "payload" not in harness.event_sends[-1]
            assert (
                db.execute(
                    "SELECT media_state FROM yy_speech_expression WHERE speech_id=?",
                    (em_denied["id"],),
                ).fetchone()[0]
                == "none"
            )

            # 2. Emoji asset unavailable between enqueue and send -> safe fallback to plain text
            harness.http.push_text("太好了，超级开心！")
            await plugin.ingress_event(
                make_official_event(
                    "m-emoji-missing",
                    harness.event_sends,
                    client=harness.official_client,
                    text="发个表情",
                    directed=True,
                    clock=harness.clock,
                )
            )
            await harness.drain()
            runtime.transport.emoji_catalog = {}
            em_miss = await runtime.send_next()
            assert em_miss["state"] == "submitted"
            assert harness.event_sends[-1]["text"] == "太好了，超级开心！"
            assert "payload" not in harness.event_sends[-1]
            assert (
                db.execute(
                    "SELECT media_state, media_fallback_reason FROM yy_speech_expression WHERE speech_id=?",
                    (em_miss["id"],),
                ).fetchone()[:]
                == ("fallback_text", "EMOJI_ASSET_UNAVAILABLE")
            )

            # 3. Voice capability unavailable -> pre-submit safe text fallback
            harness.http.push_text("这是我想跟你说的一段话。")
            await plugin.ingress_event(
                make_official_event(
                    "m-voice-nocap",
                    harness.event_sends,
                    client=harness.official_client,
                    text="用语音念给我听这段话",
                    directed=True,
                    clock=harness.clock,
                )
            )
            await harness.drain()
            v_nocap = await runtime.send_next()
            assert v_nocap["state"] == "submitted"
            assert "payload" not in harness.event_sends[-1]
            assert (
                db.execute(
                    "SELECT media_state, media_fallback_reason FROM yy_speech_expression WHERE speech_id=?",
                    (v_nocap["id"],),
                ).fetchone()[:]
                == ("fallback_text", "VOICE_CAPABILITY_UNAVAILABLE")
            )

            # 4. Enable voice capability & synthesizer -> sends Record cleanly
            harness.official_platform.yy_capabilities = {"voice_record": True}
            runtime.transport.voice_synthesizer = lambda txt: {
                "data": b"RIFFdemo-wav",
                "format": "wav",
            }
            harness.http.push_text("晚风很轻，星星在天上眨眼睛。")
            await plugin.ingress_event(
                make_official_event(
                    "m-voice-ok",
                    harness.event_sends,
                    client=harness.official_client,
                    text="发一条语音念给我听",
                    directed=True,
                    clock=harness.clock,
                )
            )
            await harness.drain()
            v_ok = await runtime.send_next()
            assert v_ok["state"] == "submitted"
            assert harness.event_sends[-1]["payload"]["voice"]["format"] == "wav"
            assert (
                db.execute(
                    "SELECT delivery_mode, media_state FROM yy_speech_expression WHERE speech_id=?",
                    (v_ok["id"],),
                ).fetchone()[:]
                == ("voice_only", "submitted")
            )

            # 5. Voice post-submit timeout -> uncertain, NEVER sends duplicate text!
            sends_before_timeout = len(harness.event_sends)
            harness.http.push_text("这条语音如果发送时超时。")
            await plugin.ingress_event(
                make_official_event(
                    "m-voice-timeout",
                    harness.event_sends,
                    client=harness.official_client,
                    text="用语音说一下这句",
                    directed=True,
                    fail=True,
                    clock=harness.clock,
                )
            )
            await harness.drain()
            v_to = await runtime.send_next()
            assert v_to["state"] == "uncertain"
            assert len(harness.event_sends) == sends_before_timeout + 1
            assert (
                db.execute(
                    "SELECT media_state FROM yy_speech_expression WHERE speech_id=?",
                    (v_to["id"],),
                ).fetchone()[0]
                == "uncertain"
            )

            # 6. Pre-submit synthesizer error -> safe text fallback
            runtime.transport.voice_synthesizer = lambda txt: (_ for _ in ()).throw(
                RuntimeError("tts down")
            )
            harness.http.push_text("合成失败时用文字告诉你。")
            await plugin.ingress_event(
                make_official_event(
                    "m-voice-synthfail",
                    harness.event_sends,
                    client=harness.official_client,
                    text="发一条语音回复",
                    directed=True,
                    clock=harness.clock,
                )
            )
            await harness.drain()
            v_sf = await runtime.send_next()
            assert v_sf["state"] == "submitted"
            assert "payload" not in harness.event_sends[-1]
            assert (
                db.execute(
                    "SELECT media_state, media_fallback_reason FROM yy_speech_expression WHERE speech_id=?",
                    (v_sf["id"],),
                ).fetchone()[:]
                == ("fallback_text", "VOICE_SYNTHESIS_FAILED")
            )

            # 7. ActivityView read-only check + non-mutation of turn_summary
            changes_before = db.total_changes
            act = read_activity(runtime)
            diag = read_turn_diagnostics(runtime, limit=None)
            assert db.total_changes == changes_before
            assert act["turn_summary"] == diag["summary"]
            assert act["qq_expression"]["voice_enabled"] is True
            assert act["qq_expression"]["counts"]["voice_submitted"] == 1
            assert act["qq_expression"]["counts"]["emoji_submitted"] == 1
            assert act["qq_expression"]["counts"]["media_fallback_text"] == 3
        finally:
            await harness.close()

        # 8. Rollback check: all Batch 4 switches OFF rejects >4096 plain reply again
        rb = ReplayHarness(tmp_path / "rollback", fixture)
        try:
            _, rb_plugin = await rb.start()
            rb.http.push_text("回" * 4500)
            await rb_plugin.ingress_event(
                make_official_event(
                    "rb-1",
                    rb.event_sends,
                    client=rb.official_client,
                    text="回退测试",
                    directed=True,
                    clock=rb.clock,
                )
            )
            errs = await rb.drain(catch_store_error=True)
            assert errs == ["MVP0_RESPONSE_TOO_LARGE"]
        finally:
            await rb.close()

    asyncio.run(run())
