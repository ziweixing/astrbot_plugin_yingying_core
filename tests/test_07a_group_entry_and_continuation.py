"""Tests for 07 Batch A: unified direct-address entry, vocative gating, and relaxed continuation."""

from __future__ import annotations

import asyncio
import json
from pathlib import Path
from types import SimpleNamespace

from astrbot_plugin_yingying_core.contracts import Actor, ScopeKey
from astrbot_plugin_yingying_core.group_observation import (
    classify_group_direct_address,
    evaluate_inferred_continuation,
    is_direct_name_address,
    is_third_person_name_mention,
)
from astrbot_plugin_yingying_core.memory.evidence import Evidence
from test_m4_runtime import ordinary
from test_m3x_qq_native import FAKE_CLIENT, construct, drain, event, ready
from test_plugin_mvp0 import fake_http


def _group_msg_event(
    message_id: str,
    sends: list,
    *,
    group: str = "group-456",
    actor: str = "user-openid",
    text: str = "",
    components: list | None = None,
    directed: bool = False,
):
    Plain = type("Plain", (), {"text": text})
    base = event(message_id, sends, group=group)
    chain = list(components) if components is not None else [Plain()]
    base.get_sender_id = lambda: actor
    base.get_messages = lambda: list(chain)
    base.get_message_str = lambda: text
    base.is_at_or_wake_command = directed
    base.stopped_by_plugin = False
    base.stop_event = lambda: setattr(base, "stopped_by_plugin", True)
    return base


def test_direct_vocative_vs_third_person_and_safety_boundaries(tmp_path: Path, monkeypatch):
    async def run():
        runtime, binding, deletions, probe, _ = construct(
            tmp_path,
            monkeypatch,
            groups=("group-456", "group-quiet"),
            m4_groups=("group-456",),
            unlimited=True,
        )
        await ready(runtime, binding, deletions)
        sends: list = []

        async def send_message(session, text):
            sends.append((session, text))
            return True

        binding.context.send_message = send_message
        runtime.transport.session_factory = lambda s: (s.platform_instance, s.conversation_id)
        from test_lifecycle import plugin_class

        plugin = plugin_class()(None, {"enabled": True})
        plugin.bind_runtime(runtime, binding, deletion_manifest=deletions, legacy_writer_probe=probe)
        conn = runtime.repository.connection
        scope_proactive = "official/app-123/group/group-456"
        scope_quiet = "official/app-123/group/group-quiet"

        # 1. Pure classifier checks
        for txt in (
            "盈盈，你怎么看？",
            "盈盈你怎么看",
            "喂盈盈帮我看下",
            "问下盈盈明天几点",
            "这个你怎么看，盈盈？",
            "小盈盈在吗",
            "我觉得这个可以，盈盈你怎么看？",
        ):
            assert is_direct_name_address(txt) is True, txt
            assert is_third_person_name_mention(txt) is False, txt

        for txt in (
            "刚才盈盈说得对",
            "盈盈昨天也说过这个",
            "我觉得盈盈说得有道理",
            "盈盈好像不太喜欢这个",
            "像盈盈一样",
            "所以你是盈盈",
        ):
            assert is_direct_name_address(txt) is False, txt
            assert is_third_person_name_mention(txt) is True, txt

        # 2. Vocative promotes ONLY in proactive-enabled group, NEVER in non-proactive group
        res_pro = classify_group_direct_address(
            conn,
            scope_proactive,
            text="盈盈，你怎么看？",
            reply_to=None,
            reply_to_self=False,
            actor_kind="member",
            actor_id="user-a",
            allows_proactive=True,
        )
        assert res_pro["directed"] is True and res_pro["entry_kind"] == "direct_name"

        res_quiet = classify_group_direct_address(
            conn,
            scope_quiet,
            text="盈盈，你怎么看？",
            reply_to=None,
            reply_to_self=False,
            actor_kind="member",
            actor_id="user-a",
            allows_proactive=False,
        )
        assert res_quiet["directed"] is False and res_quiet["entry_kind"] == "ordinary"

        # 3. @other member + name, bot self-echo, or reply to retracted target must NOT promote
        res_at_other = classify_group_direct_address(
            conn,
            scope_proactive,
            text="盈盈，你怎么看？",
            reply_to=None,
            reply_to_self=False,
            actor_kind="member",
            actor_id="user-a",
            allows_proactive=True,
            mentions_other_only=True,
        )
        assert res_at_other["directed"] is False

        res_echo = classify_group_direct_address(
            conn,
            scope_proactive,
            text="盈盈，你怎么看？",
            reply_to=None,
            reply_to_self=False,
            actor_kind="member",
            actor_id="app-123",
            allows_proactive=True,
        )
        assert res_echo["directed"] is False

        # 4. Real ingress check: vocative keeps original message chain (no fabricated At/Reply) and enters directed turn
        calls = fake_http(monkeypatch, response_content="我觉得可以按这个节奏试试。")
        Plain = type("Plain", (), {"text": "盈盈，你怎么看？"})
        plain_comp = Plain()
        voc_ev = _group_msg_event(
            "voc-1", sends, group="group-456", actor="user-a", text="盈盈，你怎么看？", components=[plain_comp], directed=False
        )
        await plugin.ingress_event(voc_ev)
        # Non-proactive group with vocative -> dropped cleanly
        quiet_ev = _group_msg_event(
            "voc-quiet", sends, group="group-quiet", actor="user-a", text="盈盈，你怎么看？", directed=False
        )
        await plugin.ingress_event(quiet_ev)
        await drain(runtime)
        assert len(calls) == 1
        assert [type(c).__name__ for c in voc_ev.get_messages()] == ["Plain"]
        ev_row = conn.execute(
            "SELECT r.directed, e.id FROM yy_evidence e JOIN yy_input_routes r ON r.evidence_id=e.id WHERE e.external_id='voc-1'"
        ).fetchone()
        assert ev_row["directed"] == 1
        assert runtime.turn_entry_kinds.get(ev_row["id"]) == "direct_name"
        assert conn.execute("SELECT 1 FROM yy_evidence WHERE external_id='voc-quiet'").fetchone() is None

        # Retracted target reply even with bot name must NOT promote
        dir_speech = await runtime.send_next()
        assert dir_speech["state"] == "submitted"
        voc_ev_row = conn.execute("SELECT id, revision FROM yy_evidence WHERE external_id='voc-1'").fetchone()
        await Evidence(runtime.repository, runtime.clock).tombstone_roots(
            command_id="ret-voc-1",
            scope=scope_proactive,
            roots=((voc_ev_row["id"], voc_ev_row["revision"]),),
        )
        with runtime.repository.transaction() as tx:
            tx.execute("UPDATE yy_speeches SET message_id='msg-voc-1' WHERE id=?", (dir_speech["id"],))
        ret_cls = classify_group_direct_address(
            conn,
            scope_proactive,
            text="盈盈，你刚才说的这个呢",
            reply_to="msg-voc-1",
            reply_to_self=True,
            actor_kind="member",
            actor_id="user-b",
            allows_proactive=True,
        )
        assert ret_cls["directed"] is False and ret_cls["reason"] == "TARGET_RETRACTED"
        await plugin.terminate()

    asyncio.run(run())


def test_relaxed_continuation_cross_speaker_first_reply_and_priority_order(
    tmp_path: Path, monkeypatch
):
    async def run():
        now = [1_765_000_000_000]
        runtime, binding, deletions, probe, _ = construct(
            tmp_path,
            monkeypatch,
            groups=("group-456",),
            m4_groups=("group-456",),
            unlimited=True,
        )
        for obj in (
            runtime, runtime.scheduler, runtime.payloads, runtime.ingress, runtime.evidence,
            runtime.delivery, runtime.delivery.attention, runtime.event_registry,
        ):
            if hasattr(obj, "clock"):
                obj.clock = lambda: now[0]
        runtime.gateway.clock = lambda: now[0]
        await ready(runtime, binding, deletions)
        sends: list = []

        async def send_message(session, text):
            sends.append((session, text))
            return True

        binding.context.send_message = send_message
        runtime.transport.session_factory = lambda s: (s.platform_instance, s.conversation_id)
        from test_lifecycle import plugin_class

        plugin = plugin_class()(None, {"enabled": True})
        plugin.bind_runtime(runtime, binding, deletion_manifest=deletions, legacy_writer_probe=probe)
        conn = runtime.repository.connection
        scope = "official/app-123/group/group-456"

        # 1. Yingying chimes in proactively on a group topic ("甲" = user-a; no prior direct round-trip!)
        fake_http(
            monkeypatch,
            response_content=json.dumps(
                {"speak": True, "text": "如果一直没回音，确实有点像被拉黑了。", "desire": None},
                ensure_ascii=False,
            ),
        )
        await plugin.ingress_event(
            _group_msg_event("m-alpha", sends, actor="user-a", text="昨晚发消息对方一直转圈感叹号", directed=False)
        )
        now[0] += 300
        await drain(runtime)
        assert (await runtime.send_next())["state"] == "submitted"

        # 2. Cross-speaker first reply beyond 5 minutes (> 300s) -> still enters priority=40 continuation!
        now[0] += 8 * 60_000
        calls_beta = fake_http(
            monkeypatch,
            response_content=json.dumps(
                {"speak": True, "text": "看感叹号和资料显示最准，十有八九是拉黑了。", "desire": None},
                ensure_ascii=False,
            ),
        )
        # First queue an unrelated ordinary message (priority=50) AND a third-person name mention / continuation (priority=40)
        runtime.release_profile = runtime.release_profile.model_copy(
            update={"m4_batch_enabled": True, "m4_batch_window_ms": 1500}
        )
        await plugin.ingress_event(
            _group_msg_event("m-noise", sends, actor="user-c", text="顺便问下今晚吃什么面条", directed=False)
        )
        now[0] += 50
        await plugin.ingress_event(
            _group_msg_event("m-beta", sends, actor="user-b", text="所以真拉黑了吗", directed=False)
        )
        # Verify m-beta promoted to priority=40 continuation while m-noise stays in ordinary batch (priority=50)
        beta_job = conn.execute(
            "SELECT j.priority, j.dedup_key, j.state FROM yy_jobs j JOIN yy_evidence e ON e.id=j.payload_ref WHERE e.external_id='m-beta'"
        ).fetchone()
        noise_batch = conn.execute(
            "SELECT j.priority, j.state FROM yy_jobs j JOIN yy_evidence e ON e.id=j.payload_ref WHERE e.external_id='m-noise'"
        ).fetchone()
        assert beta_job["priority"] == 40
        assert beta_job["dedup_key"].startswith("continuation:")
        assert beta_job["state"] == "pending"
        assert noise_batch["priority"] == 50
        assert noise_batch["state"] == "pending"

        # Later ordinary message arrives -> MUST NOT coalesce/cancel pending continuation job!
        now[0] += 50
        await plugin.ingress_event(
            _group_msg_event("m-noise-2", sends, actor="user-c", text="我想吃牛肉面", directed=False)
        )
        assert conn.execute(
            "SELECT state FROM yy_jobs WHERE dedup_key=?", (beta_job["dedup_key"],)
        ).fetchone()["state"] == "pending"

        # Run next proactive job -> continuation (priority=40) runs immediately BEFORE batch window, with Yingying's speech in context!
        assert await runtime.run_next(kinds=("proactive",)) is True
        assert len(calls_beta) == 1
        prompt_dump = json.dumps(calls_beta[0]["messages"], ensure_ascii=False)
        assert "如果一直没回音，确实有点像被拉黑了。" in prompt_dump
        assert (await runtime.send_next())["state"] == "submitted"

        # 3. Third-person name mention ("刚才盈盈说得对") stays non-directed and matches continuation cue
        now[0] += 20_000
        calls_mention = fake_http(
            monkeypatch,
            response_content=json.dumps({"speak": False, "text": "", "desire": None}),
        )
        await plugin.ingress_event(
            _group_msg_event("m-mention", sends, actor="user-d", text="刚才盈盈说得对", directed=False)
        )
        mention_row = conn.execute(
            "SELECT e.id, r.directed, j.priority, j.dedup_key "
            "FROM yy_evidence e JOIN yy_input_routes r ON r.evidence_id=e.id "
            "JOIN yy_jobs j ON j.payload_ref=e.id WHERE e.external_id='m-mention'"
        ).fetchone()
        assert mention_row["directed"] == 0
        assert mention_row["priority"] == 40
        assert mention_row["dedup_key"].startswith("continuation:")
        cont_detail = evaluate_inferred_continuation(
            conn, runtime.payloads, scope=scope, evidence_id=mention_row["id"], now_ms=now[0]
        )
        assert cont_detail["matched"] is True and cont_detail["reason"] == "CONTINUATION_NAME_MENTION"
        await plugin.terminate()

    asyncio.run(run())
