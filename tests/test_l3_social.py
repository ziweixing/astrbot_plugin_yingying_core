"""L3 result sharing through the same proactive conversation and delivery chain."""

import asyncio
import json

import pytest

from astrbot_plugin_yingying_core.activity_view import read_activity
from astrbot_plugin_yingying_core.assembly_plugin import assemble_plugin_mvp0
from test_f2_memory_tool import scripted_http
from test_f3_native_kb import configured
from test_l1_l2_life import add_candidate, decision
from test_lifecycle import plugin_class
from test_m3x_qq_native import drain
from test_m4_runtime import ordinary


def social_decision(speak, text="", action=None):
    return {
        "role": "assistant",
        "content": json.dumps(
            {
                "speak": speak,
                "text": text,
                "desire": None,
                "share_action": action,
                "share_next_at": None,
            },
            ensure_ascii=False,
        ),
    }


async def setup(tmp_path, monkeypatch):
    runtime, plugin, manager, path = await configured(
        tmp_path, monkeypatch, memory=True
    )
    context = plugin.context
    await plugin.terminate()
    profile = json.loads(path.read_text(encoding="utf-8"))
    profile.update(m4_enabled=True, m4_groups=["group-456"])
    path.write_text(json.dumps(profile), encoding="utf-8")
    sent = []

    async def send_message(session, text):
        sent.append((session, text))
        return True

    context.send_message = send_message
    runtime, binding, deletions, probe = assemble_plugin_mvp0(context, path)
    runtime.transport.chain_factory = lambda text: text
    runtime.transport.session_factory = lambda scope: (
        scope.platform_instance,
        scope.conversation_id,
    )
    plugin = plugin_class()(context, {"enabled": True})
    plugin.bind_runtime(
        runtime, binding, deletion_manifest=deletions, legacy_writer_probe=probe
    )
    await plugin.initialize()
    runtime.background.cancel()
    await asyncio.gather(runtime.background, return_exceptions=True)
    runtime.maintenance_limit = 0
    return runtime, plugin, manager, sent


@pytest.mark.parametrize("first_action", ["retain", "later"])
def test_result_can_be_retained_or_shared_later_with_continuation(
    tmp_path, monkeypatch, first_action
):
    async def run():
        runtime, plugin, manager, sent = await setup(tmp_path, monkeypatch)
        source, _ = await add_candidate(runtime, plugin)
        replies = [
            {"role": "assistant", "content": "我也好奇。"},
            decision("ready", "雁门关"),
            social_decision(False, action=first_action),
        ]
        if first_action == "later":
            replies += [
                social_decision(True, "我查到雁门关是一处关隘。", "share"),
                social_decision(True, "我觉得这个地方很有意思。"),
            ]
        calls = scripted_http(monkeypatch, replies)
        assert await runtime.run_next()
        assert (await runtime.send_next())["state"] == "submitted"
        assert runtime.life.consume_candidate() and await runtime.life.run_next()
        assert await runtime.life.run_next() and len(manager.calls) == 1
        await drain(runtime)
        assert runtime.social.schedule()
        assert await runtime.run_next()
        row = runtime.repository.connection.execute(
            "SELECT * FROM yy_task_candidates"
        ).fetchone()
        assert row["social_state"] == (
            "retained" if first_action == "retain" else "later"
        )
        assert len(calls) == 3 and not sent and not runtime.social.schedule()
        activity = read_activity(runtime)
        interest = activity["interests"][0]
        task = activity["tasks"][0]
        assert interest["source"]["id"] == source["id"]
        assert task["origin"] == "desire" and task["interest_id"] == interest["id"]
        assert task["result_id"] == row["evidence_id"]
        assert task["share_state"] == row["social_state"] and task["delivery_state"] is None
        assert "chunk-7" in json.dumps(calls[2]["messages"], ensure_ascii=False)
        if first_action == "later":
            await plugin.ingress_event(ordinary("new-occasion", [], "想聊聊刚才的故事"))
            await drain(runtime)
            assert (
                runtime.repository.connection.execute(
                    "SELECT social_state FROM yy_task_candidates"
                ).fetchone()[0]
                == "offered"
            )
            assert (await runtime.send_next())["state"] == "submitted"
            assert len(sent) == 1 and "雁门关" in sent[0][1]
            task = read_activity(runtime)["tasks"][0]
            assert task["share_state"] == "offered" and task["delivery_state"] == "submitted"
            assert not runtime.social.schedule()
            follow = ordinary("follow", [], "为什么呢")
            follow.get_sender_id = lambda: "other-user"
            await plugin.ingress_event(follow)
            await drain(runtime)
            assert (await runtime.send_next())["state"] == "submitted"
            assert len(sent) == 2 and len(calls) == 5
            assert "我查到雁门关是一处关隘" in json.dumps(
                calls[4]["messages"], ensure_ascii=False
            )
            assert not runtime.social.schedule()
            context = plugin.context
            await plugin.terminate()
            runtime, binding, deletions, probe = assemble_plugin_mvp0(
                context, tmp_path / "profile.json"
            )
            plugin = plugin_class()(context, {"enabled": True})
            plugin.bind_runtime(
                runtime, binding, deletion_manifest=deletions, legacy_writer_probe=probe
            )
            await plugin.initialize()
            runtime.background.cancel()
            await asyncio.gather(runtime.background, return_exceptions=True)
            assert not runtime.social.schedule()
            assert (
                runtime.repository.connection.execute(
                    "SELECT count(*) FROM yy_task_candidates"
                ).fetchone()[0]
                == 1
            )
        await plugin.terminate()

    asyncio.run(run())


def test_deleted_root_invalidates_queued_share(tmp_path, monkeypatch):
    async def run():
        runtime, plugin, manager, sent = await setup(tmp_path, monkeypatch)
        source, _ = await add_candidate(runtime, plugin)
        calls = scripted_http(
            monkeypatch,
            [
                {"role": "assistant", "content": "我也好奇。"},
                decision("ready", "雁门关"),
                social_decision(True, "我查到了雁门关的资料。", "share"),
            ],
        )
        assert (
            await runtime.run_next()
            and (await runtime.send_next())["state"] == "submitted"
        )
        assert runtime.life.consume_candidate() and await runtime.life.run_next()
        assert await runtime.life.run_next()
        await drain(runtime)
        assert runtime.social.schedule() and await runtime.run_next()
        speech = runtime.repository.connection.execute(
            "SELECT * FROM yy_speeches WHERE purpose='proactive'"
        ).fetchone()
        candidate = runtime.repository.connection.execute(
            "SELECT * FROM yy_task_candidates"
        ).fetchone()
        assert candidate["evidence_id"] in speech["source_refs_json"]
        await runtime.evidence.tombstone(
            command_id="delete-social-root",
            scope=source["scope"],
            evidence_id=source["id"],
            expected_revision=source["revision"],
        )
        assert await runtime.send_next() is None and not sent
        assert not runtime.social.schedule() and len(calls) == 3
        await plugin.terminate()

    asyncio.run(run())


def test_background_offers_result_after_review_without_a_new_message(
    tmp_path, monkeypatch
):
    async def run():
        runtime, plugin, _, sent = await setup(tmp_path, monkeypatch)
        await add_candidate(runtime, plugin)
        calls = scripted_http(
            monkeypatch,
            [
                {"role": "assistant", "content": "我也好奇。"},
                decision("ready", "雁门关"),
                decision("satisfied"),
                social_decision(True, "我读到雁门关是一处关隘。", "share"),
                social_decision(True, "那段记载挺有意思。"),
            ],
        )
        assert (
            await runtime.run_next()
            and (await runtime.send_next())["state"] == "submitted"
        )
        assert runtime.life.consume_candidate() and await runtime.life.run_next()
        assert await runtime.life.run_next()
        runtime.background = asyncio.create_task(runtime._pump())
        for _ in range(300):
            if sent:
                break
            await asyncio.sleep(0.01)
        assert len(calls) == 4 and len(sent) == 1
        assert (
            runtime.repository.connection.execute(
                "SELECT social_state FROM yy_task_candidates"
            ).fetchone()[0]
            == "offered"
        )
        runtime.background.cancel()
        await asyncio.gather(runtime.background, return_exceptions=True)
        follow = ordinary("background-follow", [], "你怎么想的")
        follow.get_sender_id = lambda: "other-user"
        await plugin.ingress_event(follow)
        await drain(runtime)
        assert (await runtime.send_next())["state"] == "submitted"
        messages = calls[4]["messages"]
        assert any(
            message["role"] == "assistant" and "我读到雁门关" in message["content"]
            for message in messages
        )
        await plugin.terminate()

    asyncio.run(run())


def test_new_conversation_invalidates_queued_share_and_keeps_candidate(
    tmp_path, monkeypatch
):
    from test_m3x_qq_native import event

    async def run():
        runtime, plugin, _, sent = await setup(tmp_path, monkeypatch)
        await add_candidate(runtime, plugin)
        scripted_http(
            monkeypatch,
            [
                {"role": "assistant", "content": "我也好奇。"},
                decision("ready", "雁门关"),
                social_decision(True, "我读到雁门关是一处关隘。", "share"),
                {"role": "assistant", "content": "我在听。"},
            ],
        )
        assert (
            await runtime.run_next()
            and (await runtime.send_next())["state"] == "submitted"
        )
        assert runtime.life.consume_candidate() and await runtime.life.run_next()
        assert await runtime.life.run_next()
        await drain(runtime)
        assert runtime.social.schedule() and await runtime.run_next()
        await plugin.ingress_event(event("interrupt", []))
        assert await runtime.run_next()
        await runtime.send_next()
        await runtime.send_next()
        row = runtime.repository.connection.execute(
            "SELECT state FROM yy_speeches WHERE purpose='proactive'"
        ).fetchone()
        assert row[0] == "stale" and not sent
        runtime.social._reconcile()
        assert (
            runtime.repository.connection.execute(
                "SELECT social_state FROM yy_task_candidates"
            ).fetchone()[0]
            == "later"
        )
        await plugin.terminate()

    asyncio.run(run())


def test_later_with_time_can_reconsider_without_new_message(tmp_path, monkeypatch):
    async def run():
        runtime, plugin, _, sent = await setup(tmp_path, monkeypatch)
        await add_candidate(runtime, plugin)
        now = runtime.clock()
        later = social_decision(False, action="later")
        content = json.loads(later["content"])
        content["share_next_at"] = now + 10000
        later["content"] = json.dumps(content)
        calls = scripted_http(
            monkeypatch,
            [
                {"role": "assistant", "content": "我也好奇。"},
                decision("ready", "雁门关"),
                later,
                social_decision(True, "我读到雁门关是一处关隘。", "share"),
            ],
        )
        assert (
            await runtime.run_next()
            and (await runtime.send_next())["state"] == "submitted"
        )
        assert runtime.life.consume_candidate() and await runtime.life.run_next()
        assert await runtime.life.run_next()
        await drain(runtime)
        assert runtime.social.schedule() and await runtime.run_next()
        assert not runtime.social.schedule()
        clock = [now + 10000]
        monkeypatch.setattr(runtime, "clock", lambda: clock[0])
        monkeypatch.setattr(runtime.scheduler, "clock", lambda: clock[0])
        assert runtime.social.schedule() and await runtime.run_next()
        assert (await runtime.send_next())["state"] == "submitted"
        assert len(calls) == 4 and len(sent) == 1 and not runtime.social.schedule()
        await plugin.terminate()

    asyncio.run(run())
