"""Exercise the published plugin with AstrBot-shaped events and fake I/O."""

import asyncio
import json
from contextlib import asynccontextmanager
from types import SimpleNamespace

import pytest

from astrbot_plugin_yingying_core.activity_view import read_activity
from astrbot_plugin_yingying_core.assembly_plugin import assemble_plugin_mvp0
from astrbot_plugin_yingying_core.people_view import apply_people_operation
from test_f1_accounts import CLIENT, onebot
from test_lifecycle import plugin_class
from test_m3x_qq_native import construct, drain, event
from test_plugin_mvp0 import fake_http

WECHAT_SCOPE = "wechat/wechat-bot/private/wx-person"
GROUP_SCOPE = "collab/lark-bot/group/lark-group"
SOURCE_SCOPE = "official/app-123/private/user-openid"


def host_event(message_id, sends, *, lark=False, group=False, text="你好"):
    instance, adapter, bot, sender = (
        ("collab", "lark", "lark-bot", "lark-person") if lark
        else ("wechat", "weixin_oc", "wechat", "wx-person")
    )
    kind = "GroupMessage" if group else "FriendMessage"

    async def send(value):
        sends.append((message_id, value))

    return SimpleNamespace(
        get_platform_id=lambda: instance,
        get_platform_name=lambda: adapter,
        get_self_id=lambda: bot,
        get_sender_id=lambda: sender,
        get_sender_name=lambda: "读者",
        get_group_id=lambda: "lark-group" if group else "",
        get_message_type=lambda: SimpleNamespace(name="GROUP_MESSAGE" if group else "FRIEND_MESSAGE"),
        get_message_str=lambda: text,
        get_messages=lambda: [type("Plain", (), {"text": text})()],
        message_obj=SimpleNamespace(message_id=message_id),
        unified_msg_origin=f"{instance}:{kind}:official-session-{sender}",
        is_stopped=lambda: False,
        stop_event=lambda: None,
        set_extra=lambda key, value: None,
        send=send,
    )


@asynccontextmanager
async def launched(tmp_path, monkeypatch):
    prepared, _, _, _, official = construct(tmp_path, monkeypatch, m4_groups=("group-456",))
    await prepared.close()
    path = tmp_path / "profile.json"
    profile = json.loads(path.read_text(encoding="utf-8"))
    profile["additional_qq_accounts"] = [{
        "platform_instance": "napcat", "self_account": "bot-2", "groups": ["group-456"],
    }]
    profile["channel_accounts"] = [
        {"platform_instance": "wechat", "adapter": "weixin_oc", "self_account": "wechat-bot", "allow_private": True},
        {"platform_instance": "collab", "adapter": "lark", "self_account": "lark-bot", "allow_private": True,
         "groups": ["lark-group"], "m4_groups": ["lark-group"], "active_send": True},
    ]
    path.write_text(json.dumps(profile), encoding="utf-8")
    napcat = type("AiocqhttpAdapter", (), {
        "__module__": "astrbot.core.platform.sources.aiocqhttp.aiocqhttp_platform_adapter",
        "get_client": lambda self: CLIENT,
        "meta": lambda self: SimpleNamespace(id="napcat"),
    })()
    platforms = {
        "official": official, "napcat": napcat,
        "wechat": SimpleNamespace(meta=lambda: SimpleNamespace(id="wechat", name="weixin_oc"), account_id="wechat-bot"),
        "collab": SimpleNamespace(meta=lambda: SimpleNamespace(id="collab", name="lark"), bot_open_id="lark-bot",
                                 send_by_session=lambda *args: None),
    }
    outgoing = []

    async def send_message(origin, body):
        outgoing.append((origin, body))
        return True

    context = SimpleNamespace(get_platform_inst=platforms.get, send_message=send_message)
    runtime, binding, deletions, probe = assemble_plugin_mvp0(context, path)
    runtime.transport.chain_factory = lambda value: value
    plugin = plugin_class()(context, {"enabled": True})
    plugin.bind_runtime(runtime, binding, deletion_manifest=deletions, legacy_writer_probe=probe)
    await plugin.initialize()
    assert runtime.state == "ready"
    runtime.background.cancel()
    await asyncio.gather(runtime.background, return_exceptions=True)
    try:
        yield plugin, runtime, outgoing
    finally:
        await plugin.terminate()


def test_standard_ingress_keeps_qq_wechat_and_lark_original_routes(tmp_path, monkeypatch):
    async def run():
        async with launched(tmp_path, monkeypatch) as (plugin, runtime, outgoing):
            fake_http(monkeypatch)
            sent = []
            for native in (event("same", sent), onebot("same", sent), host_event("wx", sent), host_event("fs", sent, lark=True)):
                await plugin.ingress_event(native)
                await drain(runtime)
                outcome = await runtime.send_next()
                expected_state = "uncertain" if isinstance(native, SimpleNamespace) else "submitted"
                assert outcome["state"] == expected_state, (type(native).__name__, sent, outcome)
            assert [key for key, _ in sent] == ["same", "same", "wx", "fs"]
            assert not outgoing
            conn = runtime.repository.connection
            scopes = {row[0] for row in conn.execute("SELECT scope FROM yy_evidence WHERE kind='message'")}
            assert scopes == {"official/app-123/group/group-456", "napcat/bot-2/group/group-456", WECHAT_SCOPE,
                              "collab/lark-bot/private/lark-person"}
            assert conn.execute("SELECT session_origin FROM yy_channel_sessions WHERE scope=?", (WECHAT_SCOPE,)).fetchone()[0] == (
                "wechat:FriendMessage:official-session-wx-person"
            )
            denied = host_event("identity-mismatch", sent)
            denied.get_self_id = lambda: "unverified"
            await plugin.ingress_event(denied)
            await plugin.ingress_event(host_event("wx", sent))
            await drain(runtime)
            assert await runtime.send_next() is None
            assert conn.execute("SELECT count(*) FROM yy_evidence WHERE kind='message'").fetchone()[0] == 4

    asyncio.run(run())


@pytest.mark.parametrize("recover_after_receipt", [False, True])
def test_definitely_unsent_reply_uses_verified_private_route_once(tmp_path, monkeypatch, recover_after_receipt):
    async def run():
        async with launched(tmp_path, monkeypatch) as (plugin, runtime, outgoing):
            sent = []
            # Register both accounts without running their initial model jobs.
            await plugin.ingress_event(event("initial", sent, private=True))
            await plugin.ingress_event(host_event("backup", sent, lark=True))
            conn = runtime.repository.connection
            verification = {"verification_ref": "离线核实两个测试账号"}
            person = apply_people_operation(runtime, {"op": "create_person", **verification})["person_id"]
            for account in conn.execute("SELECT id FROM yy_person_accounts").fetchall():
                apply_people_operation(runtime, {"op": "bind", "account_id": account[0], "person_id": person,
                                                 "expected_revision": 1, **verification})
            target_scope = "collab/lark-bot/private/lark-person"
            apply_people_operation(runtime, {"op": "set_private_handoff_route", "person_id": person, "scope": target_scope,
                                             "priority": 10, "enabled": True, **verification})
            fake_http(monkeypatch)
            await drain(runtime)
            for _ in range(2):
                await runtime.send_next()
            sent.clear()
            conversation = event("definitely-unsent", sent, private=True)
            conversation.get_message_str = lambda: "请说说怎么折一只纸鹤。"
            await plugin.ingress_event(conversation)
            await drain(runtime)
            runtime.event_registry.events.pop((SOURCE_SCOPE, "definitely-unsent"))
            if recover_after_receipt:
                with monkeypatch.context() as interrupted:
                    interrupted.setattr(runtime.handoff_coordinator, "offer", lambda claim: None)
                    assert (await runtime.send_next())["state"] == "failed"
                assert conn.execute("SELECT count(*) FROM yy_jobs WHERE kind='channel_handoff'").fetchone()[0] == 0
                runtime.handoff_coordinator.recover_missing_jobs()
                runtime.handoff_coordinator.recover_missing_jobs()
                assert conn.execute("SELECT count(*) FROM yy_jobs WHERE kind='channel_handoff'").fetchone()[0] == 1
            else:
                assert (await runtime.send_next())["state"] == "failed"
            assert await runtime.handoff_coordinator.run_next()
            [diagnosis] = read_activity(runtime)["channel_handoffs"]
            assert diagnosis["reason_code"] == "HANDOFF_PRIVATE_QUEUED", diagnosis
            assert (await runtime.send_next())["state"] == "uncertain"
            assert not sent and len(outgoing) == 1
            assert outgoing[0][0] == "collab:FriendMessage:official-session-lark-person"
            [handoff] = read_activity(runtime)["channel_handoffs"]
            assert handoff["reason_code"] == "HANDOFF_PRIVATE_QUEUED"
            assert handoff["paths"][0]["receipt"] == "unknown"
            assert await runtime.send_next() is None
            assert not await runtime.handoff_coordinator.run_next()

    asyncio.run(run())


@pytest.mark.parametrize("action, overlap", [("reply", True), ("silent", True), ("reply", False), ("reminder", False)])
def test_group_handoff_uses_only_current_destination_messages(tmp_path, monkeypatch, action, overlap):
    async def run():
        async with launched(tmp_path, monkeypatch) as (plugin, runtime, outgoing):
            sent = []
            group_text = "折一只手工纸鹤先压对角线。" if overlap else "这附近的地铁今天晚一点到。"
            await plugin.ingress_event(host_event("public", sent, lark=True, group=True, text=group_text))
            fake_http(monkeypatch, response_content=json.dumps({"speak": False, "text": "", "desire": None}))
            await drain(runtime)
            if action == "reminder":
                await plugin.ingress_event(event("initial", sent, private=True))
                verification = {"verification_ref": "离线核实群成员和私聊账号"}
                person = apply_people_operation(runtime, {"op": "create_person", **verification})["person_id"]
                for account in runtime.repository.connection.execute("SELECT id FROM yy_person_accounts").fetchall():
                    apply_people_operation(runtime, {"op": "bind", "account_id": account[0], "person_id": person,
                                                     "expected_revision": 1, **verification})
                fake_http(monkeypatch)
                await drain(runtime)
                await runtime.send_next()
                sent.clear()
            fake_http(monkeypatch)
            origin = event("original", sent, private=True)
            origin.get_message_str = lambda: "我在折一只手工纸鹤。独家暗号 LILAC_SECRET_ONLY。"
            await plugin.ingress_event(origin)
            await drain(runtime)
            runtime.event_registry.events.pop((SOURCE_SCOPE, "original"))
            assert (await runtime.send_next())["state"] == "failed"
            calls = fake_http(monkeypatch, response_content=json.dumps({"action": action, "text": "先把纸沿对角线折出折痕。"}))
            assert await runtime.handoff_coordinator.run_next()
            if overlap or action == "reminder":
                assert len(calls) == 1, [item["reason_code"] for item in read_activity(runtime)["channel_handoffs"]]
                [request] = calls
                payload = json.dumps(request["messages"], ensure_ascii=False)
                assert group_text in payload and "LILAC_SECRET_ONLY" not in payload and SOURCE_SCOPE not in payload
            else:
                assert not calls
            result = await runtime.send_next()
            if overlap and action == "reply":
                assert result["state"] == "uncertain"
                assert outgoing == [("collab:GroupMessage:official-session-lark-person", "先把纸沿对角线折出折痕。")]
            elif action == "reminder":
                assert result["state"] == "uncertain"
                assert outgoing == [("collab:GroupMessage:official-session-lark-person", "方便时私聊我一下。")]
                runtime.handoff_coordinator.recover_missing_jobs()
                assert not await runtime.handoff_coordinator.run_next()
                assert await runtime.send_next() is None
            else:
                assert result is None and not outgoing
            assert not sent

    asyncio.run(run())
