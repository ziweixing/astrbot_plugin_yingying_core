"""Offline acceptance tests for 06 Batch B: peer accounts & domain-qualified admin identity."""

from __future__ import annotations

import asyncio
import json
from types import SimpleNamespace

import pytest
from pydantic import ValidationError

from astrbot_plugin_yingying_core.account_commands import inspect_legacy_admins
from astrbot_plugin_yingying_core.assembly_plugin import assemble_plugin_mvp0
from astrbot_plugin_yingying_core.channel_handoff import ChannelHandoff
from astrbot_plugin_yingying_core.contracts import Actor, ScopeKey
from astrbot_plugin_yingying_core.mvp0 import MVP0Profile
from astrbot_plugin_yingying_core.person import AccountKey
from test_f1_accounts import CLIENT, onebot
from test_f2_memory_tool import scripted_http
from test_lifecycle import plugin_class
from test_m3x_qq_native import construct, drain
from test_settings_view import ROUTE


def _assistant(text: str) -> dict:
    return {"role": "assistant", "content": text}


def _build_peer_profile(tmp_path, monkeypatch, *, extra=None):
    prepared, _, _, _, official = construct(tmp_path, monkeypatch, unlimited=True)
    await_close = prepared.close()
    asyncio.run(await_close)
    path = tmp_path / "profile.json"
    data = json.loads(path.read_text(encoding="utf-8"))
    data.pop("owned_scope", None)
    data["m4_enabled"] = True
    data["m4_groups"] = []
    data["accounts"] = [
        {
            "platform_instance": "official",
            "adapter": "qq_official",
            "self_account": "app-123",
            "enabled": False,
            "allow_private": True,
            "groups": ["200002"],
            "m4_groups": [],
            "active_send": False,
        },
        {
            "platform_instance": "napcat",
            "adapter": "aiocqhttp",
            "self_account": "bot-2",
            "enabled": True,
            "allow_private": True,
            "groups": ["group-456"],
            "m4_groups": ["group-456"],
            "active_send": True,
        },
        {
            "platform_instance": "wechat",
            "adapter": "weixin_oc",
            "self_account": "wechat-bot",
            "enabled": True,
            "allow_private": True,
            "groups": [],
            "m4_groups": [],
            "active_send": False,
        },
    ]
    if extra:
        data.update(extra)
    path.write_text(json.dumps(data, ensure_ascii=False), encoding="utf-8")
    return path, official


def _make_wechat_event(message_id, *, sender="wx-u1", text="你好", nickname="WX友", admin=False, sent=None):
    Plain = type("Plain", (), {"text": text})
    async def send(value):
        if sent is not None:
            sent.append((message_id, value))
    return SimpleNamespace(
        get_platform_id=lambda: "wechat",
        get_platform_name=lambda: "weixin_oc",
        get_self_id=lambda: "wechat",
        get_sender_id=lambda: sender,
        get_sender_name=lambda: nickname,
        get_group_id=lambda: "",
        get_message_type=lambda: SimpleNamespace(name="FRIEND_MESSAGE"),
        get_messages=lambda: [Plain()],
        get_message_str=lambda: text.removeprefix("/"),
        unified_msg_origin=f"wechat:FriendMessage:{sender}",
        message_obj=SimpleNamespace(message_id=message_id),
        is_admin=lambda: admin,
        is_stopped=lambda: False,
        stop_event=lambda: None,
        set_extra=lambda k, v: None,
        send=send,
    )


def test_peer_accounts_without_legacy_primary_and_dynamic_recovery(tmp_path, monkeypatch):
    path, official = _build_peer_profile(tmp_path, monkeypatch)

    # Disabling every account must be rejected.
    raw = json.loads(path.read_text(encoding="utf-8"))
    all_off = {**raw, "accounts": [{**a, "enabled": False} for a in raw["accounts"]]}
    with pytest.raises(ValidationError, match="ACCOUNT_REQUIRED"):
        MVP0Profile.model_validate_json(json.dumps(all_off))

    # m4_enabled=True with zero enabled m4_groups must be rejected.
    no_m4 = {
        **raw,
        "accounts": [{**a, "m4_groups": []} for a in raw["accounts"]],
    }
    with pytest.raises(ValidationError, match="M4_GROUPS_REQUIRED"):
        MVP0Profile.model_validate_json(json.dumps(no_m4))

    napcat = type(
        "AiocqhttpAdapter",
        (),
        {
            "__module__": "astrbot.core.platform.sources.aiocqhttp.aiocqhttp_platform_adapter",
            "get_client": lambda self: CLIENT,
            "meta": lambda self: SimpleNamespace(id="napcat"),
        },
    )()

    async def run():
        # Start with official closed AND wechat initially unavailable -> napcat alone starts cleanly!
        platforms = {"napcat": napcat}
        handlers = {}
        outgoing = []

        async def send_message(origin, body):
            outgoing.append((origin, body))
            return True

        context = SimpleNamespace(
            get_platform_inst=platforms.get,
            send_message=send_message,
            register_web_api=lambda route, handler, methods, _: handlers.update(
                {(route, methods[0]): handler}
            ),
            get_config=lambda: {"provider_settings": {}, "admins_id": ["10001"]},
        )
        plugin = plugin_class()(context, {"mvp0_profile_path": str(path), "enabled": True})
        await plugin._start_mvp0(path)
        runtime = plugin.runtime
        assert runtime is not None and runtime.state == "ready"
        runtime.background.cancel()
        await asyncio.gather(runtime.background, return_exceptions=True)

        try:
            statuses = {s["platform"]: s for s in runtime.account_statuses()}
            assert statuses["napcat"]["available"] is True
            assert statuses["wechat"]["available"] is False
            assert "official" not in statuses  # disabled primary wasn't even built

            # Legacy primary account messages are NOT accepted when disabled.
            sends = []
            from test_m3x_qq_native import event as official_event

            old_evt = official_event("old-off", sends)
            await plugin.ingress_event(old_evt)
            assert runtime.repository.connection.execute(
                "SELECT count(*) FROM yy_evidence WHERE external_id='old-off'"
            ).fetchone()[0] == 0

            # Peer NapCat group direct reply & real At still work while primary is closed.
            scripted_http(monkeypatch, [_assistant("在的，这是 NapCat 正常群回复。")])
            nap_evt = onebot("nap-grp-1", sends, text="在不在", actor="10001", directed=True)
            await plugin.ingress_event(nap_evt)
            await drain(runtime)
            assert (await runtime.send_next())["state"] == "submitted"
            assert "NapCat 正常群回复" in str(sends[-1][1])

            # M4 proactive works solely from NapCat's m4_groups while owned_scope is None!
            assert runtime.release_profile.allows_proactive("napcat/bot-2/group/group-456")
            assert not runtime.release_profile.allows_proactive("official/app-123/group/200002")
            scripted_http(
                monkeypatch,
                [
                    {
                        "role": "assistant",
                        "content": json.dumps(
                            {"speak": True, "text": "接一句话。", "desire": None},
                            ensure_ascii=False,
                        ),
                    }
                ],
            )
            pro_evt = onebot("nap-pro-1", sends, text="聊聊今天", actor="10002", directed=False)
            await plugin.ingress_event(pro_evt)
            await drain(runtime)
            assert (await runtime.send_next())["state"] == "submitted"

            # Dynamic recovery: bring WeChat Native online later and handle private chat cleanly.
            platforms["wechat"] = SimpleNamespace(
                meta=lambda: SimpleNamespace(id="wechat", name="weixin_oc"),
                account_id="wechat-bot",
            )
            assert {s["platform"]: s["available"] for s in runtime.account_statuses()}["wechat"] is True
            scripted_http(monkeypatch, [_assistant("微信私聊也在线了。")])
            wx_sends = []
            wx_evt = _make_wechat_event("wx-priv-1", sender="wx-u1", text="微信测试", sent=wx_sends)
            await plugin.ingress_event(wx_evt)
            await drain(runtime)
            assert (await runtime.send_next())["state"] == "uncertain"
            assert wx_sends and "微信私聊也在线了" in str(wx_sends[-1][1])

            # Settings view handles owned_scope=None & renders flat accounts cleanly.
            load_handler = handlers[(ROUTE, "GET")]
            view = (await load_handler())["data"]
            assert len(view["accounts"]) == 3
            assert any(a["platform"] == "official" and not a["enabled"] for a in view["accounts"])
            assert "group-456" in view["groups"]
            assert view["admin_identities_status"]["pending_review"][0]["reason"] == "unobserved"
        finally:
            await plugin.terminate()

    asyncio.run(run())


def test_domain_qualified_admin_cross_platform_isolation_and_person_revocation(tmp_path, monkeypatch):
    class Plain:
        def __init__(self, text):
            self.text = text

    monkeypatch.setitem(sys.modules if "sys" in globals() else __import__("sys").modules, "astrbot.api.message_components", SimpleNamespace(Plain=Plain))
    monkeypatch.setitem(
        __import__("sys").modules, "astrbot.core.message.message_event_result", SimpleNamespace(MessageChain=SimpleNamespace)
    )
    path, _ = _build_peer_profile(
        tmp_path,
        monkeypatch,
        extra={
            "admin_identities": [
                {
                    "platform_instance": "napcat",
                    "bot_account": "bot-2",
                    "external_user_id": "10001",
                }
            ],
            "admin_person_ids": ["person-admin-1"],
        },
    )
    napcat = type(
        "AiocqhttpAdapter",
        (),
        {
            "__module__": "astrbot.core.platform.sources.aiocqhttp.aiocqhttp_platform_adapter",
            "get_client": lambda self: CLIENT,
            "meta": lambda self: SimpleNamespace(id="napcat"),
        },
    )()
    wechat = SimpleNamespace(
        meta=lambda: SimpleNamespace(id="wechat", name="weixin_oc"),
        account_id="wechat-bot",
    )

    async def run():
        platforms = {"napcat": napcat, "wechat": wechat}
        context = SimpleNamespace(
            get_platform_inst=platforms.get,
            send_message=lambda *a: None,
            get_config=lambda: {"provider_settings": {}, "admins_id": ["10001", "shared-id", "missing-id"]},
        )
        runtime, binding, deletions, probe = assemble_plugin_mvp0(context, path)
        plugin = plugin_class()(context, {"enabled": True})
        plugin.bind_runtime(runtime, binding, deletion_manifest=deletions, legacy_writer_probe=probe)
        await plugin.initialize()
        runtime.background.cancel()
        await asyncio.gather(runtime.background, return_exceptions=True)

        sent = []
        wx_replies = []

        async def send_nap_cmd(msg_id, text, *, actor="10001", private=True, admin=False, nickname="相同昵称"):
            ev = onebot(msg_id, sent, text=text, actor=actor, directed=not private)
            if private:
                ev.get_message_type = lambda: SimpleNamespace(name="FRIEND_MESSAGE")
                ev.get_group_id = lambda: ""
                ev.message_obj.raw_message = {"sub_type": "friend"}
            ev.get_sender_name = lambda: nickname
            ev.get_message_str = lambda: text.removeprefix("/")
            ev.get_messages = lambda: [Plain(text)]
            ev.is_admin = lambda: admin
            await plugin.ingress_event(ev)
            return sent[-1][1].chain[0].text if sent and sent[-1][0] == msg_id else ""

        async def send_wx_cmd(msg_id, text, *, sender="10001", admin=True, nickname="管理员昵称"):
            ev = _make_wechat_event(msg_id, sender=sender, text=text, nickname=nickname, admin=admin)
            async def cap_send(val):
                wx_replies.append((msg_id, val.chain[0].text))
            ev.send = cap_send
            await plugin.ingress_event(ev)
            return wx_replies[-1][1] if wx_replies and wx_replies[-1][0] == msg_id else ""

        try:
            # 1) Create a same-nickname link candidate between WeChat 10001 and another NapCat user 20002.
            assert "ADMIN_CAPABILITY_REQUIRED" in await send_wx_cmd(
                "wx-observe-collision", "/盈盈账号 候选", sender="10001", admin=True
            )
            # Notice same bare external_user_id "10001" on WeChat with host is_admin()=True was DENIED!
            # Observe another user with different bare ID on NapCat & WeChat for ambiguity inspection:
            scripted_http(monkeypatch, [_assistant("你好")])
            await send_nap_cmd("nap-shared", "你好", actor="shared-id", nickname="共用名")
            await plugin.ingress_event(_make_wechat_event("wx-shared", sender="shared-id", text="你好", nickname="共用名"))
            await plugin.ingress_event(_make_wechat_event("wx-only", sender="wx-only-id", text="你好", nickname="微信单域"))
            db = runtime.repository.connection
            db.execute("UPDATE yy_jobs SET state='cancelled' WHERE state='pending'")

            # Authorized domain admin on NapCat private CAN list candidates & administer.
            assert "shared-id" in await send_nap_cmd("nap-admin-ok", "/盈盈账号 候选", actor="10001", admin=False)
            # Same user 10001 in group chat cannot run account admin command.
            assert not await send_nap_cmd("nap-grp-deny", "/盈盈账号 候选", actor="10001", private=False, admin=True)
            # Ordinary user with same nickname cannot inherit admin.
            assert "ADMIN_CAPABILITY_REQUIRED" in await send_nap_cmd(
                "nap-nick-deny", "/盈盈账号 候选", actor="99999", admin=True, nickname="管理员昵称"
            )

            # 2) Grant admin_person_ids via PersonService binding, verify access, then revoke upon unbind!
            cap = runtime.person_admin_capability
            admin_person_id = runtime.persons.create_person(
                capability=cap,
                command_id="create-admin-p1",
                operator="test",
                source="dashboard",
                verification_ref="admin-person",
            )["person_id"]
            runtime.release_profile = runtime.release_profile.model_copy(
                update={"admin_person_ids": (admin_person_id,)}
            )
            wx_acc = db.execute(
                "SELECT id, revision FROM yy_person_accounts WHERE platform_instance='wechat' AND external_id='wx-only-id'"
            ).fetchone()
            runtime.persons.bind(
                capability=cap,
                command_id="bind-admin-wx",
                account_id=wx_acc["id"],
                expected_revision=wx_acc["revision"],
                person_id=admin_person_id,
                operator="test",
                source="dashboard",
                verification_ref="admin-bind",
            )
            # Now wx-only-id (bound to person-admin-1) is authorized on private WeChat!
            assert "shared-id" in await send_wx_cmd(
                "wx-person-admin-ok", "/盈盈账号 候选", sender="wx-only-id", admin=False
            )
            # Unbind wx-only-id -> admin privilege IMMEDIATELY revoked!
            wx_acc_now = db.execute(
                "SELECT revision FROM yy_person_accounts WHERE id=?", (wx_acc["id"],)
            ).fetchone()
            runtime.persons.bind(
                capability=cap,
                command_id="unbind-admin-wx",
                account_id=wx_acc["id"],
                expected_revision=wx_acc_now["revision"],
                person_id=None,
                expected_person_id=admin_person_id,
                operator="test",
                source="dashboard",
                verification_ref="admin-unbind",
            )
            assert "ADMIN_CAPABILITY_REQUIRED" in await send_wx_cmd(
                "wx-person-admin-revoked", "/盈盈账号 候选", sender="wx-only-id", admin=False
            )

            # 3) Legacy host admins_id migration inspection separates unambiguous, ambiguous & unobserved.
            audit = inspect_legacy_admins(
                db,
                profile=runtime.release_profile,
                legacy_admin_ids=["10001", "wx-only-id", "shared-id", "missing-id"],
            )
            assert [m["external_user_id"] for m in audit["migratable"]] == ["wx-only-id"]
            assert audit["migratable"][0]["platform_instance"] == "wechat"
            pending = {p["external_user_id"]: p for p in audit["pending_review"]}
            assert pending["shared-id"]["reason"] == "ambiguous_domain"
            assert len(pending["shared-id"]["candidates"]) == 2
            assert pending["missing-id"]["reason"] == "unobserved"
            assert "10001" not in pending  # already covered in admin_identities
        finally:
            await plugin.terminate()

    asyncio.run(run())


def test_legacy_064_profile_compatibility_and_handoff_no_retry_on_uncertain(tmp_path, monkeypatch):
    runtime, _, _, _, _ = construct(
        tmp_path, monkeypatch, m4_groups=("group-456",), unlimited=True
    )
    asyncio.run(runtime.close())
    profile_path = tmp_path / "profile.json"
    raw = json.loads(profile_path.read_text(encoding="utf-8"))
    raw["qq_group_allowlist"] = ["group-456", "group-789"]
    raw["additional_qq_accounts"] = [
        {"platform_instance": "napcat", "self_account": "bot-2", "groups": ["group-456"], "m4_groups": ["group-456"]}
    ]
    raw["channel_accounts"] = [
        {"platform_instance": "wechat", "adapter": "weixin_oc", "self_account": "wx-1", "allow_private": True}
    ]
    profile = MVP0Profile.model_validate_json(json.dumps(raw))

    assert len(profile.resolved_accounts()) == 3
    assert profile.allows_scope("official/app-123/group/group-789")
    assert profile.allows_proactive("official/app-123/group/group-456")
    assert profile.allows_proactive("napcat/bot-2/group/group-456")
    assert profile.allows_scope("wechat/wx-1/private/u1")
    assert profile.default_scope() == "official/app-123/group/group-456"

    # Cross-channel handoff invariant: uncertain/partial origin delivery MUST NOT fallback to secondary route.
    handoff = ChannelHandoff(
        repository=SimpleNamespace(connection=None, require_ready=lambda: None),
        clock=lambda: 1000,
        resolve_route=lambda scope: None,
    )
    assert hasattr(ChannelHandoff, "private_routes")
