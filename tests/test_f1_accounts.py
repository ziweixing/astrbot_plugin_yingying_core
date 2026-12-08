"""F1 offline account routing, ownership and session continuity."""

import asyncio
import json
from types import SimpleNamespace

from astrbot_plugin_yingying_core.assembly_plugin import assemble_plugin_mvp0
from test_lifecycle import plugin_class
from test_m3x_qq_native import construct, event, drain
from test_plugin_mvp0 import fake_http


def onebot(message_id, sent, *, text="你好", actor="same-name-id", directed=True):
    Plain = type("Plain", (), {"text": text})
    At = type("At", (), {"qq": "bot-2"})

    async def send(self, value):
        sent.append((message_id, value))

    cls = type(
        "AiocqhttpMessageEvent",
        (),
        {
            "__module__": "astrbot.core.platform.sources.aiocqhttp.aiocqhttp_message_event",
            "get_platform_id": lambda s: "napcat",
            "get_self_id": lambda s: "bot-2",
            "get_sender_id": lambda s: actor,
            "get_sender_name": lambda s: "相同昵称",
            "get_group_id": lambda s: "group-456",
            "get_message_type": lambda s: SimpleNamespace(name="GROUP_MESSAGE"),
            "get_messages": lambda s: [Plain(), At()] if directed else [Plain()],
            "get_message_str": lambda s: text,
            "message_obj": SimpleNamespace(message_id=message_id),
            "bot": CLIENT,
            "send": send,
            "is_stopped": lambda s: False,
            "stop_event": lambda s: setattr(s, "stopped", True),
            "set_extra": lambda s, k, v: None,
        },
    )
    obj = cls()
    obj.stopped = False
    return obj


CLIENT = object()


def test_two_accounts_shared_runtime_and_original_route(tmp_path, monkeypatch):
    async def run():
        prepared, _, _, _, official = construct(
            tmp_path, monkeypatch, m4_groups=("group-456",)
        )
        await prepared.close()
        path = tmp_path / "profile.json"
        data = json.loads(path.read_text(encoding="utf-8"))
        data.update(m4_batch_enabled=True, m4_batch_window_ms=250)
        data["additional_qq_accounts"] = [
            {
                "platform_instance": "napcat",
                "self_account": "bot-2",
                "groups": ["group-456"],
                "m4_groups": ["group-456"],
            }
        ]
        path.write_text(json.dumps(data), encoding="utf-8")
        Platform = type(
            "AiocqhttpAdapter",
            (),
            {
                "__module__": "astrbot.core.platform.sources.aiocqhttp.aiocqhttp_platform_adapter",
                "get_client": lambda s: CLIENT,
                "meta": lambda s: SimpleNamespace(id="napcat"),
            },
        )
        platforms = {}
        context = SimpleNamespace(
            get_platform_inst=platforms.get,
            send_message=lambda *a: None,
        )
        runtime, binding, deletions, probe = assemble_plugin_mvp0(context, path)
        runtime.transport.chain_factory = lambda text: text
        plugin = plugin_class()(context, {"enabled": True})
        plugin.bind_runtime(
            runtime, binding, deletion_manifest=deletions, legacy_writer_probe=probe
        )
        await plugin.initialize()
        assert runtime.state == "ready"
        runtime.background.cancel()
        await asyncio.gather(runtime.background, return_exceptions=True)
        calls = fake_http(monkeypatch)
        sends = []
        for name, platform, native in (
            ("napcat", Platform(), onebot("same", sends)),
            ("official", official, event("same", sends)),
        ):
            platforms[name] = platform
            await plugin.ingress_event(native)
            await drain(runtime)
            assert (await runtime.send_next())["state"] == "submitted"
        assert len(sends) == len(calls) == 2
        assert {
            row[0]
            for row in runtime.repository.connection.execute(
                "SELECT scope FROM yy_evidence WHERE external_id='same'"
            )
        } == {"official/app-123/group/group-456", "napcat/bot-2/group/group-456"}
        assert (
            runtime.repository.connection.execute(
                "SELECT count(*) FROM yy_person_accounts"
            ).fetchone()[0]
            == 2
        )
        origins = runtime.repository.connection.execute(
            "SELECT platform,adapter FROM yy_message_observations"
        ).fetchall()
        assert {tuple(row) for row in origins} == {
            ("qq", "qq_official"),
            ("qq", "aiocqhttp"),
        }
        command = onebot("command", sends, text="help")
        command.get_messages = lambda: [type("Plain", (), {"text": "/help"})()]
        await plugin.ingress_event(command)
        assert not command.stopped and len(calls) == 2
        matched = onebot("matched", sends, text="help")
        command_filter = type("CommandFilter", (), {})()
        matched.get_extra = lambda name: [
            SimpleNamespace(event_filters=[command_filter])
        ]
        await plugin.ingress_event(matched)
        assert not matched.stopped and len(calls) == 2
        duplicate = onebot("same", sends)
        await plugin.ingress_event(duplicate)
        await drain(runtime)
        assert (
            duplicate.stopped and len(calls) == 2 and await runtime.send_next() is None
        )
        silence_calls = fake_http(
            monkeypatch,
            response_content=json.dumps({"speak": False, "text": "", "desire": None}),
        )
        quiet = onebot("quiet", sends, text="为什么", directed=False)
        await plugin.ingress_event(quiet)
        await drain(runtime)
        assert (
            quiet.stopped
            and len(silence_calls) == 1
            and await runtime.send_next() is None
        )
        assert "为什么" in json.dumps(silence_calls[0], ensure_ascii=False)
        echo = onebot("echo", sends, actor="bot-2")
        await plugin.ingress_event(echo)
        await drain(runtime)
        assert echo.stopped and len(silence_calls) == 1
        # Two people talk before one decision; attribution and reply ID survive.
        talk_a = onebot(
            "talk-a", sends, text="这个颜色如何", actor="person-a", directed=False
        )
        talk_b = onebot(
            "talk-b", sends, text="我觉得不错", actor="person-b", directed=False
        )
        Reply = type("Reply", (), {"id": "quoted-123", "sender_id": "person-a"})
        Plain = type("Plain", (), {"text": "我觉得不错"})
        talk_b.get_messages = lambda: [Reply(), Plain()]
        speak_calls = fake_http(
            monkeypatch,
            response_content=json.dumps(
                {"speak": True, "text": "我也喜欢。", "desire": None},
                ensure_ascii=False,
            ),
        )
        await plugin.ingress_event(talk_a)
        await plugin.ingress_event(talk_b)
        await drain(runtime)
        assert len(speak_calls) == 1
        request = json.dumps(speak_calls[0], ensure_ascii=False)
        assert all(
            value in request
            for value in (
                "person-a",
                "person-b",
                "quoted-123",
                "这个颜色如何",
                "我觉得不错",
            )
        )
        assert (await runtime.send_next())["state"] == "submitted"
        assert sends[-1] == ("talk-b", "我也喜欢。")
        # Another participant explicitly replies to the bot while the proactive
        # cooldown is active; it is still a continuation candidate.
        reply = onebot(
            "reply-self", sends, text="为什么", actor="person-c", directed=False
        )
        ReplySelf = type("Reply", (), {"id": "bot-message", "sender_id": "bot-2"})
        ReplyPlain = type("Plain", (), {"text": "为什么"})
        reply.get_messages = lambda: [ReplySelf(), ReplyPlain()]
        follow_calls = fake_http(
            monkeypatch,
            response_content=json.dumps({"speak": False, "text": "", "desire": None}),
        )
        await plugin.ingress_event(reply)
        await drain(runtime)
        assert (
            len(follow_calls) == 1
            and reply.stopped
            and await runtime.send_next() is None
        )
        await plugin.terminate()

    asyncio.run(run())


def test_non_qq_comment_contract_uses_same_core(configured):
    from astrbot_plugin_yingying_core.adapters.qq_official_inbound import (
        FixtureTransport,
    )
    from astrbot_plugin_yingying_core.contracts import Actor, ScopeKey
    from astrbot_plugin_yingying_core.person import AccountKey, PersonService

    async def run():
        transport = FixtureTransport()

        async def runner(request, gateway, *, admission_check=None):
            return await gateway.invoke(request, admission_check=admission_check)

        runtime = configured.create(transport=transport, conversation_runner=runner)
        await runtime.start(deletion_manifest=(), legacy_writers_stopped=True)
        scope = str(
            ScopeKey(
                "bili-connection",
                "yingying-bili",
                "video_comment",
                "video-123/comment-456",
            )
        )
        person = PersonService(
            runtime.repository, runtime.clock, administrator_capability=object()
        )
        runtime.install_m3x_scope(
            scope=scope,
            platform_type="bilibili",
            platform_instance="bili-connection",
            application_id="yingying-bili",
            binding_revision=1,
            persons=person,
            fixture=True,
        )
        account = AccountKey(
            "bilibili",
            "bili-connection",
            "yingying-bili",
            "author",
            "video-123",
            "author-7",
        )
        await runtime.accept(
            scope=scope,
            actor=Actor(
                platform_instance="bili-connection",
                account_id="author-7",
                kind="member",
            ),
            external_id="comment-456",
            text="评论正文",
            directed=True,
            m3x_route={
                "account": account,
                "source_id": "comment-456",
                "target": "video-123/comment-456",
                "binding_revision": 1,
                "deadline": runtime.clock() + 60000,
            },
        )
        await drain(runtime)
        result = await runtime.send_next()
        assert result["state"] == "submitted" and transport.submissions[0][0] == scope
        row = runtime.repository.connection.execute(
            "SELECT platform_type,subject_scope,external_id FROM yy_person_accounts"
        ).fetchone()
        assert tuple(row) == ("bilibili", "video-123", "author-7")
        await runtime.close()

    asyncio.run(run())


from test_runtime_integration import configured as configured
from test_model_invocation import invocation as invocation


def test_onebot_reminder_sends_through_recorded_account():
    from astrbot_plugin_yingying_core.adapters.qq_accounts import OneBotIngress
    from astrbot_plugin_yingying_core.adapters.qq_event_transport import (
        QQEventTransport,
    )

    async def run():
        sends = []

        class Client:
            async def send_group_msg(self, **kwargs):
                sends.append(kwargs)

        client = Client()
        Platform = type(
            "AiocqhttpAdapter",
            (),
            {
                "__module__": "astrbot.core.platform.sources.aiocqhttp.aiocqhttp_platform_adapter",
                "get_client": lambda s: client,
                "meta": lambda s: SimpleNamespace(id="napcat"),
            },
        )
        context = SimpleNamespace(
            get_platform_inst=lambda name: Platform(), send_message=lambda *args: None
        )
        account = SimpleNamespace(platform_instance="napcat", self_account="222")
        selected = OneBotIngress(context, account)
        binding = SimpleNamespace(context=context, for_scope=lambda scope: selected)
        transport = QQEventTransport(binding, None)
        transport.repository = SimpleNamespace(
            connection=SimpleNamespace(
                execute=lambda *args: SimpleNamespace(fetchone=lambda: ("333",))
            )
        )
        checks = []
        assert await transport.send(
            {
                "purpose": "service_notification",
                "scope": "napcat/222/group/444",
                "speech_id": "speech",
                "text": "该提醒了",
            },
            lambda: checks.append(True),
        )
        assert checks == [True]
        assert sends == [
            {
                "group_id": 444,
                "self_id": 222,
                "message": [
                    {"type": "at", "data": {"qq": "333"}},
                    {"type": "text", "data": {"text": "该提醒了"}},
                ],
            }
        ]

    asyncio.run(run())
