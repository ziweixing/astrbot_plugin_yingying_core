"""N4 reading evidence through normal proactive conversation and QQ delivery."""

import asyncio
import json
import time
from types import SimpleNamespace

import pytest
from astrbot_plugin_yingying_core import assembly_plugin
from astrbot_plugin_yingying_core.contracts import EvidenceRef
from astrbot_plugin_yingying_core.delivery import Receipt
from test_f1_accounts import onebot
from test_f2_memory_tool import scripted_http
from test_l1_l2_life import add_candidate, decision
from test_l3_social import setup as social_setup, social_decision
from test_m3x_qq_native import drain
from test_m4_runtime import ordinary
from test_n1_n2_exploration import Web, tool
from test_n3_works import message, reopen as reopen_plugin


GROUP = "napcat/201/group/456"
FRIEND = "napcat/201/private/777"
SHARE_TEXT = "我读到一段有意思的边关史料。"
READING_URL = "https://example.test/a"


class OneBotClient:
    def __init__(self):
        self.sends = []
        self.next_failure = None

    async def send_group_msg(self, *, group_id, message, self_id):
        self.sends.append(("group", group_id, message, self_id))
        if self.next_failure is not None:
            err = self.next_failure
            self.next_failure = None
            raise err

    async def send_private_msg(self, *, user_id, message, self_id):
        self.sends.append(("private", user_id, message, self_id))


def native(client, message_id, *, private=None, quote=False, text="旧会话里的话"):
    event = onebot(message_id, [], text=text, actor=private or "555", directed=False)
    event.bot = client
    event.get_self_id = lambda: "201"
    event.get_group_id = lambda: "" if private else "456"
    if private:
        event.get_message_type = lambda: SimpleNamespace(name="FRIEND_MESSAGE")
        event.message_obj.raw_message = {
            "sub_type": "friend" if private == "777" else "group"
        }
    if quote:
        Reply = type("Reply", (), {"id": 23456, "sender_id": "201"})
        Plain = type("Plain", (), {"text": text})
        event.get_messages = lambda: [Reply(), Plain()]
    return event


async def reopen(plugin, profile):
    runtime, plugin = await reopen_plugin(plugin, profile)
    runtime.transport.chain_factory = lambda text: text
    runtime.transport.session_factory = lambda scope: (scope.platform_instance, scope.conversation_id)
    runtime.maintenance_limit = 0
    return runtime, plugin


async def setup(tmp_path, monkeypatch):
    offset_ns = [0]
    monkeypatch.setattr(
        assembly_plugin,
        "time",
        SimpleNamespace(time_ns=lambda: time.time_ns() + offset_ns[0]),
    )
    _, plugin, _, official_sends = await social_setup(tmp_path, monkeypatch)
    profile = tmp_path / "profile.json"
    data = json.loads(profile.read_text(encoding="utf-8"))
    data["additional_qq_accounts"] = [
        {
            "platform_instance": "napcat",
            "self_account": "201",
            "groups": ["456"],
            "m4_groups": ["456"],
        }
    ]
    profile.write_text(json.dumps(data), encoding="utf-8")
    client = OneBotClient()
    Platform = type(
        "AiocqhttpAdapter",
        (),
        {
            "__module__": (
                "astrbot.core.platform.sources.aiocqhttp.aiocqhttp_platform_adapter"
            ),
            "get_client": lambda s: client,
            "meta": lambda s: SimpleNamespace(id="napcat"),
        },
    )
    platform = Platform()
    lookup = plugin.context.get_platform_inst
    plugin.context.get_platform_inst = lambda name: (
        platform if name == "napcat" else lookup(name)
    )
    runtime, plugin = await reopen(plugin, profile)
    source, _ = await add_candidate(runtime, plugin)
    scripted_http(
        monkeypatch,
        [
            {"role": "assistant", "content": "在听。"},
            social_decision(False),
            {"role": "assistant", "content": "我记得。"},
            {"role": "assistant", "content": "收到。"},
        ],
    )
    assert await runtime.run_next()
    assert (await runtime.send_next())["state"] == "submitted"
    for message_id, friend in (("group", None), ("friend", "777"), ("temp", "778")):
        await plugin.ingress_event(native(client, message_id, private=friend))
        await drain(runtime)
        await runtime.send_next()
    assert len(client.sends) == 2 and not official_sends
    client.sends.clear()
    return runtime, plugin, profile, client, offset_ns, source


async def create_reading(
    runtime, monkeypatch, source, *, command_id="n4-reading", url=READING_URL
):
    runtime.web_reading = Web()
    scripted_http(
        monkeypatch,
        [
            message({"action": "ready", "query": "边关史料", "source": "web"}),
            tool("web_open", "url", url, "r1"),
            {"role": "assistant", "content": "找到一段史料。"},
            decision("satisfied"),
        ],
    )
    desire = runtime.life.propose_exploration(
        command_id=command_id,
        text=f"想查边关史料 {url}",
        scope=source["scope"],
        evidence_refs=(EvidenceRef(id=source["id"], revision=source["revision"]),),
    )
    for _ in range(3):
        assert await runtime.life.run_next()
    await drain(runtime)
    return runtime.repository.connection.execute(
        "SELECT s.result_ref FROM yy_task_steps s JOIN yy_tasks t ON t.id=s.task_id "
        "WHERE t.origin='desire' AND t.origin_id=? AND s.capability_id='web_explore'",
        (desire["id"],),
    ).fetchone()[0]


def choose(number):
    return message({"action": "share", "target": number, "text": SHARE_TEXT})


def origin(runtime, scope):
    return runtime.repository.connection.execute(
        "SELECT * FROM yy_evidence WHERE scope=? AND kind='message' ORDER BY ingest_seq LIMIT 1",
        (scope,),
    ).fetchone()


async def group_turn(plugin, client, event_id, *, sends=None, failure=None, quote=False):
    event = native(client, event_id, quote=quote, text="刚才聊的史料还有什么发现？")

    async def send(payload):
        if sends is not None:
            sends.append(payload)
        if failure is not None:
            raise failure

    event.send = send
    await plugin.ingress_event(event)


def proactive_speech(db, scope):
    return db.execute(
        "SELECT * FROM yy_speeches WHERE scope=? AND purpose='proactive'", (scope,)
    ).fetchone()


def test_reading_stays_in_original_scope_and_uses_fresh_onebot_event(tmp_path, monkeypatch):
    async def run():
        runtime, plugin, profile, client, offset_ns, _ = await setup(tmp_path, monkeypatch)
        source = origin(runtime, GROUP)
        result_id = await create_reading(runtime, monkeypatch, source)
        offset_ns[0] += 86_400_000 * 1_000_000
        runtime, plugin = await reopen(plugin, profile)
        assert not runtime.event_registry.events and not runtime.social.schedule()

        other = scripted_http(monkeypatch, [{"role": "assistant", "content": "在听。"}])
        await plugin.ingress_event(native(client, "friend-after-restart", private="777"))
        await drain(runtime)
        assert len(other) == 1
        assert READING_URL not in json.dumps(other[0]["messages"], ensure_ascii=False)
        assert (await runtime.send_next())["state"] == "submitted"
        assert len(client.sends) == 1
        client.sends.clear()
        assert not runtime.social.schedule()

        calls = scripted_http(monkeypatch, [social_decision(True, SHARE_TEXT, "share")])
        sent = []
        await group_turn(plugin, client, "fresh-group", sends=sent)
        await drain(runtime)
        assert len(calls) == 1
        material = json.dumps(calls[0]["messages"], ensure_ascii=False)
        assert READING_URL in material and "正文" in material
        db = runtime.repository.connection
        speech = proactive_speech(db, GROUP)
        assert result_id in speech["source_refs_json"]
        assert not db.execute("SELECT 1 FROM yy_jobs WHERE kind='social_share'").fetchone()
        assert not db.execute("SELECT 1 FROM yy_social_shares").fetchone()
        assert not client.sends and not sent

        submitted = await runtime.send_next()
        assert submitted["id"] == speech["id"]
        assert submitted["state"] == "submitted" and submitted["confirmed_segments"] == 0
        assert len(client.sends) == 1 and SHARE_TEXT in str(client.sends[0]) and not sent
        assert await runtime.send_next() is None

        attempt = db.execute(
            "SELECT id FROM yy_delivery_attempts WHERE speech_id=?", (speech["id"],)
        ).fetchone()[0]
        confirmed = await runtime.delivery.record_receipt(
            Receipt(
                command_id="n4-offline-confirm",
                attempt_id=attempt,
                scope=GROUP,
                kind="confirmed",
                occurred_at=runtime.clock(),
                platform_message_id="23456",
            )
        )
        assert confirmed["state"] == "confirmed" and confirmed["confirmed_segments"] == 1
        assert db.execute(
            "SELECT message_id,read_at FROM yy_speeches WHERE id=?", (speech["id"],)
        ).fetchone()[:] == ("23456", None)

        followup = scripted_http(monkeypatch, [{"role": "assistant", "content": "可以继续讲。"}])
        await group_turn(plugin, client, "quote", quote=True)
        await drain(runtime)
        assert len(followup) == 1
        assert any(row["role"] == "assistant" and SHARE_TEXT in row["content"]
                   for row in followup[0]["messages"])
        assert READING_URL not in json.dumps(followup[0]["messages"], ensure_ascii=False)
        assert (await runtime.send_next())["state"] == "submitted"

        await runtime.evidence.tombstone(
            command_id="n4-clear-sent-source",
            evidence_id=source["id"],
            scope=source["scope"],
            expected_revision=source["revision"],
        )
        receipt_states = db.execute(
            "SELECT r.kind,e.status FROM yy_delivery_receipts r "
            "JOIN yy_evidence e ON e.id=r.evidence_id "
            "WHERE r.attempt_id=? ORDER BY r.rowid",
            (attempt,),
        ).fetchall()
        assert [tuple(row) for row in receipt_states] == [
            ("submitted", "deleted"), ("confirmed", "deleted")
        ]
        assert db.execute(
            "SELECT text FROM yy_speech_segments WHERE speech_id=?", (speech["id"],)
        ).fetchone()[0] == ""
        await plugin.terminate()

    asyncio.run(run())


def test_web_result_waits_for_selected_time_and_can_be_retained(tmp_path, monkeypatch):
    async def run():
        runtime, plugin, profile, _, offset_ns, source = await setup(tmp_path, monkeypatch)
        result_id = await create_reading(runtime, monkeypatch, source)
        next_at = runtime.clock() + 120_000
        later = social_decision(False, action="later")
        later["content"] = json.dumps({**json.loads(later["content"]), "share_next_at": next_at})
        calls = scripted_http(monkeypatch, [later, social_decision(False, action="retain")])
        assert runtime.social.schedule() and await runtime.run_next()
        assert READING_URL in json.dumps(calls[0]["messages"], ensure_ascii=False)
        assert not runtime.social.schedule() and await runtime.send_next() is None
        assert len(calls) == 1

        offset_ns[0] += 120_000 * 1_000_000
        runtime, plugin = await reopen(plugin, profile)
        assert runtime.social.schedule() and await runtime.run_next()
        row = runtime.repository.connection.execute(
            "SELECT social_state,social_next_at FROM yy_task_candidates WHERE evidence_id=?",
            (result_id,),
        ).fetchone()
        assert tuple(row) == ("retained", None)
        assert not runtime.social.schedule() and await runtime.send_next() is None
        assert len(calls) == 2
        await plugin.terminate()

    asyncio.run(run())


@pytest.mark.parametrize("outcome", ["timeout", "deleted"])
def test_uncertain_delivery_and_deleted_candidate_do_not_repeat(tmp_path, monkeypatch, outcome):
    async def run():
        runtime, plugin, profile, client, _, _ = await setup(tmp_path, monkeypatch)
        source = origin(runtime, GROUP)
        result_id = await create_reading(runtime, monkeypatch, source)
        sent = []
        scripted_http(monkeypatch, [social_decision(True, SHARE_TEXT, "share")])
        await group_turn(plugin, client, "share-origin", sends=sent, failure=TimeoutError())
        await drain(runtime)
        db = runtime.repository.connection
        speech = proactive_speech(db, GROUP)
        assert speech and result_id in speech["source_refs_json"]
        if outcome == "deleted":
            await runtime.evidence.tombstone(
                command_id="n4-delete-root",
                scope=source["scope"],
                evidence_id=source["id"],
                expected_revision=source["revision"],
            )
            assert db.execute(
                "SELECT status FROM yy_evidence WHERE id=?", (result_id,)
            ).fetchone()[0] == "deleted"
            assert db.execute(
                "SELECT s.state,g.text FROM yy_speeches s "
                "JOIN yy_speech_segments g ON g.speech_id=s.id WHERE s.id=?",
                (speech["id"],),
            ).fetchone()[:] == ("stale", "")
        else:
            client.next_failure = TimeoutError()
            assert (await runtime.send_next())["state"] == "uncertain"
            assert db.execute(
                "SELECT r.kind FROM yy_delivery_receipts r "
                "JOIN yy_delivery_attempts a ON a.id=r.attempt_id WHERE a.speech_id=?",
                (speech["id"],),
            ).fetchone()[0] == "unknown"
        assert await runtime.send_next() is None
        runtime, plugin = await reopen(plugin, profile)
        assert not runtime.social.schedule() and await runtime.send_next() is None
        assert len(client.sends) == int(outcome == "timeout") and not sent
        await plugin.terminate()

    asyncio.run(run())


def test_share_obeys_proactive_circuit_breaker(tmp_path, monkeypatch):
    async def run():
        runtime, plugin, profile, _, offset_ns, source = await setup(tmp_path, monkeypatch)
        await create_reading(runtime, monkeypatch, source)
        scripted_http(monkeypatch, [social_decision(True, SHARE_TEXT, "share")])
        assert runtime.social.schedule() and await runtime.run_next()
        assert (await runtime.send_next())["state"] == "submitted"
        second = await create_reading(
            runtime, monkeypatch, source, command_id="cooldown-reading", url="https://example.test/b"
        )
        runtime.delivery.set_proactive_breaker_enabled(True)
        for _ in range(3):
            offset_ns[0] += 1000 * 1_000_000
            runtime.delivery.record_proactive_outcome(
                source["scope"], succeeded=False, reason="PROACTIVE_REJECTED"
            )
        calls = scripted_http(monkeypatch, [social_decision(False, action="retain")])
        assert runtime.delivery.attention.reason(source["scope"], "proactive") == "PROACTIVE_CIRCUIT_OPEN"
        assert runtime.social.schedule() and await runtime.run_next()
        assert not calls and await runtime.send_next() is None
        offset_ns[0] += 305_000 * 1_000_000
        runtime, plugin = await reopen(plugin, profile)
        runtime.delivery.set_proactive_breaker_enabled(True)
        await plugin.ingress_event(ordinary("after-breaker", [], "还有什么发现？"))
        await drain(runtime)
        assert len(calls) == 1 and "https://example.test/b" in json.dumps(calls[0]["messages"])
        assert runtime.repository.connection.execute(
            "SELECT social_state FROM yy_task_candidates WHERE evidence_id=?", (second,)
        ).fetchone()[0] == "retained"
        assert await runtime.send_next() is None
        await plugin.terminate()

    asyncio.run(run())


def test_restart_retires_old_social_share_jobs_and_keeps_same_scope_candidate(tmp_path, monkeypatch):
    async def run():
        runtime, plugin, profile, client, _, source = await setup(tmp_path, monkeypatch)
        result_id = await create_reading(runtime, monkeypatch, source)
        legacy = runtime.scheduler.offer(
            command_id="old-share-job", scope=FRIEND, kind="social_share",
            dedup_key="social-share:legacy", payload_ref=result_id,
            priority=50, due_at=runtime.clock(),
        )
        with runtime.repository.transaction() as conn:
            conn.execute(
                "UPDATE yy_task_candidates SET social_state='queued',social_job_id=? WHERE evidence_id=?",
                (legacy["id"], result_id),
            )
        runtime, plugin = await reopen(plugin, profile)
        db = runtime.repository.connection
        assert db.execute(
            "SELECT state,reason_code FROM yy_jobs WHERE id=?", (legacy["id"],)
        ).fetchone()[:] == ("cancelled", "SOCIAL_ENTRY_RETIRED")
        assert runtime.social.schedule()
        job = db.execute(
            "SELECT id,kind,scope,payload_ref FROM yy_jobs WHERE dedup_key LIKE 'social-result:%'"
        ).fetchone()
        assert job["kind"] == "proactive" and job["scope"] == source["scope"]
        assert job["payload_ref"] == source["id"]
        assert runtime.social.candidate(job["id"])["id"] == result_id
        assert not client.sends and not db.execute("SELECT 1 FROM yy_social_shares").fetchone()
        await plugin.terminate()

    asyncio.run(run())
