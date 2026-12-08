"""Offline acceptance tests for 06 Batch D: group continuation, OneBot native receipts, and image pragmatics."""

from __future__ import annotations

import asyncio
import json
from io import BytesIO
from pathlib import Path
from types import SimpleNamespace

from aiocqhttp.exceptions import ActionFailed
from PIL import Image, ImageDraw

from astrbot.api.message_components import At, File, Image as MsgImage, Plain, Record, Reply
from astrbot.core.message.message_event_result import MessageChain
from astrbot_plugin_yingying_core.adapters.qq_accounts import OneBotIngress
from astrbot_plugin_yingying_core.adapters.qq_event_transport import QQEventTransport
from astrbot_plugin_yingying_core.assembly_plugin import assemble_plugin_mvp0
from astrbot_plugin_yingying_core.contracts import ScopeKey
from astrbot_plugin_yingying_core.delivery import Delivery, Receipt, SpeechRequest
from astrbot_plugin_yingying_core.group_observation import (
    evaluate_inferred_continuation,
    is_reply_to_bot,
    resolve_real_reply_to_bot,
)
from astrbot_plugin_yingying_core.images import OVERVIEW
from astrbot_plugin_yingying_core.memory.evidence import Evidence
from astrbot_plugin_yingying_core.store import Repository
from test_f2_memory_tool import scripted_http
from test_images_m1 import image_fixture, inspect
from test_lifecycle import plugin_class
from test_m3x_qq_native import construct, drain
from test_n1_n2_exploration import tool


class _NativeOneBotClient:
    """Fake numeric CQHttp client capturing ordered OneBot calls and issuing real message IDs."""

    def __init__(self) -> None:
        self.calls: list[dict] = []
        self._seq = 100
        self.fail_on_call_index: dict[int, Exception] = {}
        self.file_returns_id = False

    def _next_id(self) -> int:
        self._seq += 1
        return self._seq

    def _maybe_raise(self) -> None:
        idx = len(self.calls) - 1
        if idx in self.fail_on_call_index:
            raise self.fail_on_call_index[idx]

    async def send_group_msg(self, *, group_id, message, self_id):
        mid = self._next_id()
        self.calls.append(
            {
                "action": "send_group_msg",
                "group_id": group_id,
                "message": message,
                "self_id": self_id,
                "message_id": str(mid),
            }
        )
        self._maybe_raise()
        return {"message_id": mid}

    async def send_private_msg(self, *, user_id, message, self_id):
        mid = self._next_id()
        self.calls.append(
            {
                "action": "send_private_msg",
                "user_id": user_id,
                "message": message,
                "self_id": self_id,
                "message_id": str(mid),
            }
        )
        self._maybe_raise()
        return {"message_id": mid}

    async def upload_group_file(self, *, group_id, file, name="", self_id=0):
        mid = self._next_id() if self.file_returns_id else None
        self.calls.append(
            {
                "action": "upload_group_file",
                "group_id": group_id,
                "file": file,
                "name": name,
                "self_id": self_id,
                "message_id": str(mid) if mid is not None else None,
            }
        )
        self._maybe_raise()
        return {"message_id": mid} if mid is not None else {}

    async def upload_private_file(self, *, user_id, file, name="", self_id=0):
        mid = self._next_id() if self.file_returns_id else None
        self.calls.append(
            {
                "action": "upload_private_file",
                "user_id": user_id,
                "file": file,
                "name": name,
                "self_id": self_id,
                "message_id": str(mid) if mid is not None else None,
            }
        )
        self._maybe_raise()
        return {"message_id": mid} if mid is not None else {}

    async def send_group_forward_msg(self, *, group_id, messages, self_id):
        mid = self._next_id()
        self.calls.append(
            {
                "action": "send_group_forward_msg",
                "group_id": group_id,
                "messages": messages,
                "self_id": self_id,
                "message_id": str(mid),
            }
        )
        self._maybe_raise()
        return {"message_id": mid}

    async def send_private_forward_msg(self, *, user_id, messages, self_id):
        mid = self._next_id()
        self.calls.append(
            {
                "action": "send_private_forward_msg",
                "user_id": user_id,
                "messages": messages,
                "self_id": self_id,
                "message_id": str(mid),
            }
        )
        self._maybe_raise()
        return {"message_id": mid}


def _numeric_onebot_event(
    client,
    message_id: str,
    fallback_sends: list,
    *,
    bot_id: str = "1008611",
    group_id: str = "888001",
    actor: str = "20001",
    sender_name: str = "群友甲",
    text: str = "你好",
    directed: bool = False,
    reply_to: str | None = None,
    reply_to_self: bool = False,
    parts: list | None = None,
    private: bool = False,
):
    chain: list = list(parts or [])
    if not chain:
        if reply_to is not None:
            reply_sender = bot_id if reply_to_self else ""
            chain.append(type("Reply", (), {"id": reply_to, "sender_id": reply_sender})())
        if text:
            chain.append(type("Plain", (), {"text": text})())
        if directed and not private:
            chain.append(type("At", (), {"qq": bot_id})())

    async def send(self, value):
        fallback_sends.append((message_id, value))

    cls = type(
        "AiocqhttpMessageEvent",
        (),
        {
            "__module__": "astrbot.core.platform.sources.aiocqhttp.aiocqhttp_message_event",
            "get_platform_id": lambda s: "napcat",
            "get_self_id": lambda s: bot_id,
            "get_sender_id": lambda s: actor,
            "get_sender_name": lambda s: sender_name,
            "get_group_id": lambda s: "" if private else group_id,
            "get_message_type": lambda s: SimpleNamespace(
                name="FRIEND_MESSAGE" if private else "GROUP_MESSAGE"
            ),
            "get_messages": lambda s: list(chain),
            "get_message_str": lambda s: text,
            "message_obj": SimpleNamespace(
                message_id=message_id,
                raw_message={"sub_type": "friend"} if private else {},
            ),
            "bot": client,
            "send": send,
            "is_stopped": lambda s: False,
            "stop_event": lambda s: setattr(s, "stopped", True),
            "set_extra": lambda s, k, v: None,
        },
    )
    obj = cls()
    obj.stopped = False
    return obj


async def _setup_numeric_napcat(
    tmp_path: Path,
    monkeypatch,
    *,
    bot_id: str = "1008611",
    groups: tuple[str, ...] = ("888001", "888002"),
    m4_groups: tuple[str, ...] = ("888001", "888002"),
    profile_extra: dict | None = None,
    unlimited: bool = False,
    vision: bool = False,
    memory: bool = True,
):
    prepared, _, _, _, official = construct(
        tmp_path, monkeypatch, m4_groups=("group-456",), unlimited=unlimited
    )
    now_holder = [prepared.clock()]
    await prepared.close()
    profile_path = tmp_path / "profile.json"
    data = json.loads(profile_path.read_text(encoding="utf-8"))
    data["memory_enabled"] = memory
    data["memory_maintenance_limit"] = 10000 if memory else 0
    data["additional_qq_accounts"] = [
        {
            "platform_instance": "napcat",
            "self_account": bot_id,
            "groups": list(groups),
            "m4_groups": list(m4_groups),
        }
    ]
    if vision:
        conn_doc = json.loads((tmp_path / "connection").read_text(encoding="utf-8"))
        conn_doc.update(provider_id="vision-provider", model="vision-fixture")
        vision_path = tmp_path / "vision"
        vision_path.write_text(json.dumps(conn_doc), encoding="utf-8")
        data["vision"] = {
            "provider_id": "vision-provider",
            "model": "vision-fixture",
            "connection_path": str(vision_path),
        }
    if profile_extra:
        data.update(profile_extra)
    profile_path.write_text(json.dumps(data), encoding="utf-8")

    client = _NativeOneBotClient()
    platform = type(
        "AiocqhttpAdapter",
        (),
        {
            "__module__": "astrbot.core.platform.sources.aiocqhttp.aiocqhttp_platform_adapter",
            "get_client": lambda s: client,
            "meta": lambda s: SimpleNamespace(id="napcat"),
        },
    )()
    context = SimpleNamespace(
        get_platform_inst=lambda name: {"official": official, "napcat": platform}.get(name),
        send_message=lambda *a: True,
        get_config=lambda: {},
    )

    async def reopen():
        rt, binding, deletions, probe = assemble_plugin_mvp0(context, profile_path)
        rt.clock = lambda: now_holder[0]
        rt.delivery.clock = rt.clock
        rt.delivery.attention.clock = rt.clock
        rt.ingress.clock = rt.clock
        rt.scheduler.clock = rt.clock
        rt.evidence.clock = rt.clock
        rt.transport.registry.clock = rt.clock
        plg = plugin_class()(context, {"enabled": True})
        plg.bind_runtime(rt, binding, deletion_manifest=deletions, legacy_writer_probe=probe)
        await plg.initialize()
        rt.background.cancel()
        await asyncio.gather(rt.background, return_exceptions=True)
        return rt, plg

    runtime, plugin = await reopen()
    return runtime, plugin, client, now_holder, reopen


async def _drain_all(runtime, now_holder: list[int]) -> None:
    now_holder[0] += 500
    while True:
        await drain(runtime)
        pending = runtime.repository.connection.execute(
            "SELECT MIN(due_at) FROM yy_jobs WHERE state='pending'"
        ).fetchone()[0]
        if pending is None or int(pending) <= now_holder[0]:
            break
        now_holder[0] = int(pending) + 10


def test_migration_064_to_067_and_idempotency(tmp_path: Path):
    migrations_dir = Path(__file__).resolve().parent.parent / "migrations"
    all_sql = sorted(migrations_dir.glob("*.sql"))
    assert len(all_sql) == 70

    pre_065 = tmp_path / "pre_065"
    pre_065.mkdir()
    for f in all_sql[:64]:
        (pre_065 / f.name).write_text(f.read_text(encoding="utf-8"), encoding="utf-8")

    repo = Repository(tmp_path / "upgrade_067.sqlite3")
    try:
        repo.migrate(now_ms=1000, directory=pre_065)
        before = dict(
            repo.connection.execute("SELECT version, checksum FROM yy_schema_migrations").fetchall()
        )
        assert len(before) == 64

        repo.migrate(now_ms=2000)
        repo.migrate(now_ms=3000)
        after = dict(
            repo.connection.execute("SELECT version, checksum FROM yy_schema_migrations").fetchall()
        )
        assert len(after) == 70
        assert all(after[k] == v for k, v in before.items())
        assert [
            row[0]
            for row in repo.connection.execute(
                "SELECT version FROM yy_schema_migrations WHERE version>=64 ORDER BY version"
            )
        ] == [64, 65, 66, 67, 68, 69, 70]
        tables = {
            r[0]
            for r in repo.connection.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()
        }
        assert {"yy_outbound_message_ids", "yy_group_continuation_chains"} <= tables
        assert repo.connection.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
        assert repo.connection.execute("PRAGMA foreign_key_check").fetchall() == []
    finally:
        repo.close()


def test_real_reply_beyond_5min_cooldown_sampling_and_followup_silence(tmp_path: Path, monkeypatch):
    async def run():
        runtime, plugin, client, now, _ = await _setup_numeric_napcat(
            tmp_path,
            monkeypatch,
        )
        db = runtime.repository.connection
        scope = "napcat/1008611/group/888001"
        fallback: list = []

        # 1. Proactive group observation -> Yingying chimes in, real OneBot message_id captured ("101")
        scripted_http(
            monkeypatch,
            [{"role": "assistant", "content": json.dumps({"speak": True, "text": "黑神话这个 boss 设计确实狠"})}],
        )
        ev_ambient = _numeric_onebot_event(
            client, "in-1", fallback, actor="20001", text="刚打完黑神话第四回，这 boss 太离谱了", directed=False
        )
        await plugin.ingress_event(ev_ambient)
        await _drain_all(runtime, now)
        s1 = await runtime.send_next()
        assert s1["state"] == "submitted"
        assert not fallback and len(client.calls) == 1
        assert client.calls[0]["action"] == "send_group_msg"
        assert db.execute("SELECT message_id FROM yy_speeches WHERE id=?", (s1["id"],)).fetchone()[0] == "101"
        assert db.execute(
            "SELECT message_id, state FROM yy_outbound_message_ids WHERE scope=? AND message_id='101'",
            (scope,),
        ).fetchone()[:] == ("101", "submitted")

        # Advance 6 minutes (> 5-min window) -> no artificial social cooldown; real reply promotes cleanly
        now[0] += 360_000
        assert runtime.delivery.attention.reason(scope, "proactive") is None

        calls_reply = scripted_http(
            monkeypatch,
            [{"role": "assistant", "content": "主要得抓它二阶段跃起前的破防窗口。"}],
        )
        ev_real_reply = _numeric_onebot_event(
            client,
            "in-2",
            fallback,
            actor="20001",
            text="具体怎么破防比较稳？",
            directed=False,
            reply_to="101",
            reply_to_self=False,
        )
        await plugin.ingress_event(ev_real_reply)
        assert ev_real_reply.stopped
        # Must be promoted to directed=1 on ingress
        assert db.execute(
            "SELECT r.directed FROM yy_input_routes r JOIN yy_evidence e ON e.id=r.evidence_id WHERE e.external_id='in-2'"
        ).fetchone()[0] == 1
        await _drain_all(runtime, now)
        s2 = await runtime.send_next()
        assert s2["state"] == "submitted"
        assert len(calls_reply) == 1
        assert "引用了你之前的发言" in json.dumps(calls_reply[0]["messages"], ensure_ascii=False)
        assert client.calls[1]["message"][0] == {"type": "text", "data": {"text": "主要得抓它二阶段跃起前的破防窗口。"}}
        assert db.execute("SELECT message_id FROM yy_speeches WHERE id=?", (s2["id"],)).fetchone()[0] == "102"

        # 3. Member quotes "102" briefly cleanly concluding topic -> Yingying can choose silence
        now[0] += 10_000
        calls_silent = scripted_http(
            monkeypatch,
            [{"role": "assistant", "content": json.dumps({"speak": False, "text": ""})}],
        )
        await plugin.ingress_event(
            _numeric_onebot_event(
                client, "in-3", fallback, actor="20001", text="明白了先去试试", directed=False, reply_to="102"
            )
        )
        await _drain_all(runtime, now)
        assert len(calls_silent) == 1
        assert await runtime.send_next() is None
        assert db.execute(
            "SELECT state, reason_code FROM yy_jobs j JOIN yy_evidence e ON e.id=j.payload_ref WHERE e.external_id='in-3'"
        ).fetchone()[:] == ("completed", "DIRECT_REPLY_SILENT")

        # 4. Follow-up question after silence quoting "102" -> speaks normally
        now[0] += 20_000
        scripted_http(
            monkeypatch,
            [{"role": "assistant", "content": "记得留一格棍势打反手就行。"}],
        )
        await plugin.ingress_event(
            _numeric_onebot_event(
                client, "in-4", fallback, actor="20001", text="对了定身术留一阶段还是二阶段？", directed=False, reply_to="102"
            )
        )
        await _drain_all(runtime, now)
        s4 = await runtime.send_next()
        assert s4["state"] == "submitted"
        assert len(client.calls) == 3 and client.calls[2]["message_id"] == "103"

        await plugin.terminate()

    asyncio.run(run())


def test_inferred_continuation_cap_quotas_restart_and_negative_isolation(tmp_path: Path, monkeypatch):
    async def run():
        runtime, plugin, client, now, reopen = await _setup_numeric_napcat(
            tmp_path,
            monkeypatch,
        )
        db = runtime.repository.connection
        scope = "napcat/1008611/group/888001"
        other_group_scope = "napcat/1008611/group/888002"
        fallback: list = []

        # 0. Self-echo (sender == bot_id) must be ignored cleanly at ingress
        echo = _numeric_onebot_event(client, "self-echo", fallback, actor="1008611", text="我自己的回声", directed=True)
        await plugin.ingress_event(echo)
        assert not db.execute("SELECT 1 FROM yy_evidence WHERE external_id='self-echo'").fetchone()

        # 1. Lone proactive chime-in: relevant follow-up enters decision without artificial throttles
        scripted_http(
            monkeypatch,
            [{"role": "assistant", "content": json.dumps({"speak": True, "text": "听起来挺热闹的，关于副本机制我也略知一二"})}],
        )
        await plugin.ingress_event(
            _numeric_onebot_event(client, "lone-1", fallback, actor="20001", text="副本机制真难打", directed=False)
        )
        await _drain_all(runtime, now)
        assert (await runtime.send_next())["state"] == "submitted"
        now[0] += 5_000
        calls_first = scripted_http(
            monkeypatch,
            [{"role": "assistant", "content": json.dumps({"speak": False, "text": ""})}],
        )
        await plugin.ingress_event(
            _numeric_onebot_event(client, "lone-2", fallback, actor="20001", text="那个副本机制具体在哪卡", directed=False)
        )
        await _drain_all(runtime, now)
        assert len(calls_first) == 1
        assert await runtime.send_next() is None

        # 2. Establish real prior round-trip via direct message ("direct" speech 102)
        now[0] += 1_250_000
        scripted_http(monkeypatch, [{"role": "assistant", "content": "黑神话二周目有新法术，副本打法也会变。"}])
        await plugin.ingress_event(
            _numeric_onebot_event(client, "dir-1", fallback, actor="20001", text="黑神话二周目有什么区别？", directed=True)
        )
        await _drain_all(runtime, now)
        s_dir = await runtime.send_next()
        assert s_dir["state"] == "submitted"

        # 2a. Unrelated topic fails inferred continuation (enters ordinary batch & model stays silent); other participant on-topic matches continuation
        now[0] += 10_000
        calls_unrel = scripted_http(
            monkeypatch,
            [{"role": "assistant", "content": json.dumps({"speak": False, "text": ""})}],
        )
        await plugin.ingress_event(
            _numeric_onebot_event(client, "unrel-1", fallback, actor="20001", text="今晚大家准备吃牛肉火锅还是烧烤啊", directed=False)
        )
        await _drain_all(runtime, now)
        assert len(calls_unrel) == 1
        assert db.execute(
            "SELECT j.dedup_key FROM yy_jobs j JOIN yy_evidence e ON e.id=j.payload_ref WHERE e.external_id='unrel-1'"
        ).fetchone()[0].startswith("continuation:") is False
        calls_other = scripted_http(
            monkeypatch,
            [{"role": "assistant", "content": json.dumps({"speak": False, "text": ""})}],
        )
        await plugin.ingress_event(
            _numeric_onebot_event(client, "other-user", fallback, actor="20002", text="黑神话二周目很难吗", directed=False)
        )
        await _drain_all(runtime, now)
        assert len(calls_other) == 1
        assert db.execute(
            "SELECT j.dedup_key FROM yy_jobs j JOIN yy_evidence e ON e.id=j.payload_ref WHERE e.external_id='other-user'"
        ).fetchone()[0].startswith("continuation:")

        # 2b. Same participant unquoted on-topic follow-up #1 -> allowed, Yingying stays silent
        now[0] += 10_000
        c1 = scripted_http(
            monkeypatch,
            [{"role": "assistant", "content": json.dumps({"speak": False, "text": ""})}],
        )
        await plugin.ingress_event(
            _numeric_onebot_event(client, "cont-1", fallback, actor="20001", text="二周目那个新法术强度够吗", directed=False)
        )
        await _drain_all(runtime, now)
        assert len(c1) == 1
        assert await runtime.send_next() is None

        # 2c. Reopen runtime (restart!) and send 2nd on-topic follow-up -> allowed, speaks!
        await plugin.terminate()
        runtime, plugin = await reopen()
        db = runtime.repository.connection
        now[0] += 15_000
        c2 = scripted_http(
            monkeypatch,
            [{"role": "assistant", "content": json.dumps({"speak": True, "text": "二周目新法术打群怪挺好用的。"})}],
        )
        await plugin.ingress_event(
            _numeric_onebot_event(client, "cont-2", fallback, actor="20001", text="二周目法术耗蓝高不高呀", directed=False)
        )
        await _drain_all(runtime, now)
        assert len(c2) == 1
        assert (await runtime.send_next())["state"] == "submitted"

        # 2d. 3rd unquoted on-topic follow-up within 5 min -> allowed without hourly/view cap blocks
        now[0] += 15_000
        c3 = scripted_http(
            monkeypatch,
            [{"role": "assistant", "content": json.dumps({"speak": False, "text": ""})}],
        )
        await plugin.ingress_event(
            _numeric_onebot_event(client, "cont-3", fallback, actor="20001", text="那二周目新法术打精英怪也强吗", directed=False)
        )
        await _drain_all(runtime, now)
        assert len(c3) == 1
        assert db.execute(
            "SELECT reason_code FROM yy_jobs j JOIN yy_evidence e ON e.id=j.payload_ref WHERE e.external_id='cont-3'"
        ).fetchone()[0] in ("COMPLETED", "PROACTIVE_SILENT")

        # 3. Subsequent proactive question enters decision (no hourly quota block under 07 Batch B)
        c4 = scripted_http(
            monkeypatch,
            [{"role": "assistant", "content": json.dumps({"speak": False, "text": ""})}],
        )
        ev_quota = _numeric_onebot_event(
            client, "cont-quota", fallback, actor="20001", text="二周目法术冷却几秒", directed=False
        )
        await plugin.ingress_event(ev_quota)
        await _drain_all(runtime, now)
        assert len(c4) == 1
        assert db.execute(
            "SELECT reason_code FROM yy_jobs j JOIN yy_evidence e ON e.id=j.payload_ref WHERE e.external_id='cont-quota'"
        ).fetchone()[0] in ("COMPLETED", "PROACTIVE_SILENT")

        # 4. Short-window duplicate-reply coalescing vs fresh follow-up question
        now[0] += 5_000
        calls_coal = scripted_http(
            monkeypatch,
            [{"role": "assistant", "content": "反手斩后摇略大，注意翻滚取消。"}],
        )
        await plugin.ingress_event(
            _numeric_onebot_event(client, "dup-q1", fallback, actor="20001", text="法术打精英好用吗", reply_to="102", directed=False)
        )
        now[0] += 2_000
        await plugin.ingress_event(
            _numeric_onebot_event(client, "dup-q2", fallback, actor="20001", text="法术打精英好用吗？", reply_to="102", directed=False)
        )
        await _drain_all(runtime, now)
        assert len(calls_coal) == 1
        assert db.execute(
            "SELECT reason_code FROM yy_jobs j JOIN yy_evidence e ON e.id=j.payload_ref WHERE e.external_id='dup-q1'"
        ).fetchone()[0] == "DUPLICATE_REPLY_COALESCED"
        assert (await runtime.send_next())["state"] == "submitted"

        # New different follow-up quoting the same "102" runs as a fresh directed turn
        now[0] += 2_000
        calls_new = scripted_http(monkeypatch, [{"role": "assistant", "content": "搭配聚形散气最稳。"}])
        await plugin.ingress_event(
            _numeric_onebot_event(client, "dup-q3", fallback, actor="20001", text="那配什么身法更好？", reply_to="102", directed=False)
        )
        await _drain_all(runtime, now)
        assert len(calls_new) == 1
        assert (await runtime.send_next())["state"] == "submitted"

        # 5. Cross-scope, bot-sender, missing outbound ID, and retracted target rejections
        assert resolve_real_reply_to_bot(db, other_group_scope, reply_to="102", reply_to_self=False)["matched"] is False
        assert resolve_real_reply_to_bot(db, scope, reply_to="102", reply_to_self=True, actor_kind="bot", actor_id="999")["matched"] is False
        assert resolve_real_reply_to_bot(db, scope, reply_to="unknown-id", reply_to_self=False)["reason"] == "MISSING_OUTBOUND_ID"

        dir_ev = db.execute("SELECT id, revision, scope FROM yy_evidence WHERE external_id='dir-1'").fetchone()
        await Evidence(runtime.repository, runtime.clock).tombstone_roots(
            command_id="retract-dir-1",
            scope=dir_ev["scope"],
            roots=((dir_ev["id"], dir_ev["revision"]),),
        )
        assert resolve_real_reply_to_bot(db, scope, reply_to="102", reply_to_self=True)["reason"] == "TARGET_RETRACTED"

        await plugin.terminate()

    asyncio.run(run())


def test_napcat_native_onebot_components_order_receipts_and_partial_send(tmp_path: Path, monkeypatch):
    async def run():
        runtime, plugin, client, now, _ = await _setup_numeric_napcat(tmp_path, monkeypatch, unlimited=True)
        db = runtime.repository.connection
        scope = "napcat/1008611/group/888001"
        fallback: list = []

        # Create real image, voice, and file assets on disk
        img_file = tmp_path / "sticker.png"
        Image.new("RGB", (8, 8), (120, 40, 200)).save(img_file, format="PNG")
        rec_file = tmp_path / "voice.amr"
        rec_file.write_bytes(b"#!AMR\n\x00\x01\x02")
        doc_file = tmp_path / "notes.txt"
        doc_file.write_text("mixed chain document", encoding="utf-8")

        async def _send_claim_chain(tag: str, chain_obj, *, purpose: str = "direct"):
            ev = _numeric_onebot_event(
                client,
                f"in-{tag}",
                fallback,
                actor="20001",
                text=f"触发 {tag}",
                directed=(purpose == "direct"),
            )
            scripted_http(
                monkeypatch,
                [{"role": "assistant", "content": json.dumps({"speak": True, "text": f"回复 {tag}"}) if purpose == "proactive" else f"回复 {tag}"}],
            )
            await plugin.ingress_event(ev)
            await _drain_all(runtime, now)
            runtime.transport.chain_factory = lambda _text, obj=chain_obj: obj
            return await runtime.send_next()

        # 1. Standard mixed segments (Reply + At + Plain + Image + Record) in exact order
        chain1 = MessageChain(
            chain=[
                Reply(id="in-1"),
                At(qq="20001"),
                Plain(text="收到啦"),
                MsgImage.fromFileSystem(str(img_file)),
                Record.fromFileSystem(str(rec_file)),
            ]
        )
        res1 = await _send_claim_chain("std", chain1, purpose="direct")
        assert res1["state"] == "submitted"
        assert not fallback and len(client.calls) == 1
        sent_types = [seg["type"] for seg in client.calls[0]["message"]]
        assert sent_types[:4] == ["reply", "at", "text", "text"]
        assert sent_types[4:] == ["image", "record"]
        assert client.calls[0]["message"][3]["data"]["text"] == "收到啦"
        mid1 = client.calls[0]["message_id"]
        assert db.execute("SELECT message_id FROM yy_speeches WHERE id=?", (res1["id"],)).fetchone()[0] == mid1

        # 2. Mixed chain with File inside: [Plain -> File -> Plain] flushes step-by-step in real order, records multiple IDs
        client.file_returns_id = True
        chain2 = MessageChain(
            chain=[
                Reply(id="in-mixed"),
                At(qq="20001"),
                Plain(text="先看前半句"),
                File(name="notes.txt", file=str(doc_file)),
                Plain(text="这是文件后的尾句"),
            ]
        )
        calls_before = len(client.calls)
        res2 = await _send_claim_chain("mixed", chain2, purpose="proactive")
        assert res2["state"] == "submitted"
        new_calls = client.calls[calls_before:]
        assert [c["action"] for c in new_calls] == [
            "send_group_msg",
            "upload_group_file",
            "send_group_msg",
        ]
        assert [s["type"] for s in new_calls[0]["message"]][:3] == ["reply", "at", "text"]
        assert new_calls[0]["message"][-1]["data"]["text"] == "先看前半句"
        assert new_calls[1]["name"] == "notes.txt"
        assert new_calls[2]["message"] == [{"type": "text", "data": {"text": "这是文件后的尾句"}}]
        all_mid2 = [
            r[0]
            for r in db.execute(
                "SELECT message_id FROM yy_outbound_message_ids WHERE speech_id=? ORDER BY step_no",
                (res2["id"],),
            ).fetchall()
        ]
        assert all_mid2 == [c["message_id"] for c in new_calls]
        # Replying to ANY segment's real ID (even the 3rd trailing message!) resolves as real reply to bot
        assert resolve_real_reply_to_bot(db, scope, reply_to=all_mid2[2], reply_to_self=False)["matched"] is True

        # 3. File-only send where host returns {} (no message_id) stays submitted with NULL message_id (never faked)
        client.file_returns_id = False
        chain_file_only = MessageChain(chain=[File(name="notes.txt", file=str(doc_file))])
        res3 = await _send_claim_chain("file-noid", chain_file_only, purpose="direct")
        assert res3["state"] == "submitted"
        assert db.execute("SELECT message_id FROM yy_speeches WHERE id=?", (res3["id"],)).fetchone()[0] is None

        # 4. Partial-send anti-duplication: step 0 sends message ("mid"), step 1 upload_group_file times out -> uncertain, ZERO event.send fallback!
        client.fail_on_call_index[len(client.calls) + 1] = TimeoutError("file upload timed out")
        chain_partial = MessageChain(
            chain=[Plain(text="第一段已出"), File(name="notes.txt", file=str(doc_file))]
        )
        res4 = await _send_claim_chain("partial", chain_partial, purpose="direct")
        assert res4["state"] == "uncertain"
        assert not fallback
        assert db.execute("SELECT state FROM yy_speeches WHERE id=?", (res4["id"],)).fetchone()[0] == "uncertain"
        assert db.execute(
            "SELECT state FROM yy_outbound_message_ids WHERE speech_id=?",
            (res4["id"],),
        ).fetchone()[0] == "uncertain"

        # 5. Step-0 ActionFailed -> not_applied ('failed'), ZERO event.send fallback!
        client.fail_on_call_index.clear()
        client.fail_on_call_index[len(client.calls)] = ActionFailed(1200)
        res5 = await _send_claim_chain("rejected", MessageChain(chain=[Plain(text="拒收测试")]), purpose="direct")
        assert res5["state"] == "failed"
        assert not fallback

        await plugin.terminate()

    asyncio.run(run())


def test_image_clues_first_news_replay_and_static_gif_pragmatics(tmp_path: Path, monkeypatch):
    async def run():
        runtime, plugin, client, now, _ = await _setup_numeric_napcat(
            tmp_path, monkeypatch, unlimited=True, vision=True, memory=True
        )
        db = runtime.repository.connection
        fallback: list = []

        # Local resolver stub
        img_comp, _, _ = image_fixture(tmp_path / "sticker_banter.png", monkeypatch)
        news_path = tmp_path / "news_big.png"
        Image.new("RGB", (800, 1280), (15, 30, 50)).save(news_path, format="PNG")
        news_comp = type(img_comp)()
        news_comp.file = str(news_path)

        gif_path = tmp_path / "mood.gif"
        frames = [Image.new("RGB", (120, 120), (30 + i * 10, 40, 90)) for i in range(6)]
        frames[0].save(gif_path, save_all=True, append_images=frames[1:], duration=[80] * 6, loop=0)
        gif_comp = type(img_comp)()
        gif_comp.file = str(gif_path)

        # 1. Unobserved historical news screenshot arrives -> 0 vision calls at packaging!
        calls_news_in = scripted_http(monkeypatch, [{"role": "assistant", "content": "先记下你发的这张图。"}])
        await plugin.ingress_event(
            _numeric_onebot_event(
                client,
                "news-1",
                fallback,
                actor="20001",
                text="刚保存一张黑基督新闻截图",
                directed=True,
                parts=[type("At", (), {"qq": "1008611"})(), type("Plain", (), {"text": "刚保存一张黑基督新闻截图"})(), news_comp],
            )
        )
        await drain(runtime)
        await runtime.send_next()
        assert db.execute("SELECT COUNT(*) FROM yy_model_calls WHERE profile='m1-vision-v1'").fetchone()[0] == 0
        assert calls_news_in[0]["tools"]
        clue_news = "\n".join(
            m["content"] for m in calls_news_in[0]["messages"] if isinstance(m.get("content"), str)
        )
        assert "unobserved" in clue_news and '"likely_screenshot": true' in clue_news
        news_img_id = db.execute(
            "SELECT i.id FROM yy_images i JOIN yy_evidence e ON e.id=i.evidence_id WHERE e.external_id='news-1'"
        ).fetchone()[0]

        # Push news-1 out of 8-message window
        for idx in range(10):
            await plugin.ingress_event(
                _numeric_onebot_event(client, f"pad-{idx}", fallback, actor="20002", text=f"群友闲聊第 {idx} 句", directed=False)
            )
        db.execute("UPDATE yy_jobs SET state='cancelled' WHERE state='pending'")

        # 2. Batch A old-image replay: search -> unobserved -> inspect_image(news_img_id) -> 1 vision call -> local hit next turn = 0 vision calls
        calls_find = scripted_http(
            monkeypatch,
            [
                tool("search_chat_images", "query", "黑基督", "s-img"),
                inspect(news_img_id, question="新闻标题写了什么？"),
                {"role": "assistant", "content": "标题写的是危地马拉黑基督圣像年度游行。"},
                {"role": "assistant", "content": "那张新闻图写的是危地马拉黑基督圣像游行。"},
            ],
        )
        await plugin.ingress_event(
            _numeric_onebot_event(client, "ask-news", fallback, actor="20001", text="我前面发的那张黑基督图里写的啥", directed=True)
        )
        await drain(runtime)
        await runtime.send_next()
        assert db.execute("SELECT COUNT(*) FROM yy_model_calls WHERE profile='m1-vision-v1'").fetchone()[0] == 1

        # Next query hitting the same local observation triggers ZERO additional vision calls
        calls_local = scripted_http(
            monkeypatch,
            [
                tool("search_chat_images", "query", "黑基督", "s-img-2"),
                {"role": "assistant", "content": "刚查过本地记录，就是危地马拉黑基督圣像游行。"},
            ],
        )
        await plugin.ingress_event(
            _numeric_onebot_event(client, "ask-news-2", fallback, actor="20001", text="再确认下黑基督那图是不是游行", directed=True)
        )
        await drain(runtime)
        await runtime.send_next()
        assert db.execute("SELECT COUNT(*) FROM yy_model_calls WHERE profile='m1-vision-v1'").fetchone()[0] == 1
        assert all(c["model"] != "vision-fixture" for c in calls_local)

        # 3. Static meme & GIF pragmatics across different contexts (banter vs comfort), plus unselected = 0 vision vs explicit "看这张"
        # Turn A: banter / 无语 context with adjacent line & sender line + static meme
        await plugin.ingress_event(
            _numeric_onebot_event(client, "ctx-other", fallback, actor="20002", text="你这波操作直接把锅端走了", directed=False)
        )
        await plugin.ingress_event(
            _numeric_onebot_event(client, "ctx-sender-1", fallback, actor="20001", text="哈哈哈哈我是真的服了", directed=False)
        )
        db.execute("UPDATE yy_jobs SET state='cancelled' WHERE state='pending'")
        calls_static = scripted_http(
            monkeypatch,
            [{"role": "assistant", "content": json.dumps({"speak": True, "text": "你俩这波配合挺喜剧。"})}],
        )
        await plugin.ingress_event(
            _numeric_onebot_event(
                client,
                "meme-banter",
                fallback,
                actor="20001",
                text="",
                directed=False,
                parts=[img_comp],
            )
        )
        await _drain_all(runtime, now)
        await runtime.send_next()
        # Unselected static meme -> STILL only 1 vision call total!
        assert db.execute("SELECT COUNT(*) FROM yy_model_calls WHERE profile='m1-vision-v1'").fetchone()[0] == 1
        static_dump = "\n".join(
            m["content"] for m in calls_static[0]["messages"] if isinstance(m.get("content"), str)
        )
        assert "previous_author_message" in static_dump and "我是真的服了" in static_dump
        assert "adjacent_message" in static_dump and "把锅端走了" in static_dump
        assert all(term in static_dump for term in ("静态表情", "附和", "打趣", "无语", "安慰", "看这张"))

        # Turn B: comfort context + GIF with explicit "看这张" -> triggers on-demand vision (#2)
        await plugin.ingress_event(
            _numeric_onebot_event(client, "ctx-comfort-other", fallback, actor="20002", text="加班到两点还没修完 bug 好难受", directed=False)
        )
        db.execute("UPDATE yy_jobs SET state='cancelled' WHERE state='pending'")
        gif_ev = _numeric_onebot_event(
            client,
            "gif-comfort",
            fallback,
            actor="20001",
            text="看这张抱抱动图安慰你",
            directed=True,
            parts=[type("At", (), {"qq": "1008611"})(), type("Plain", (), {"text": "看这张抱抱动图安慰你"})(), gif_comp],
        )
        await plugin.ingress_event(gif_ev)
        gif_img_id = db.execute(
            "SELECT i.id FROM yy_images i JOIN yy_evidence e ON e.id=i.evidence_id WHERE e.external_id='gif-comfort'"
        ).fetchone()[0]
        calls_gif = scripted_http(
            monkeypatch,
            [
                inspect(gif_img_id, question="动图在做什么动作和情绪？"),
                {"role": "assistant", "content": "小人反复拍肩安慰，气氛偏暖心安慰，角色身份未知"},
                {"role": "assistant", "content": "拍肩这个小动作挺暖的，加班辛苦啦。"},
            ],
        )
        await drain(runtime)
        await runtime.send_next()
        assert db.execute("SELECT COUNT(*) FROM yy_model_calls WHERE profile='m1-vision-v1'").fetchone()[0] == 2
        gif_clue_dump = "\n".join(
            m["content"] for m in calls_gif[0]["messages"] if isinstance(m.get("content"), str)
        )
        assert '"frame_count": 6' in gif_clue_dump and '"is_animated": true' in gif_clue_dump
        assert "加班到两点" in gif_clue_dump

        await plugin.terminate()

    asyncio.run(run())
