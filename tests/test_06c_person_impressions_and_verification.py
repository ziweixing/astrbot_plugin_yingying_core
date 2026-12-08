"""Tests for Batch C: person impressions, split weights, account-first linking & two-column people UI."""

from __future__ import annotations

import asyncio
import hashlib
import json
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

from astrbot_plugin_yingying_core.adapters.host_channels import HostChannelIngress
from astrbot_plugin_yingying_core.adapters.qq_accounts import (
    AccountIngress,
    OneBotIngress,
)
from astrbot_plugin_yingying_core.adapters.qq_event_transport import (
    QQEventRegistry,
    QQEventTransport,
)
from astrbot_plugin_yingying_core.adapters.qq_official_inbound import OfficialQQIngress
from astrbot_plugin_yingying_core.context import Context, ContextRequest
from astrbot_plugin_yingying_core.contracts import Actor, InputEvent, ScopeKey
from astrbot_plugin_yingying_core.ingress import Ingress
from astrbot_plugin_yingying_core.memory.claims import (
    ClaimCandidate,
    Claims,
    ConsolidationBatch,
    Support,
)
from astrbot_plugin_yingying_core.memory.evidence import Evidence
from astrbot_plugin_yingying_core.memory.payloads import Payloads
from astrbot_plugin_yingying_core.memory.person_card import (
    build_other_speakers_hints,
)
from astrbot_plugin_yingying_core.memory.person_impressions import (
    extract_group_observation,
    read_person_impressions,
    record_tentative_impression,
)
from astrbot_plugin_yingying_core.memory.person_weight import (
    DAY_MS,
    compute_person_weight,
)
from astrbot_plugin_yingying_core.memory_reset import reset as reset_memory
from astrbot_plugin_yingying_core.mvp0 import (
    AdminIdentity,
    MVP0Profile,
    QQAccount,
    RegisteredAccount,
)
from astrbot_plugin_yingying_core.people_view import apply_people_operation, read_people
from astrbot_plugin_yingying_core.person import AccountKey, PersonService
from astrbot_plugin_yingying_core.person_verification import (
    has_reliable_private_route,
    initiate_verification_outreach,
)
from astrbot_plugin_yingying_core.runtime import Runtime
from astrbot_plugin_yingying_core.store import Repository, StoreError

NOW_BASE = 1_764_600_000_000
BOT_QQ = "222222"
GROUP_A = f"napcat/{BOT_QQ}/group/100"
GROUP_B = f"napcat/{BOT_QQ}/group/200"
PRIV_NAPCAT = f"napcat/{BOT_QQ}/private/10001"
PRIV_ADMIN = f"napcat/{BOT_QQ}/private/90001"
PRIV_WECHAT = "wechat-main/wx-1/private/wx-user-1"
PRIV_OFFICIAL = "official/app-1/private/openid-1"


def _make_repo(tmp_path: Path, now_ms: int = NOW_BASE):
    repo = Repository(tmp_path / "batch_c.sqlite3")
    repo.migrate(now_ms=now_ms)
    clock_box = [now_ms]

    def clock() -> int:
        return clock_box[0]

    payloads = Payloads(repo, clock)
    ingress = Ingress(repo, clock, payloads=payloads)
    return repo, payloads, ingress, clock, clock_box


def _ingest_msg(
    repo: Repository,
    payloads: Payloads,
    ingress: Ingress,
    *,
    scope: str,
    platform_instance: str,
    account_id: str,
    text: str,
    occurred_at: int,
    ext_id: str,
    directed: bool = False,
    display_name: str | None = None,
    reply_to: str | None = None,
    reply_to_self: bool = False,
    account_row_id: str | None = None,
) -> str:
    ref = payloads.stage(scope=scope, text=text)
    evt = InputEvent(
        command_id=f"cmd:{ext_id}",
        scope=scope,
        kind="message",
        occurred_at=occurred_at,
        actor=Actor(platform_instance=platform_instance, account_id=account_id, kind="member"),
        payload_ref=ref,
        digest=hashlib.sha256(text.encode("utf-8")).hexdigest(),
        external_message_id=ext_id,
    )
    res = asyncio.run(ingress.accept(evt, directed=directed))
    ev_id = res.evidence_id
    with repo.transaction() as conn:
        if display_name is not None or reply_to is not None or reply_to_self:
            conn.execute(
                "INSERT OR REPLACE INTO yy_message_observations"
                "(evidence_id, platform, adapter, display_name, reply_to, reply_to_self) "
                "VALUES(?,?,?,?,?,?)",
                (ev_id, "qq", "aiocqhttp", display_name, reply_to, int(reply_to_self)),
            )
        if account_row_id is not None:
            parsed = ScopeKey.parse(scope)
            conn.execute(
                "INSERT OR IGNORE INTO yy_m3x_scopes VALUES(?,?,?,?,1,'fixture')",
                (scope, "qq", parsed.platform_instance, parsed.bot_account),
            )
            conn.execute(
                "INSERT OR IGNORE INTO yy_m3x_routes VALUES(?,?,?,1,?,?,'passive',NULL,1)",
                (ev_id, scope, account_row_id, ext_id, parsed.conversation_id),
            )
    return ev_id


def _consolidate_fact(
    repo: Repository,
    payloads: Payloads,
    clock,
    *,
    scope: str,
    evidence_id: str,
    subject_id: str,
    aspect: str,
    value: str,
    epistemic: str = "reported",
    salience: int = 65,
):
    wm = repo.connection.execute(
        "SELECT revision, through_seq FROM yy_memory_watermarks WHERE scope=?", (scope,)
    ).fetchone()
    wm_rev = wm["revision"] if wm else 0
    through_seq = wm["through_seq"] if wm else 0
    unconsolidated = tuple(
        r[0]
        for r in repo.connection.execute(
            "SELECT id FROM yy_evidence WHERE scope=? AND status='active' AND ingest_seq>? ORDER BY ingest_seq",
            (scope, through_seq),
        ).fetchall()
    )
    if evidence_id not in unconsolidated:
        unconsolidated = (evidence_id,)
    ev_row = repo.connection.execute(
        "SELECT payload_ref FROM yy_evidence WHERE id=?",
        (evidence_id,),
    ).fetchone()
    raw_text = payloads.read(ev_row["payload_ref"], scope=scope)
    audience = (
        "ordinary_group"
        if ScopeKey.parse(scope).conversation_type == "group"
        else "restricted"
    )
    claims = Claims(repo, clock, payloads.read, emit_proposal_jobs=False)
    quote_span = value if value in raw_text else (raw_text[:20] or value[:10])
    out = asyncio.run(
        claims.consolidate(
            ConsolidationBatch(
                command_id=f"cons:{evidence_id}:{aspect}",
                scope=scope,
                expected_revision=wm_rev,
                evidence_ids=unconsolidated,
                claims=(
                    ClaimCandidate(
                        subject_id=subject_id,
                        aspect=aspect,
                        condition_key="",
                        value=value,
                        importance=salience,
                        audience=audience,
                        support=(Support(evidence_id=evidence_id, quote=quote_span),),
                    ),
                ),
            )
        )
    )
    assert out["claim_ids"], f"claim consolidation rejected: {out}"
    return out


def _make_mvp0_profile(tmp_path: Path, db_path: Path, *, accounts: tuple[RegisteredAccount, ...], admin_identities: tuple[AdminIdentity, ...]) -> MVP0Profile:
    persona = tmp_path / "persona.txt"
    persona.write_text("你是盈盈。", encoding="utf-8")
    deletions = tmp_path / "deletions.json"
    deletions.write_text("[]", encoding="utf-8")
    cutover = tmp_path / "cutover.json"
    cutover.write_text("{}", encoding="utf-8")
    return MVP0Profile(
        version="mvp0-plugin-qq-v1",
        accounts=accounts,
        admin_identities=admin_identities,
        database_path=str(db_path),
        provider_id="p1",
        model="m1",
        use_astrbot=True,
        persona_path=str(persona),
        persona_sha256=hashlib.sha256(persona.read_bytes()).hexdigest(),
        deletion_manifest_path=str(deletions),
        cutover_manifest_path=str(cutover),
        daily_limit=10000,
        memory_enabled=False,
        memory_maintenance_limit=0,
    )


def test_migration_064_to_066_sequential_and_idempotent(tmp_path: Path):
    migrations_dir = Path(__file__).resolve().parent.parent / "migrations"
    all_sql = sorted(migrations_dir.glob("*.sql"))
    assert len(all_sql) == 70
    pre_065 = tmp_path / "pre_065"
    pre_065.mkdir()
    for f in all_sql[:64]:
        (pre_065 / f.name).write_text(f.read_text(encoding="utf-8"), encoding="utf-8")

    db_path = tmp_path / "upgrade_066.sqlite3"
    repo = Repository(db_path)
    try:
        repo.migrate(now_ms=1000, directory=pre_065)
        before_checksums = dict(
            repo.connection.execute("SELECT version, checksum FROM yy_schema_migrations").fetchall()
        )
        assert len(before_checksums) == 64

        repo.migrate(now_ms=2000)
        repo.migrate(now_ms=3000)
        after_checksums = dict(
            repo.connection.execute("SELECT version, checksum FROM yy_schema_migrations").fetchall()
        )
        assert len(after_checksums) == 70
        assert all(after_checksums[k] == v for k, v in before_checksums.items())
        assert [row[0] for row in repo.connection.execute(
            "SELECT version FROM yy_schema_migrations WHERE version>=64 ORDER BY version"
        )] == [64, 65, 66, 67, 68, 69, 70]
        tables = {
            r[0]
            for r in repo.connection.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()
        }
        assert {
            "yy_person_impressions",
            "yy_person_impression_sources",
            "yy_person_verification_outreach",
        } <= tables
        assert repo.connection.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
        assert repo.connection.execute("PRAGMA foreign_key_check").fetchall() == []
    finally:
        repo.close()


def test_overheard_only_cap_dedup_direct_growth_and_impression_invalidation(tmp_path: Path):
    repo, payloads, ingress, clock, clock_box = _make_repo(tmp_path)
    try:
        lurker = "napcat/20001"
        lurker_ev_ids = []
        for day_idx in range(10):
            ts = NOW_BASE - (9 - day_idx) * DAY_MS
            clock_box[0] = ts
            for msg_idx in range(3):
                ev_id = _ingest_msg(
                    repo,
                    payloads,
                    ingress,
                    scope=GROUP_A,
                    platform_instance="napcat",
                    account_id="20001",
                    text=f"今天又在肝燕云十人本和配装，顺便喝咖啡 #{day_idx}-{msg_idx}",
                    occurred_at=ts + msg_idx * 1000,
                    ext_id=f"lurk-{day_idx}-{msg_idx}",
                    directed=False,
                    display_name="高活跃路人",
                )
                lurker_ev_ids.append(ev_id)

        w_lurker = compute_person_weight(
            repo.connection, scope=GROUP_A, subject_id=lurker, now_ms=clock(), persist=True
        )
        assert w_lurker["band"] in {"stranger", "acquaintance"}
        assert w_lurker["score"] <= 24.0
        assert w_lurker["stats"]["direct_messages"] == 0
        assert w_lurker["stats"]["overheard_messages"] == 30
        assert w_lurker["stats"]["has_direct_interaction"] is False
        assert w_lurker["stats"]["interaction_mode"] == "overheard_only"

        with pytest.raises(StoreError, match="DIRECT_INTERACTION_REQUIRED"):
            record_tentative_impression(
                repo,
                clock,
                scope=GROUP_A,
                subject_id=lurker,
                summary="好像是个很熟的咖啡搭子",
                source_evidence_ids=[lurker_ev_ids[-1]],
            )

        with repo.transaction() as conn:
            obs = extract_group_observation(
                conn, scope=GROUP_A, subject_id=lurker, now_ms=clock(), persist=True
            )
        assert obs is not None
        assert "在本群见过" in obs["summary"]
        assert "常聊：" in obs["summary"]

        ctx = Context(repo, clock)
        packet = ctx.build(
            ContextRequest(
                purpose="chat",
                scope=GROUP_A,
                actor=Actor(platform_instance="napcat", account_id="20001", kind="member"),
                topic="十人本",
                input_cap=8000,
                persona_version="v1",
                system_prompt="你是盈盈。",
                state_revision=0,
                current_message={"role": "user", "content": "十人本怎么打"},
            ),
            include_memory=True,
            include_cards=True,
            person_card_enabled=True,
            speaker_label="高活跃路人",
        )
        user_text = "\n".join(m["content"] for m in packet.messages if m["role"] == "user")
        assert "<person_memory>" in user_text
        assert "群内观察" in user_text
        assert "盈盈看法（暂定）" not in user_text

        friend = "napcat/20002"
        first_direct = None
        for d in range(5):
            ts = NOW_BASE - (4 - d) * DAY_MS + 5000
            clock_box[0] = ts
            ev_d = _ingest_msg(
                repo,
                payloads,
                ingress,
                scope=GROUP_A,
                platform_instance="napcat",
                account_id="20002",
                text=f"盈盈，我平时玩无名剑法，帮我看看明天燕云活动第 {d} 关怎么打",
                occurred_at=ts,
                ext_id=f"direct-{d}",
                directed=True,
                reply_to_self=(d == 0),
                display_name="熟人阿木",
            )
            if d == 0:
                first_direct = ev_d
                with repo.transaction() as conn:
                    conn.execute(
                        "INSERT INTO yy_speeches VALUES(?,1,?,?,?,'ingress:' || ?,'direct','tref','confirmed',1,?,NULL,'[]',NULL)",
                        (f"sp-dedup-{d}", ts, ts + 10, GROUP_A, ev_d, ts + 60000),
                    )
        _consolidate_fact(
            repo, payloads, clock, scope=GROUP_A, evidence_id=first_direct, subject_id=friend, aspect="职业", value="玩无名剑法"
        )
        w_friend = compute_person_weight(
            repo.connection, scope=GROUP_A, subject_id=friend, now_ms=clock(), persist=True
        )
        assert w_friend["stats"]["direct_messages"] == 5
        assert w_friend["stats"]["direct_days"] == 5
        assert w_friend["stats"]["has_direct_interaction"] is True
        assert w_friend["score"] >= 25.0
        assert w_friend["band"] in {"familiar", "close", "intimate", "imprint"}

        imp = record_tentative_impression(
            repo,
            clock,
            scope=GROUP_A,
            subject_id=friend,
            summary="平时很有礼貌，问配装也很耐心",
            source_evidence_ids=[first_direct],
            topics=("燕云", "无名剑法"),
        )
        assert imp["status"] == "active"

        packet_friend = ctx.build(
            ContextRequest(
                purpose="chat",
                scope=GROUP_A,
                actor=Actor(platform_instance="napcat", account_id="20002", kind="member"),
                topic="配装",
                input_cap=8000,
                persona_version="v1",
                system_prompt="你是盈盈。",
                state_revision=0,
                current_message={"role": "user", "content": "配装怎么样"},
            ),
            include_memory=True,
            include_cards=True,
            person_card_enabled=True,
            speaker_label="熟人阿木",
        )
        friend_text = "\n".join(m["content"] for m in packet_friend.messages if m["role"] == "user")
        assert "已知事实：" in friend_text and "玩无名剑法" in friend_text
        assert "盈盈看法（暂定）：" in friend_text and "问配装也很耐心" in friend_text

        asyncio.run(
            Evidence(repo, clock).tombstone(
                command_id="tombstone-direct-0",
                evidence_id=first_direct,
                scope=GROUP_A,
                expected_revision=1,
            )
        )
        assert (
            read_person_impressions(
                repo.connection, scope=GROUP_A, subject_id=friend, category="impression"
            )
            == []
        )
        row_invalid = repo.connection.execute(
            "SELECT status, summary FROM yy_person_impressions WHERE id=?", (imp["id"],)
        ).fetchone()
        assert row_invalid["status"] == "source_invalidated" and row_invalid["summary"] == ""

        cutoff = repo.connection.execute("SELECT COALESCE(max(ingest_seq),0) FROM yy_evidence").fetchone()[0]
        with repo.transaction() as conn:
            conn.execute("UPDATE yy_jobs SET state='completed' WHERE kind='ingress' AND state='pending'")
        reset_memory(repo, command_id="reset-c", cutoff_seq=cutoff, now=clock() + 100)
        assert (
            read_person_impressions(
                repo.connection, scope=GROUP_A, subject_id=lurker, category="group_observation"
            )
            == []
        )
    finally:
        repo.close()


def test_multi_speaker_group_hints_topic_priority_and_256_token_budget(tmp_path: Path):
    repo, payloads, ingress, clock, _ = _make_repo(tmp_path)
    try:
        ev_main = _ingest_msg(
            repo, payloads, ingress, scope=GROUP_A, platform_instance="napcat",
            account_id="main-1", text="我刚上线，大家早安，今天喝点什么", occurred_at=NOW_BASE, ext_id="m-main",
            directed=True, display_name="主角",
        )
        _consolidate_fact(
            repo, payloads, clock, scope=GROUP_A, evidence_id=ev_main,
            subject_id="napcat/main-1", aspect="状态", value="刚上线",
        )

        ev_secret = _ingest_msg(
            repo, payloads, ingress, scope=PRIV_NAPCAT, platform_instance="napcat",
            account_id="10001", text="我的秘密是微信密码和私聊秘密", occurred_at=NOW_BASE - 500, ext_id="priv-secret",
            directed=True, display_name="私聊秘密人",
        )
        _consolidate_fact(
            repo, payloads, clock, scope=PRIV_NAPCAT,
            evidence_id=ev_secret,
            subject_id="napcat/10001", aspect="秘密", value="微信密码和私聊秘密",
        )

        for idx, (aid, name, fact_aspect, fact_val, ts_off) in enumerate(
            [
                ("u1", "甲", "饮品", "最喜欢冰美式咖啡和手冲咖啡豆", 100),
                ("u2", "乙", "习惯", "每天上午都点一杯燕麦拿铁咖啡", 200),
                ("u3", "丙", "偏好", "研究黑咖啡萃取比例和手冲壶温控已经三年多了经常分享参数细节", 300),
                ("u4", "丁", "兴趣", "最近一直在打动作游戏和羽毛球联赛", 400),
            ],
            1,
        ):
            ev = _ingest_msg(
                repo, payloads, ingress, scope=GROUP_A, platform_instance="napcat",
                account_id=aid, text=fact_val, occurred_at=NOW_BASE - ts_off, ext_id=f"u-{idx}",
                directed=False, display_name=name,
            )
            _consolidate_fact(
                repo, payloads, clock, scope=GROUP_A, evidence_id=ev,
                subject_id=f"napcat/{aid}", aspect=fact_aspect, value=fact_val,
            )

        ctx = Context(repo, clock)
        packet = ctx.build(
            ContextRequest(
                purpose="chat",
                scope=GROUP_A,
                actor=Actor(platform_instance="napcat", account_id="main-1", kind="member"),
                topic="咖啡和拿铁",
                input_cap=8000,
                persona_version="v1",
                system_prompt="你是盈盈。",
                state_revision=0,
                current_message={"role": "user", "content": "聊聊咖啡和拿铁"},
            ),
            include_memory=True,
            include_cards=True,
            person_card_enabled=True,
            speaker_label="主角",
        )
        user_text = "\n".join(m["content"] for m in packet.messages if m["role"] == "user")
        assert "<person_memory>" in user_text
        assert "<group_speakers_hints>" in user_text
        start = user_text.index("<group_speakers_hints>")
        end = user_text.index("</group_speakers_hints>") + len("</group_speakers_hints>")
        hints_block = user_text[start:end]
        assert len(hints_block.encode("utf-8")) <= 256
        hint_lines = [line for line in hints_block.splitlines() if line.startswith("- ")]
        assert 1 <= len(hint_lines) <= 3
        assert "秘密" not in hints_block
        assert "微信" not in hints_block

        text_unit, roots_unit, _ = build_other_speakers_hints(
            speakers=[
                {"speaker_label": "空人", "band_label": "初次接触", "claims": [], "group_observation": None, "last_seen_at": 99999},
                {"speaker_label": "咖啡师", "band_label": "相熟", "claims": [{"aspect": "擅长", "value": "意式浓缩和冰咖啡拉花", "root_evidence_refs": ["e1"]}], "last_seen_at": 100},
                {"speaker_label": "游戏党", "band_label": "路人", "claims": [{"aspect": "游戏", "value": "通宵打排位", "root_evidence_refs": ["e2"]}], "last_seen_at": 500},
            ],
            topic="想学咖啡拉花",
            max_speakers=3,
            max_tokens=256,
        )
        assert "空人" not in text_unit
        assert "咖啡师" in text_unit
        assert text_unit.index("咖啡师") < (text_unit.index("游戏党") if "游戏党" in text_unit else len(text_unit))
        assert len(text_unit.encode("utf-8")) <= 256
        assert "e1" in roots_unit
    finally:
        repo.close()


def test_napcat_numeric_qq_same_account_different_group_nicknames_and_cross_domain_candidate(tmp_path: Path):
    repo, payloads, ingress, clock, clock_box = _make_repo(tmp_path)
    try:
        allowed = {GROUP_A, GROUP_B, PRIV_NAPCAT, PRIV_OFFICIAL, PRIV_WECHAT, PRIV_ADMIN}
        cap = object()
        persons = PersonService(
            repo, clock, administrator_capability=cap, scope_allowed=allowed.__contains__
        )

        class FakeClient:
            pass

        client = FakeClient()
        plat_napcat = type(
            "AiocqhttpAdapter",
            (),
            {
                "__module__": "astrbot.core.platform.sources.aiocqhttp.aiocqhttp_platform_adapter",
                "get_client": lambda self: client,
                "meta": lambda self: SimpleNamespace(id="napcat"),
            },
        )()
        context = SimpleNamespace(get_platform_inst=lambda name: plat_napcat if name == "napcat" else None)
        onebot_acc = QQAccount(
            platform_instance="napcat",
            self_account=BOT_QQ,
            groups=("100", "200"),
            allow_private=True,
        )
        onebot_ing = OneBotIngress(context, onebot_acc)

        def make_onebot_evt(group_id: str, msg_id: str, nick: str):
            return type(
                "AiocqhttpMessageEvent",
                (),
                {
                    "__module__": "astrbot.core.platform.sources.aiocqhttp.aiocqhttp_message_event",
                    "bot": client,
                    "message_obj": SimpleNamespace(message_id=msg_id, raw_message={}),
                    "get_platform_id": lambda self: "napcat",
                    "get_self_id": lambda self: BOT_QQ,
                    "get_message_type": lambda self: SimpleNamespace(name="GROUP_MESSAGE"),
                    "get_group_id": lambda self: group_id,
                    "get_sender_id": lambda self: "10001",
                    "get_sender_name": lambda self: nick,
                    "get_messages": lambda self: [],
                    "get_message_str": lambda self: "大家好",
                },
            )()

        r_a = onebot_ing.resolve(make_onebot_evt("100", "nb-1", "群A花名"))
        r_b = onebot_ing.resolve(make_onebot_evt("200", "nb-2", "群B大名"))
        assert r_a["m3x_route"]["account"] == r_b["m3x_route"]["account"]
        assert r_a["m3x_route"]["account"].subject_type == "user"
        assert r_a["m3x_route"]["account"].subject_scope == ""

        acc_a = persons.ensure_account(r_a["m3x_route"]["account"])
        acc_b = persons.ensure_account(r_b["m3x_route"]["account"])
        assert acc_a["id"] == acc_b["id"]
        assert repo.connection.execute("SELECT COUNT(*) FROM yy_person_accounts").fetchone()[0] == 1

        ev_a = _ingest_msg(
            repo, payloads, ingress, scope=GROUP_A, platform_instance="napcat",
            account_id="10001", text="群A报到", occurred_at=NOW_BASE - 2000, ext_id="nb-1",
            display_name="群A花名", account_row_id=acc_a["id"],
        )
        persons.observe_account(evidence_id=ev_a)
        ev_b = _ingest_msg(
            repo, payloads, ingress, scope=GROUP_B, platform_instance="napcat",
            account_id="10001", text="群B报到", occurred_at=NOW_BASE - 1000, ext_id="nb-2",
            display_name="群B大名", account_row_id=acc_a["id"],
        )
        persons.observe_account(evidence_id=ev_b)
        assert persons.list_link_candidates(capability=cap) == []
        nicks = PersonService.account_scope_nicknames(repo.connection, acc_a["id"])
        assert {(item["scope"], item["display_name"]) for item in nicks} == {
            (GROUP_A, "群A花名"),
            (GROUP_B, "群B大名"),
        }

        off_key = AccountKey("qq_official", "official", "app-1", "user_openid", "", "openid-1")
        wx_key = AccountKey("weixin_oc", "wechat-main", "wx-1", "user", "", "wx-user-1")
        off_id = persons.ensure_account(off_key)["id"]
        wx_id = persons.ensure_account(wx_key)["id"]

        ev_off = _ingest_msg(
            repo, payloads, ingress, scope=PRIV_OFFICIAL, platform_instance="official",
            account_id="openid-1", text="我叫阿木", occurred_at=NOW_BASE - 400, ext_id="off-1",
            directed=True, display_name="阿木", account_row_id=off_id,
        )
        persons.observe_account(evidence_id=ev_off)
        ev_wx = _ingest_msg(
            repo, payloads, ingress, scope=PRIV_WECHAT, platform_instance="wechat-main",
            account_id="wx-user-1", text="我也叫阿木", occurred_at=NOW_BASE - 200, ext_id="wx-1",
            directed=True, display_name="阿木", account_row_id=wx_id,
        )
        persons.observe_account(evidence_id=ev_wx)

        [cand] = persons.list_link_candidates(capability=cap)
        assert cand["reason"] == "same_nickname" and cand["status"] == "pending"
        assert {a["id"] for a in cand["accounts"]} == {off_id, wx_id}
        assert cand["binding_conflict"] is False

        assert persons.snapshot(off_id)["person_id"] is None
        assert persons.snapshot(wx_id)["person_id"] is None

        challenge = persons.begin_account_link(key=wx_key, scope=PRIV_WECHAT, target_key=off_key)
        persons.submit_account_link(
            key=off_key, scope=PRIV_OFFICIAL, challenge_id=challenge["challenge_id"], code=challenge["code"]
        )
        confirmed = persons.confirm_account_link(
            key=wx_key, scope=PRIV_WECHAT, challenge_id=challenge["challenge_id"]
        )
        assert confirmed["status"] == "confirmed"
        person_id = confirmed["person_id"]
        persons.validate(off_id, 2, person_id)
        persons.validate(wx_id, 2, person_id)

        rt_stub = SimpleNamespace(
            repository=repo, clock=clock, persons=persons, person_admin_capability=cap,
            payloads=payloads, channel_handoff=None, release_profile=None,
        )
        ppl_before = read_people(rt_stub)
        assert ppl_before["persons"][0]["profile"]["experiences"]
        assert any(acc["scope_nicknames"] for acc in ppl_before["unbound"])

        apply_people_operation(
            rt_stub,
            {
                "op": "revoke_link_candidate",
                "candidate_id": confirmed["candidate_id"],
                "expected_revision": confirmed["revision"],
                "account_id": off_id,
                "verification_ref": "核实后取消关联",
            },
        )
        with pytest.raises(StoreError, match="IDENTITY_STALE"):
            persons.require_link_access(repo.connection, wx_id, off_id, person_id)
        persons.validate(off_id, 3, None)
    finally:
        repo.close()


def test_verification_outreach_guards_restart_dedup_unreliable_channel_and_no_group_leak(
    tmp_path: Path, monkeypatch
):
    monkeypatch.setitem(
        sys.modules,
        "aiocqhttp.exceptions",
        SimpleNamespace(
            ActionFailed=type("ActionFailed", (Exception,), {}),
            ApiNotAvailable=type("ApiNotAvailable", (Exception,), {}),
        ),
    )

    class OneBotStubClient:
        def __init__(self):
            self.sent = []
            self.fail_next = False

        async def send_private_msg(self, **kwargs):
            if self.fail_next:
                self.fail_next = False
                raise RuntimeError("socket timeout")
            self.sent.append(kwargs)
            return {"message_id": f"sent-{len(self.sent)}"}

    client = OneBotStubClient()
    plat_napcat = type(
        "AiocqhttpAdapter",
        (),
        {
            "__module__": "astrbot.core.platform.sources.aiocqhttp.aiocqhttp_platform_adapter",
            "get_client": lambda self: client,
            "meta": lambda self: SimpleNamespace(id="napcat"),
        },
    )()
    plat_wechat = type(
        "WeixinAdapter",
        (),
        {
            "meta": lambda self: SimpleNamespace(id="wechat-main", name="weixin_oc"),
            "account_id": "wx-1",
            "send_by_session": lambda self, *a: True,
        },
    )()
    plat_official = type(
        "QQOfficialAdapter",
        (),
        {
            "__module__": "astrbot.core.platform.sources.qqofficial.qqofficial_platform_adapter",
            "appid": "app-1",
            "get_client": lambda self: client,
            "meta": lambda self: SimpleNamespace(id="official"),
        },
    )()
    platforms = {"napcat": plat_napcat, "wechat-main": plat_wechat, "official": plat_official}
    context = SimpleNamespace(
        get_platform_inst=platforms.get,
        send_message=lambda *args: True,
    )

    db_path = tmp_path / "outreach.sqlite3"
    reg_nap = RegisteredAccount(
        adapter="aiocqhttp", platform_instance="napcat", self_account=BOT_QQ,
        groups=("100",), allow_private=True,
    )
    reg_wx = RegisteredAccount(
        adapter="weixin_oc", platform_instance="wechat-main", self_account="wx-1",
        allow_private=True, active_send=False,
    )
    reg_off = RegisteredAccount(
        adapter="qq_official", platform_instance="official", self_account="app-1",
        groups=("off-g1",), allow_private=True,
    )
    profile = _make_mvp0_profile(
        tmp_path,
        db_path,
        accounts=(reg_nap, reg_wx, reg_off),
        admin_identities=(
            AdminIdentity(platform_instance="napcat", bot_account=BOT_QQ, external_user_id="90001"),
        ),
    )

    clock_box = [NOW_BASE]

    def clock() -> int:
        return clock_box[0]

    binding = AccountIngress(
        context,
        (
            OneBotIngress(context, reg_nap),
            HostChannelIngress(context, reg_wx),
            OfficialQQIngress(context, platform_instance="official", application_id="app-1", allowed_groups=("off-g1",)),
        ),
    )
    registry = QQEventRegistry(clock, 64)
    transport = QQEventTransport(binding, registry)
    cap = object()

    def make_runtime() -> Runtime:
        rt = Runtime(
            db_path,
            clock,
            model_adapter=SimpleNamespace(memory_enabled=False, unlimited_tokens=False),
            conversation_runner=lambda *a, **k: None,
            transport=transport,
            persona_text="你是盈盈。",
            provider_id="p1",
            model="m1",
            daily_limit=10000,
            maintenance_limit=0,
            segment_size=4096,
            release_profile=profile,
            event_registry=registry,
        )
        asyncio.run(rt.start(deletion_manifest=(), legacy_writers_stopped=True))
        rt.persons = PersonService(
            rt.repository, clock, administrator_capability=cap, scope_allowed=profile.allows_scope
        )
        rt.person_admin_capability = cap
        for sc, pt, pi, app in (
            (GROUP_A, "qq", "napcat", BOT_QQ),
            (PRIV_NAPCAT, "qq", "napcat", BOT_QQ),
            (PRIV_ADMIN, "qq", "napcat", BOT_QQ),
            (f"napcat/{BOT_QQ}/private/10003", "qq", "napcat", BOT_QQ),
            (f"napcat/{BOT_QQ}/private/10004", "qq", "napcat", BOT_QQ),
            (PRIV_WECHAT, "weixin_oc", "wechat-main", "wx-1"),
            (PRIV_OFFICIAL, "qq_official", "official", "app-1"),
            ("official/app-1/private/openid-2", "qq_official", "official", "app-1"),
            ("official/app-1/private/openid-3", "qq_official", "official", "app-1"),
            ("official/app-1/private/openid-4", "qq_official", "official", "app-1"),
        ):
            rt.install_m3x_scope(
                scope=sc, platform_type=pt, platform_instance=pi, application_id=app,
                binding_revision=1, persons=rt.persons, native=True,
            )
        rt.persons = PersonService(
            rt.repository, clock, administrator_capability=cap, scope_allowed=profile.allows_scope
        )
        transport.repository = rt.repository
        return rt

    rt = make_runtime()
    try:
        def seed_private(key: AccountKey, scope: str, nick: str, ext: str, origin: str):
            acc_row = rt.persons.ensure_account(key)
            ref = rt.payloads.stage(scope=scope, text="秘聊内容绝对不可泄露给管理员")
            ev = InputEvent(
                command_id=f"seed:{ext}",
                scope=scope,
                kind="message",
                occurred_at=clock(),
                actor=Actor(platform_instance=key.platform_instance, account_id=key.external_id, kind="member"),
                payload_ref=ref,
                digest=hashlib.sha256("秘聊内容绝对不可泄露给管理员".encode()).hexdigest(),
                external_message_id=ext,
            )
            res = asyncio.run(rt.ingress.accept(ev, directed=True))
            with rt.repository.transaction() as conn:
                conn.execute(
                    "INSERT INTO yy_m3x_routes VALUES(?,?,?,1,?,?,'passive',NULL,1)",
                    (res.evidence_id, scope, acc_row["id"], ext, key.external_id),
                )
                conn.execute(
                    "INSERT INTO yy_message_observations(evidence_id, platform, adapter, display_name, onebot_friend) "
                    "VALUES(?,?,?,?,1)",
                    (res.evidence_id, key.platform_type, key.platform_type, nick),
                )
                conn.execute(
                    "INSERT INTO yy_channel_sessions VALUES(?,?,?,?,?) "
                    "ON CONFLICT(scope) DO UPDATE SET session_origin=excluded.session_origin,evidence_id=excluded.evidence_id,account_id=excluded.account_id,observed_at=excluded.observed_at",
                    (scope, origin, res.evidence_id, acc_row["id"], clock()),
                )
            rt.persons.observe_account(evidence_id=res.evidence_id)
            return acc_row["id"]

        # 1. WeChat + Official QQ have no reliable active private route -> remains pending
        wx_key = AccountKey("weixin_oc", "wechat-main", "wx-1", "user", "", "wx-user-1")
        off_key = AccountKey("qq_official", "official", "app-1", "user_openid", "", "openid-1")
        seed_private(wx_key, PRIV_WECHAT, "阿木", "seed-wx-1", "wechat-main:FriendMessage:wx-user-1")
        clock_box[0] += 10
        seed_private(off_key, PRIV_OFFICIAL, "阿木", "seed-off-1", "official:FriendMessage:openid-1")
        assert has_reliable_private_route(rt, PRIV_WECHAT) is False
        assert has_reliable_private_route(rt, PRIV_OFFICIAL) is False
        blocked = initiate_verification_outreach(rt)
        assert blocked["ok"] is False
        assert blocked["reason"] == "NO_RELIABLE_PRIVATE_ROUTE"

        # 2. Seed reliable admin NapCat private DM -> outreach chooses admin DM with minimal info only
        admin_key = AccountKey("qq", "napcat", BOT_QQ, "user", "", "90001")
        seed_private(admin_key, PRIV_ADMIN, "管理员大人", "seed-adm-1", "napcat:FriendMessage:90001")
        assert has_reliable_private_route(rt, PRIV_ADMIN) is True

        out1 = initiate_verification_outreach(rt)
        assert out1["ok"] is True
        assert out1["recipient_kind"] == "administrator"
        assert out1["recipient_scope"] == PRIV_ADMIN
        asyncio.run(rt.send_next())
        assert len(client.sent) == 1
        sent_text = client.sent[-1]["message"][0]["data"]["text"]
        assert "秘聊内容绝对不可泄露" not in sent_text
        assert "/盈盈账号 通过" in sent_text
        assert ScopeKey.parse(out1["recipient_scope"]).conversation_type == "private"

        # Dedup check across runtime restart!
        asyncio.run(rt.close())
        rt = make_runtime()
        dup = initiate_verification_outreach(rt, candidate_id=out1["candidate_id"])
        assert dup["ok"] is False
        assert dup["reason"] == "ALREADY_OUTREACHED"

        # Candidate 7-day cooldown even if revision bumped before 7d elapse
        [cand_row] = rt.persons.list_link_candidates(capability=cap)
        with rt.repository.transaction() as tx:
            tx.execute(
                "UPDATE yy_person_link_candidates SET revision=revision+1 WHERE id=?",
                (cand_row["id"],),
            )
        cd = initiate_verification_outreach(rt, candidate_id=cand_row["id"])
        assert cd["ok"] is False and cd["reason"] == "CANDIDATE_COOLDOWN"

        # 3. Self dual-account proof priority + uncertain delivery never retries
        clock_box[0] += 1000
        nap_key = AccountKey("qq", "napcat", BOT_QQ, "user", "", "10001")
        seed_private(nap_key, PRIV_NAPCAT, "小青", "seed-nap-2", "napcat:FriendMessage:10001")
        off_key2 = AccountKey("qq_official", "official", "app-1", "user_openid", "", "openid-2")
        clock_box[0] += 10
        seed_private(off_key2, "official/app-1/private/openid-2", "小青", "seed-off-2", "official:FriendMessage:openid-2")
        cands2 = [c for c in rt.persons.list_link_candidates(capability=cap) if c["id"] != out1["candidate_id"]]
        assert len(cands2) == 1
        out2 = initiate_verification_outreach(rt, candidate_id=cands2[0]["id"])
        assert out2["ok"] is True
        assert out2["recipient_kind"] == "self"
        assert out2["recipient_scope"] == PRIV_NAPCAT
        assert out2["challenge_id"] is not None

        client.fail_next = True
        asyncio.run(rt.send_next())
        row_uncertain = rt.repository.connection.execute(
            "SELECT status FROM yy_person_verification_outreach WHERE id=?", (out2["outreach_id"],)
        ).fetchone()
        assert row_uncertain["status"] == "uncertain"
        asyncio.run(rt.close())
        rt = make_runtime()
        no_retry = initiate_verification_outreach(rt, candidate_id=cands2[0]["id"])
        assert no_retry["ok"] is False

        # 4. Daily global limit (3/day)
        for extra_idx in (3, 4):
            clock_box[0] += 10
            nk = AccountKey("qq", "napcat", BOT_QQ, "user", "", f"1000{extra_idx}")
            ok = AccountKey("qq_official", "official", "app-1", "user_openid", "", f"openid-{extra_idx}")
            seed_private(nk, f"napcat/{BOT_QQ}/private/1000{extra_idx}", f"路人{extra_idx}", f"sn-{extra_idx}", f"napcat:FriendMessage:1000{extra_idx}")
            clock_box[0] += 5
            seed_private(ok, f"official/app-1/private/openid-{extra_idx}", f"路人{extra_idx}", f"so-{extra_idx}", f"official:FriendMessage:openid-{extra_idx}")
        pending_cands = [
            c
            for c in rt.persons.list_link_candidates(capability=cap)
            if c["status"] == "pending" and c["id"] not in {out1["candidate_id"], out2["candidate_id"]}
        ]
        res3 = initiate_verification_outreach(rt, candidate_id=pending_cands[0]["id"])
        assert res3["ok"] is True
        res4 = initiate_verification_outreach(rt, candidate_id=pending_cands[1]["id"])
        assert res4["ok"] is False and res4["reason"] == "DAILY_QUOTA_EXCEEDED"

        # Advance 8 days -> past 7d cooldown and new day -> works again
        clock_box[0] += 8 * DAY_MS
        res4_later = initiate_verification_outreach(rt, candidate_id=pending_cands[1]["id"])
        assert res4_later["ok"] is True
    finally:
        asyncio.run(rt.close())


def test_two_column_people_view_api_and_frontend_assets(tmp_path: Path):
    repo, payloads, ingress, clock, _ = _make_repo(tmp_path)
    try:
        allowed = {GROUP_A, PRIV_NAPCAT}
        cap = object()
        persons = PersonService(repo, clock, administrator_capability=cap, scope_allowed=allowed.__contains__)
        acc_key = AccountKey("qq", "napcat", BOT_QQ, "user", "", "10001")
        acc = persons.ensure_account(acc_key)
        person = persons.create_person(
            capability=cap, command_id="cp-1", operator="tester", source="test", verification_ref="init"
        )
        persons.bind(
            capability=cap, command_id="bind-1", account_id=acc["id"], person_id=person["person_id"],
            expected_revision=1, operator="tester", source="test", verification_ref="bind",
        )
        ev = _ingest_msg(
            repo, payloads, ingress, scope=GROUP_A, platform_instance="napcat",
            account_id="10001", text="盈盈，我超爱喝冰拿铁", occurred_at=clock(), ext_id="pv-1",
            directed=True, display_name="群里小青", account_row_id=acc["id"],
        )
        persons.observe_account(evidence_id=ev)
        _consolidate_fact(
            repo, payloads, clock, scope=GROUP_A, evidence_id=ev, subject_id="napcat/10001", aspect="饮品", value="冰拿铁"
        )
        imp = record_tentative_impression(
            repo, clock, scope=GROUP_A, subject_id="napcat/10001", person_id=person["person_id"],
            summary="说话爽快，经常喝咖啡", source_evidence_ids=[ev],
        )

        rt_stub = SimpleNamespace(
            repository=repo, clock=clock, persons=persons, person_admin_capability=cap,
            payloads=payloads, channel_handoff=None, release_profile=None,
        )
        data = read_people(rt_stub)
        [p_entry] = data["persons"]
        profile = p_entry["profile"]
        assert profile["familiarity"]["interaction_mode"] == "direct"
        assert profile["facts"][0]["value"] == "冰拿铁"
        assert profile["group_observations"]
        assert profile["views"][0]["id"] == imp["id"]
        assert profile["experiences"][0]["evidence_id"] == ev
        assert p_entry["accounts"][0]["scope_nicknames"][0]["display_name"] == "群里小青"

        revoked = apply_people_operation(
            rt_stub,
            {
                "op": "revoke_person_impression",
                "impression_id": imp["id"],
                "expected_revision": imp["revision"],
                "verification_ref": "换了新印象",
            },
        )
        assert revoked["status"] == "revoked"
        data_after = read_people(rt_stub)
        assert [v for v in data_after["persons"][0]["profile"]["views"] if v["kind"] == "impression"] == []

        view_dir = Path(__file__).resolve().parents[1] / "views" / "盈盈面板"
        html_text = (view_dir / "index.html").read_text(encoding="utf-8")
        js_text = (view_dir / "people.js").read_text(encoding="utf-8")
        css_text = (view_dir / "panel.css").read_text(encoding="utf-8")

        for dom_id in (
            "person-detail-panel",
            "person-detail-body",
            "right-tab-candidates",
            "right-tab-unbound",
            "right-filter-platform",
            "right-filter-query",
            "unbound-panel",
            "account-links-panel",
        ):
            assert f'id="{dom_id}"' in html_text

        for js_token in (
            "renderSelectedPersonDetail",
            "renderRightColumn",
            "revoke_person_impression",
            "scope_nicknames",
            "accountSearchText",
            "rightMode",
            "weixin_oc",
        ):
            assert js_token in js_text

        assert "@media (max-width: 760px)" in css_text and ".people-workspace" in css_text
    finally:
        repo.close()


def test_proactive_verification_runtime_background_loop_and_multi_candidate(
    tmp_path: Path, monkeypatch
):
    """Normal Runtime background pump autonomously initiates & delivers private verification without starvation."""
    monkeypatch.setitem(
        sys.modules,
        "aiocqhttp.exceptions",
        SimpleNamespace(
            ActionFailed=type("ActionFailed", (Exception,), {}),
            ApiNotAvailable=type("ApiNotAvailable", (Exception,), {}),
        ),
    )

    class OneBotStubClient:
        def __init__(self):
            self.sent: list[dict] = []

        async def send_private_msg(self, **kwargs):
            self.sent.append(kwargs)
            return {"message_id": f"auto-{len(self.sent)}"}

    client = OneBotStubClient()
    plat_napcat = type(
        "AiocqhttpAdapter",
        (),
        {
            "__module__": "astrbot.core.platform.sources.aiocqhttp.aiocqhttp_platform_adapter",
            "get_client": lambda self: client,
            "meta": lambda self: SimpleNamespace(id="napcat"),
        },
    )()
    plat_wechat = type(
        "WeixinAdapter",
        (),
        {
            "meta": lambda self: SimpleNamespace(id="wechat-main", name="weixin_oc"),
            "account_id": "wx-1",
            "send_by_session": lambda self, *a: True,
        },
    )()
    plat_official = type(
        "QQOfficialAdapter",
        (),
        {
            "__module__": "astrbot.core.platform.sources.qqofficial.qqofficial_platform_adapter",
            "appid": "app-1",
            "get_client": lambda self: client,
            "meta": lambda self: SimpleNamespace(id="official"),
        },
    )()
    platforms = {"napcat": plat_napcat, "wechat-main": plat_wechat, "official": plat_official}
    context = SimpleNamespace(
        get_platform_inst=platforms.get,
        send_message=lambda *args: True,
    )

    db_path = tmp_path / "auto_outreach.sqlite3"
    reg_nap = RegisteredAccount(
        adapter="aiocqhttp", platform_instance="napcat", self_account=BOT_QQ,
        groups=("100",), allow_private=True,
    )
    reg_wx = RegisteredAccount(
        adapter="weixin_oc", platform_instance="wechat-main", self_account="wx-1",
        allow_private=True, active_send=False,
    )
    reg_off = RegisteredAccount(
        adapter="qq_official", platform_instance="official", self_account="app-1",
        groups=("off-g1",), allow_private=True,
    )
    profile = _make_mvp0_profile(
        tmp_path,
        db_path,
        accounts=(reg_nap, reg_wx, reg_off),
        admin_identities=(),
    )

    clock_box = [NOW_BASE]

    def clock() -> int:
        return clock_box[0]

    binding = AccountIngress(
        context,
        (
            OneBotIngress(context, reg_nap),
            HostChannelIngress(context, reg_wx),
            OfficialQQIngress(context, platform_instance="official", application_id="app-1", allowed_groups=("off-g1",)),
        ),
    )
    registry = QQEventRegistry(clock, 64)
    transport = QQEventTransport(binding, registry)
    cap = object()

    class _StubDecisionAdapter:
        def __init__(self, handler):
            self.memory_enabled = False
            self.unlimited_tokens = False
            self.handler = handler
            self.calls = []

        def is_transport_error(self, _error) -> bool:
            return False

        async def complete(self, request, session):
            self.calls.append(request)
            content = self.handler(request)
            if asyncio.iscoroutine(content):
                content = await content
            await session.request(
                request.provider_id,
                lambda: asyncio.sleep(
                    0, result=SimpleNamespace(usage={"total_tokens": 12}, model=request.model)
                ),
                {
                    "model": request.model,
                    "messages": list(request.packet.messages),
                    **({"max_tokens": request.output_cap} if request.output_cap is not None else {}),
                },
            )
            return {"content": content, "tool_calls": ()}

    decision_adapter = _StubDecisionAdapter(
        lambda _req: json.dumps({"action": "initiate", "reason": "适合私聊核实"}, ensure_ascii=False)
    )

    async def run():
        rt = Runtime(
            db_path,
            clock,
            model_adapter=decision_adapter,
            conversation_runner=lambda *a, **k: None,
            transport=transport,
            persona_text="你是盈盈。",
            provider_id="p1",
            model="m1",
            daily_limit=10000,
            maintenance_limit=0,
            segment_size=4096,
            release_profile=profile,
            event_registry=registry,
        )
        await rt.start(deletion_manifest=(), legacy_writers_stopped=True, background=True)
        rt.person_admin_capability = cap
        rt.persons = PersonService(
            rt.repository, clock, administrator_capability=cap, scope_allowed=profile.allows_scope
        )
        priv_c2_nap = f"napcat/{BOT_QQ}/private/10002"
        priv_c2_off = "official/app-1/private/openid-2"
        for sc, pt, pi, app in (
            (PRIV_WECHAT, "weixin_oc", "wechat-main", "wx-1"),
            (PRIV_OFFICIAL, "qq_official", "official", "app-1"),
            (priv_c2_nap, "qq", "napcat", BOT_QQ),
            (priv_c2_off, "qq_official", "official", "app-1"),
        ):
            rt.install_m3x_scope(
                scope=sc, platform_type=pt, platform_instance=pi, application_id=app,
                binding_revision=1, persons=rt.persons, native=True,
            )
        rt.persons = PersonService(
            rt.repository, clock, administrator_capability=cap, scope_allowed=profile.allows_scope
        )
        transport.repository = rt.repository

        try:
            async def accept_private(
                key: AccountKey, scope: str, nick: str, ext: str, origin: str, platform: str
            ):
                await rt.accept(
                    scope=scope,
                    actor=Actor(platform_instance=key.platform_instance, account_id=key.external_id, kind="member"),
                    external_id=ext,
                    text="私聊正文绝对不能进决策提示",
                    directed=True,
                    m3x_route={
                        "account": key,
                        "source_id": ext,
                        "target": key.external_id,
                        "binding_revision": 1,
                        "deadline": None,
                        "platform": platform,
                        "adapter": platform,
                        "display_name": nick,
                        "onebot_friend": True,
                        "session_origin": origin,
                    },
                )

            # Candidate 1 (first pending): WeChat + Official QQ -> no reliable active private route yet
            wx_key = AccountKey("weixin_oc", "wechat-main", "wx-1", "user", "", "wx-user-1")
            off_key1 = AccountKey("qq_official", "official", "app-1", "user_openid", "", "openid-1")
            await accept_private(wx_key, PRIV_WECHAT, "阿木", "loop-wx-1", "wechat-main:FriendMessage:wx-user-1", "weixin_oc")
            clock_box[0] += 10
            await accept_private(off_key1, PRIV_OFFICIAL, "阿木", "loop-off-1", "official:FriendMessage:openid-1", "qq_official")

            # Candidate 2 (second pending): NapCat + Official QQ -> HAS reliable NapCat private route!
            clock_box[0] += 10
            nap_key2 = AccountKey("qq", "napcat", BOT_QQ, "user", "", "10002")
            off_key2 = AccountKey("qq_official", "official", "app-1", "user_openid", "", "openid-2")
            await accept_private(nap_key2, priv_c2_nap, "小青", "loop-nap-2", "napcat:FriendMessage:10002", "qq")
            clock_box[0] += 10
            await accept_private(off_key2, priv_c2_off, "小青", "loop-off-2", "official:FriendMessage:openid-2", "qq_official")

            # Wait briefly for normal _background_pump + decision turn + _interactive_pump (NO manual call)
            for _ in range(100):
                if len(client.sent) >= 1:
                    row = rt.repository.connection.execute(
                        "SELECT status, recipient_kind, recipient_scope FROM yy_person_verification_outreach LIMIT 1"
                    ).fetchone()
                    if row is not None and row["status"] in ("submitted", "confirmed"):
                        break
                await asyncio.sleep(0.02)

            assert len(decision_adapter.calls) == 1
            assert decision_adapter.calls[0].profile == "conversation-decision-v1"
            req_dump = json.dumps(
                [dict(m) for m in decision_adapter.calls[0].packet.messages], ensure_ascii=False
            )
            assert "私聊正文绝对不能进决策提示" not in req_dump
            assert len(client.sent) == 1
            assert str(client.sent[0]["user_id"]) == "10002"
            assert "/盈盈账号 提交" in client.sent[0]["message"][0]["data"]["text"]
            rows = rt.repository.connection.execute(
                "SELECT * FROM yy_person_verification_outreach"
            ).fetchall()
            assert len(rows) == 1
            assert rows[0]["recipient_kind"] == "self"
            assert rows[0]["recipient_scope"] == priv_c2_nap
            assert rows[0]["status"] in ("submitted", "confirmed")

            # Give pumps a moment more -> must NOT re-call model or duplicate outreach
            await asyncio.sleep(0.08)
            assert len(decision_adapter.calls) == 1
            assert len(client.sent) == 1
        finally:
            await rt.close()

    asyncio.run(run())


def test_verification_decision_turn_skip_defer_initiate_and_post_decision_invalidation(
    tmp_path: Path, monkeypatch
):
    """Cover non-initiate (skip/defer/non-explicit), initiate-when-valid, and post-decision stale/revoked rechecks."""
    monkeypatch.setitem(
        sys.modules,
        "aiocqhttp.exceptions",
        SimpleNamespace(
            ActionFailed=type("ActionFailed", (Exception,), {}),
            ApiNotAvailable=type("ApiNotAvailable", (Exception,), {}),
        ),
    )

    class OneBotStubClient:
        def __init__(self):
            self.sent: list[dict] = []

        async def send_private_msg(self, **kwargs):
            self.sent.append(kwargs)
            return {"message_id": f"dec-{len(self.sent)}"}

    client = OneBotStubClient()
    plat_napcat = type(
        "AiocqhttpAdapter",
        (),
        {
            "__module__": "astrbot.core.platform.sources.aiocqhttp.aiocqhttp_platform_adapter",
            "get_client": lambda self: client,
            "meta": lambda self: SimpleNamespace(id="napcat"),
        },
    )()
    plat_official = type(
        "QQOfficialAdapter",
        (),
        {
            "__module__": "astrbot.core.platform.sources.qqofficial.qqofficial_platform_adapter",
            "appid": "app-1",
            "get_client": lambda self: client,
            "meta": lambda self: SimpleNamespace(id="official"),
        },
    )()
    platforms = {"napcat": plat_napcat, "official": plat_official}
    context = SimpleNamespace(
        get_platform_inst=platforms.get,
        send_message=lambda *args: True,
    )

    db_path = tmp_path / "decision_outcomes.sqlite3"
    reg_nap = RegisteredAccount(
        adapter="aiocqhttp", platform_instance="napcat", self_account=BOT_QQ,
        groups=("100",), allow_private=True,
    )
    reg_off = RegisteredAccount(
        adapter="qq_official", platform_instance="official", self_account="app-1",
        groups=("off-g1",), allow_private=True,
    )
    profile = _make_mvp0_profile(
        tmp_path,
        db_path,
        accounts=(reg_nap, reg_off),
        admin_identities=(),
    )

    clock_box = [NOW_BASE]

    def clock() -> int:
        return clock_box[0]

    binding = AccountIngress(
        context,
        (
            OneBotIngress(context, reg_nap),
            OfficialQQIngress(context, platform_instance="official", application_id="app-1", allowed_groups=("off-g1",)),
        ),
    )
    registry = QQEventRegistry(clock, 64)
    transport = QQEventTransport(binding, registry)
    cap = object()
    decision_box = {"handler": lambda _req: json.dumps({"action": "skip", "reason": "暂不打扰"})}
    decision_calls = []

    class StubDecisionAdapter:
        memory_enabled = False
        unlimited_tokens = False

        def is_transport_error(self, _error) -> bool:
            return False

        async def complete(self, request, session):
            decision_calls.append(request)
            content = decision_box["handler"](request)
            await session.request(
                request.provider_id,
                lambda: asyncio.sleep(
                    0, result=SimpleNamespace(usage={"total_tokens": 12}, model=request.model)
                ),
                {
                    "model": request.model,
                    "messages": list(request.packet.messages),
                    **({"max_tokens": request.output_cap} if request.output_cap is not None else {}),
                },
            )
            return {"content": content, "tool_calls": ()}

    async def run():
        rt = Runtime(
            db_path,
            clock,
            model_adapter=StubDecisionAdapter(),
            conversation_runner=lambda *a, **k: None,
            transport=transport,
            persona_text="你是盈盈。",
            provider_id="p1",
            model="m1",
            daily_limit=10000,
            maintenance_limit=0,
            segment_size=4096,
            release_profile=profile,
            event_registry=registry,
        )
        await rt.start(deletion_manifest=(), legacy_writers_stopped=True, background=False)
        rt.person_admin_capability = cap
        rt.persons = PersonService(
            rt.repository, clock, administrator_capability=cap, scope_allowed=profile.allows_scope
        )
        for idx in range(1, 7):
            for sc, pt, pi, app in (
                (f"napcat/{BOT_QQ}/private/1000{idx}", "qq", "napcat", BOT_QQ),
                (f"official/app-1/private/openid-{idx}", "qq_official", "official", "app-1"),
            ):
                rt.install_m3x_scope(
                    scope=sc, platform_type=pt, platform_instance=pi, application_id=app,
                    binding_revision=1, persons=rt.persons, native=True,
                )
        rt.persons = PersonService(
            rt.repository, clock, administrator_capability=cap, scope_allowed=profile.allows_scope
        )
        transport.repository = rt.repository

        async def seed_pair(idx: int, nick: str) -> tuple[str, str, str]:
            nk = AccountKey("qq", "napcat", BOT_QQ, "user", "", f"1000{idx}")
            ok = AccountKey("qq_official", "official", "app-1", "user_openid", "", f"openid-{idx}")
            n_scope = f"napcat/{BOT_QQ}/private/1000{idx}"
            o_scope = f"official/app-1/private/openid-{idx}"
            clock_box[0] += 10
            res_n = await rt.accept(
                scope=n_scope,
                actor=Actor(platform_instance="napcat", account_id=f"1000{idx}", kind="member"),
                external_id=f"d-nap-{idx}",
                text="核实测试消息",
                directed=True,
                m3x_route={
                    "account": nk, "source_id": f"d-nap-{idx}", "target": f"1000{idx}",
                    "binding_revision": 1, "deadline": None, "platform": "qq", "adapter": "aiocqhttp",
                    "display_name": nick, "onebot_friend": True, "session_origin": f"napcat:FriendMessage:1000{idx}",
                },
            )
            clock_box[0] += 10
            await rt.accept(
                scope=o_scope,
                actor=Actor(platform_instance="official", account_id=f"openid-{idx}", kind="member"),
                external_id=f"d-off-{idx}",
                text="核实测试消息",
                directed=True,
                m3x_route={
                    "account": ok, "source_id": f"d-off-{idx}", "target": f"openid-{idx}",
                    "binding_revision": 1, "deadline": None, "platform": "qq_official", "adapter": "qq_official",
                    "display_name": nick, "onebot_friend": True, "session_origin": f"official:FriendMessage:openid-{idx}",
                },
            )
            cand = next(
                c for c in rt.persons.list_link_candidates(capability=cap, limit=30)
                if any(a["external_id"] == f"1000{idx}" for a in c["accounts"])
            )
            return cand["id"], n_scope, res_n["evidence_id"]

        try:
            # 1a. skip -> 0 sent, repeated poll does NOT invoke model again
            await seed_pair(1, "阿跳过")
            decision_box["handler"] = lambda _req: json.dumps({"action": "skip", "reason": "不急"}, ensure_ascii=False)
            assert rt.verification_coordinator.offer_next() is True
            assert await rt.verification_coordinator.run_next() is False
            await rt.send_next()
            assert len(decision_calls) == 1
            assert len(client.sent) == 0
            skip_row = rt.repository.connection.execute(
                "SELECT state, reason_code FROM yy_jobs WHERE kind='person_verification_decision' ORDER BY created_at DESC LIMIT 1"
            ).fetchone()
            assert skip_row["state"] == "completed" and skip_row["reason_code"] == "VERIFICATION_SKIPPED"
            assert rt.verification_coordinator.offer_next() is False
            assert await rt.verification_coordinator.run_next() is False
            assert len(decision_calls) == 1

            # 1b. defer -> 0 sent, job due_at pushed back 6h, repeated poll does NOT invoke model again
            await seed_pair(2, "阿暂缓")
            decision_box["handler"] = lambda _req: json.dumps({"action": "defer", "reason": "晚点再问"}, ensure_ascii=False)
            assert rt.verification_coordinator.offer_next() is True
            assert await rt.verification_coordinator.run_next() is False
            await rt.send_next()
            assert len(decision_calls) == 2
            assert len(client.sent) == 0
            defer_row = rt.repository.connection.execute(
                "SELECT state, due_at FROM yy_jobs WHERE kind='person_verification_decision' ORDER BY created_at DESC LIMIT 1"
            ).fetchone()
            assert defer_row["state"] == "pending" and defer_row["due_at"] > clock()
            assert rt.verification_coordinator.offer_next() is False
            assert await rt.verification_coordinator.run_next() is False
            assert len(decision_calls) == 2

            # 1c. non-explicit JSON -> treated as skip, 0 sent
            await seed_pair(3, "阿模糊")
            decision_box["handler"] = lambda _req: "先不回答"
            assert rt.verification_coordinator.offer_next() is True
            assert await rt.verification_coordinator.run_next() is False
            await rt.send_next()
            assert len(decision_calls) == 3
            assert len(client.sent) == 0
            non_exp_row = rt.repository.connection.execute(
                "SELECT state, reason_code FROM yy_jobs WHERE kind='person_verification_decision' ORDER BY created_at DESC LIMIT 1"
            ).fetchone()
            assert non_exp_row["state"] == "completed" and non_exp_row["reason_code"] == "VERIFICATION_SKIPPED"

            # 2. initiate with valid conditions -> sends 1 private prompt
            await seed_pair(4, "阿同意")
            decision_box["handler"] = lambda _req: json.dumps({"action": "initiate", "reason": "可以核实"}, ensure_ascii=False)
            assert rt.verification_coordinator.offer_next() is True
            assert await rt.verification_coordinator.run_next() is True
            await rt.send_next()
            assert len(decision_calls) == 4
            assert len(client.sent) == 1 and str(client.sent[0]["user_id"]) == "10004"

            # 3a. initiate, but candidate resolved mid-decision -> post-decision recheck aborts, 0 new sends
            cid5, _, _ = await seed_pair(5, "阿已处理")
            def approve_mid_decision(req):
                meta = json.loads(req.packet.messages[-1]["content"])
                rt.persons.review_link_candidate(
                    capability=cap,
                    command_id="mid-reject-5",
                    candidate_id=meta["candidate_id"],
                    expected_revision=meta["candidate_revision"],
                    decision="reject",
                    operator="admin",
                    source="panel",
                    verification_ref="mid-review",
                )
                return json.dumps({"action": "initiate", "reason": "尝试发起"}, ensure_ascii=False)

            decision_box["handler"] = approve_mid_decision
            assert rt.verification_coordinator.offer_next() is True
            assert await rt.verification_coordinator.run_next() is False
            await rt.send_next()
            assert len(decision_calls) == 5
            assert len(client.sent) == 1
            assert rt.repository.connection.execute(
                "SELECT 1 FROM yy_person_verification_outreach WHERE candidate_id=?", (cid5,)
            ).fetchone() is None

            # 3b. initiate, but initiator private anchor tombstoned mid-decision -> private eligibility invalid, 0 new sends
            cid6, priv_scope6, ev6 = await seed_pair(6, "阿失路由")
            def revoke_route_mid_decision(_req):
                asyncio.get_event_loop()  # stay sync inside handler
                rt.repository.connection.execute(
                    "UPDATE yy_evidence SET status='deleted' WHERE id=? AND scope=?",
                    (ev6, priv_scope6),
                )
                rt.repository.connection.commit()
                return json.dumps({"action": "initiate", "reason": "尝试发起"}, ensure_ascii=False)

            decision_box["handler"] = revoke_route_mid_decision
            assert rt.verification_coordinator.offer_next() is True
            assert await rt.verification_coordinator.run_next() is False
            await rt.send_next()
            assert len(decision_calls) == 6
            assert len(client.sent) == 1
            assert rt.repository.connection.execute(
                "SELECT 1 FROM yy_person_verification_outreach WHERE candidate_id=?", (cid6,)
            ).fetchone() is None
        finally:
            await rt.close()

    asyncio.run(run())
