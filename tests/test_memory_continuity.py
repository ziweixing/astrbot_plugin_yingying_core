"""Cross-scene claim authorization uses verified routes, not account resemblance."""

import asyncio
import json
import hashlib
import pytest
from astrbot_plugin_yingying_core.contracts import Actor, EvidenceRef
from astrbot_plugin_yingying_core.context import Context, ContextRequest
from astrbot_plugin_yingying_core.memory.audience import Audience
from astrbot_plugin_yingying_core.memory.claims import (
    ClaimCandidate,
    ConsolidationBatch,
    Support,
)
from astrbot_plugin_yingying_core.memory.evidence import Evidence
from astrbot_plugin_yingying_core.store import StoreError
from test_claims import ingest, SCOPE_A, SCOPE_B
from test_claims import memory as memory
from test_model_invocation import invocation as invocation


def setup_shared(
    memory,
    *,
    automatic=False,
    secret=False,
    general=False,
    prefix="",
    whole_event=False,
):
    repo, claims, _, _ = memory
    db = repo.connection
    db.execute("INSERT INTO yy_persons VALUES('person',1)")
    for scope, account, external in (
        (SCOPE_A, "account-a", "alice-a"),
        (SCOPE_B, "account-b", "alice-b"),
    ):
        db.execute(
            "INSERT INTO yy_m3x_scopes VALUES(?, 'fixture','test-qq','bot',1,'fixture')",
            (scope,),
        )
        db.execute(
            "INSERT INTO yy_person_accounts VALUES(?,?,?,?,?,?,?,?,?)",
            (
                account,
                "fixture",
                "test-qq",
                "bot",
                "member",
                scope,
                external,
                1,
                "person",
            ),
        )
    source_text = "纸鹤展览在公园举办" if general else "我喜欢紫色的纸鹤"
    source = ingest(
        memory, prefix + ("保密：" if secret else "") + source_text, actor="alice-a"
    )
    target = ingest(memory, "我喜欢什么颜色的纸鹤", scope=SCOPE_B, actor="alice-b")
    for evidence in (source, target):
        event = db.execute(
            "SELECT scope,payload_ref FROM yy_evidence WHERE id=?", (evidence,)
        ).fetchone()
        text = memory[2][event["payload_ref"]]
        db.execute(
            "INSERT INTO yy_payloads VALUES(?,1,1,1,?,?,?,?, 'active')",
            (
                event["payload_ref"],
                event["scope"],
                evidence,
                text,
                hashlib.sha256(text.encode()).hexdigest(),
            ),
        )
    for evidence, scope, account in (
        (source, SCOPE_A, "account-a"),
        (target, SCOPE_B, "account-b"),
    ):
        db.execute(
            "INSERT INTO yy_m3x_routes VALUES(?,?,?,?,?,?,'passive',?,?)",
            (evidence, scope, account, 1, evidence, scope, 10000, 1),
        )
    author = Actor(platform_instance="test-qq", account_id="alice-a", kind="member").key
    candidate = ClaimCandidate(
        subject_id=author,
        aspect="活动事件"
        if whole_event
        else "纸鹤展览地点"
        if general
        else "color preference for paper cranes",
        value=source_text if whole_event else "公园" if general else "紫色",
        audience=(
            "ordinary_group_general"
            if general and not whole_event
            else "ordinary_group"
        )
        if automatic
        else None,
        support=(Support(evidence_id=source, quote=source_text),),
    )
    out = asyncio.run(
        claims.consolidate(
            ConsolidationBatch(
                command_id="share-source",
                expected_revision=0,
                scope=SCOPE_A,
                evidence_ids=(source,),
                claims=(candidate,),
            )
        )
    )
    cap = object()
    audience = Audience(repo, administrator_capability=cap)
    if not automatic:
        audience.approve_person(claim_id=out["claim_ids"][0], capability=cap)
    return repo, audience, cap, out["claim_ids"][0], source, target


def test_ordinary_group_fact_becomes_shared_without_extra_call(memory):
    repo, audience, cap, claim, source, target = setup_shared(memory, automatic=True)
    assert packet(repo, target).shared_memory[0].claim_id == claim


def test_extractor_cannot_share_explicit_secret(memory):
    repo, audience, cap, claim, source, target = setup_shared(
        memory, automatic=True, secret=True
    )
    assert packet(repo, target).shared_memory is None


def packet(repo, target, topic="我喜欢什么颜色的纸鹤"):
    actor = Actor(platform_instance="test-qq", account_id="alice-b", kind="member")
    req = ContextRequest(
        purpose="chat",
        scope=SCOPE_B,
        actor=actor,
        topic=topic,
        input_cap=None,
        persona_version="v1",
        system_prompt="persona",
        state_revision=0,
        history_evidence_refs=(EvidenceRef(id=target, revision=1),),
        current_message={"role": "user", "content": topic},
    )
    return Context(repo, lambda: 200).build(
        req,
        memory_subject_ids=(actor.key,),
        memory_target_identity={
            "evidence_id": target,
            "actor_id": actor.key,
            "account_id": "account-b",
            "account_revision": 1,
            "person_id": "person",
        },
    )


def test_cross_scope_shared_person_and_revocation(memory):
    repo, audience, cap, claim, source, target = setup_shared(memory)
    p = packet(repo, target)
    assert p.shared_memory and p.shared_memory[0].claim_id == claim
    assert source in {x.id for x in p.evidence_refs}
    assert "紫色" in json.dumps(p.messages, ensure_ascii=False)
    audience.revoke(claim_id=claim, capability=cap)
    assert packet(repo, target).shared_memory is None


def test_shared_memory_rejects_unbound_person_and_deleted_source(memory):
    repo, audience, cap, claim, source, target = setup_shared(memory)
    repo.connection.execute(
        "UPDATE yy_person_accounts SET person_id=NULL,revision=revision+1 WHERE id='account-a'"
    )
    assert packet(repo, target).shared_memory is None
    repo.connection.execute(
        "UPDATE yy_person_accounts SET person_id='person',revision=revision+1 WHERE id='account-a'"
    )
    assert packet(repo, target).shared_memory is None
    audience.approve_person(claim_id=claim, capability=cap)
    assert packet(repo, target).shared_memory
    asyncio.run(
        Evidence(repo, lambda: 300).tombstone(
            command_id="delete-shared",
            evidence_id=source,
            scope=SCOPE_A,
            expected_revision=1,
        )
    )
    assert packet(repo, target).shared_memory is None


def test_gateway_and_send_revalidate_shared_authorization(memory, invocation):
    from datetime import datetime
    from astrbot_plugin_yingying_core.contracts import ModelRequest
    from astrbot_plugin_yingying_core.model_gateway import ModelGateway
    from astrbot_plugin_yingying_core.delivery import Delivery, SpeechRequest
    from astrbot_plugin_yingying_core.scheduler import Scheduler
    from astrbot_plugin_yingying_core.ingress import Ingress
    from astrbot_plugin_yingying_core.memory.payloads import Payloads

    repo, audience, cap, claim, source, target = setup_shared(memory)
    p = packet(repo, target)

    def clock():
        return invocation.clock[0]

    gateway = ModelGateway(
        repo, clock, max_pending_tokens=30000, adapter=invocation.adapter
    )
    day = datetime.fromtimestamp(clock() / 1000, gateway.timezone).date().isoformat()
    for period, category in (
        (day, "total"),
        (day, "purpose:chat"),
        ("cross-task", "task"),
    ):
        gateway.configure_bucket(period=period, category=category, limit=20000)
    req = ModelRequest(
        command_id="cross-call",
        purpose="chat",
        profile="P2",
        provider_id="provider",
        model="deepseek-flash",
        packet=p,
        output_cap=40,
        deadline=clock() + 60000,
        root_task="cross-task",
    )
    asyncio.run(gateway.invoke(req))
    assert (
        repo.connection.execute(
            "select count(*) from yy_model_memory_grants"
        ).fetchone()[0]
        == 1
    )
    payloads = Payloads(repo, clock)
    scheduler = Scheduler(repo, clock)
    ingress = Ingress(repo, clock, payloads=payloads)
    delivery = Delivery(repo, clock, scheduler, ingress, payloads)
    speech = delivery.enqueue(
        SpeechRequest(
            command_id="cross-speech",
            scope=SCOPE_B,
            cause_id="cause",
            purpose="direct",
            text="紫色",
            expected_conversation_revision=0,
            expires_at=clock() + 60000,
            evidence_refs=p.evidence_refs,
            shared_memory=p.shared_memory,
            identity_account="account-b",
            identity_revision=1,
            identity_person="person",
        )
    )
    claim_send = delivery.claim("worker", scope=SCOPE_B)
    assert claim_send and claim_send["speech_id"] == speech["id"]
    delivery.validate_claim(claim_send)
    audience.revoke(claim_id=claim, capability=cap)
    with pytest.raises(StoreError, match="MEMORY_AUDIENCE_STALE"):
        delivery.validate_claim(claim_send)


def test_deleted_source_clears_cross_scope_queued_speech(memory):
    from astrbot_plugin_yingying_core.delivery import Delivery, SpeechRequest
    from astrbot_plugin_yingying_core.scheduler import Scheduler
    from astrbot_plugin_yingying_core.ingress import Ingress
    from astrbot_plugin_yingying_core.memory.payloads import Payloads

    repo, audience, cap, claim, source, target = setup_shared(memory)
    p = packet(repo, target)

    def clock():
        return 200

    payloads = Payloads(repo, clock)
    delivery = Delivery(
        repo,
        clock,
        Scheduler(repo, clock),
        Ingress(repo, clock, payloads=payloads),
        payloads,
    )
    speech = delivery.enqueue(
        SpeechRequest(
            command_id="delete-cross-speech",
            scope=SCOPE_B,
            cause_id="delete-cross",
            purpose="direct",
            text="紫色",
            expected_conversation_revision=0,
            expires_at=10000,
            evidence_refs=p.evidence_refs,
            shared_memory=p.shared_memory,
            identity_account="account-b",
            identity_revision=1,
            identity_person="person",
        )
    )
    asyncio.run(
        Evidence(repo, lambda: 300).tombstone(
            command_id="delete-foreign-root",
            evidence_id=source,
            scope=SCOPE_A,
            expected_revision=1,
        )
    )
    row = repo.connection.execute(
        "select state from yy_speeches where id=?", (speech["id"],)
    ).fetchone()
    assert row[0] == "stale"
    assert (
        repo.connection.execute(
            "select text from yy_speech_segments where speech_id=?", (speech["id"],)
        ).fetchone()[0]
        == ""
    )


def test_other_person_does_not_inherit_shared_preference(memory):
    repo, audience, cap, claim, source, target = setup_shared(memory)
    repo.connection.execute("INSERT INTO yy_persons VALUES('different',1)")
    repo.connection.execute(
        "UPDATE yy_person_accounts SET person_id='different',revision=revision+1 WHERE id='account-b'"
    )
    assert packet(repo, target).shared_memory is None


def test_shared_approval_rejects_private_and_quoted_roots(memory):
    from astrbot_plugin_yingying_core.contracts import ScopeKey

    repo, audience, cap, claim, source, target = setup_shared(memory)
    audience.revoke(claim_id=claim, capability=cap)
    repo.connection.execute(
        "UPDATE yy_evidence_links SET relation='quoted' WHERE owner_kind='claim' AND owner_id=?",
        (claim,),
    )
    with pytest.raises(StoreError, match="UNTRUSTED_IDENTITY"):
        audience.approve_person(claim_id=claim, capability=cap)
    repo.connection.execute(
        "UPDATE yy_evidence_links SET relation='supports' WHERE owner_kind='claim' AND owner_id=?",
        (claim,),
    )
    private = str(ScopeKey("test-qq", "bot", "private", "alice-a"))
    repo.connection.execute("UPDATE yy_claims SET scope=? WHERE id=?", (private, claim))
    with pytest.raises(StoreError, match="SCOPE_DENIED"):
        audience.approve_person(claim_id=claim, capability=cap)


def test_confirmed_self_experience_crosses_without_person_binding(memory):
    from astrbot_plugin_yingying_core.delivery import Delivery, SpeechRequest, Receipt
    from astrbot_plugin_yingying_core.scheduler import Scheduler
    from astrbot_plugin_yingying_core.ingress import Ingress
    from astrbot_plugin_yingying_core.memory.payloads import Payloads

    repo, audience, cap, claim, source, target = setup_shared(memory)

    def clock():
        return 200

    payloads = Payloads(repo, clock)
    delivery = Delivery(
        repo,
        clock,
        Scheduler(repo, clock),
        Ingress(repo, clock, payloads=payloads),
        payloads,
    )
    delivery.enqueue(
        SpeechRequest(
            command_id="own-speech",
            scope=SCOPE_A,
            cause_id="own-cause",
            purpose="direct",
            text="你好",
            expected_conversation_revision=0,
            expires_at=10000,
            evidence_refs=(EvidenceRef(id=source, revision=1),),
        )
    )
    send = delivery.claim("own-worker", scope=SCOPE_A)
    receipt = asyncio.run(
        delivery.record_receipt(
            Receipt(
                command_id="own-receipt",
                attempt_id=send["attempt_id"],
                scope=SCOPE_A,
                kind="confirmed",
                occurred_at=200,
                platform_message_id="fixture-msg",
            )
        )
    )
    assert receipt["state"] == "confirmed"
    self_claim = audience.record_self_reply(
        receipt_evidence_id=receipt["evidence_id"], capability=cap, now=200
    )
    repo.connection.execute(
        "UPDATE yy_person_accounts SET person_id=NULL,revision=revision+1 WHERE id='account-b'"
    )
    actor = Actor(platform_instance="test-qq", account_id="alice-b", kind="member")
    req = ContextRequest(
        purpose="chat",
        scope=SCOPE_B,
        actor=actor,
        topic="你有过群聊经历吗",
        input_cap=None,
        persona_version="v1",
        system_prompt="persona",
        state_revision=0,
        history_evidence_refs=(EvidenceRef(id=target, revision=1),),
        current_message={"role": "user", "content": "你有过群聊经历吗"},
    )
    out = Context(repo, lambda: 200).build(
        req,
        memory_subject_ids=(actor.key,),
        memory_target_identity={
            "evidence_id": target,
            "actor_id": actor.key,
            "account_id": "account-b",
            "account_revision": 2,
            "person_id": None,
        },
    )
    assert out.shared_memory and out.shared_memory[0].claim_id == self_claim
    assert receipt["evidence_id"] in {r.id for r in out.evidence_refs}
    assert "我曾在群聊中回复过消息" in json.dumps(out.messages, ensure_ascii=False)


def test_confidential_group_source_cannot_be_approved_or_become_self_memory(memory):
    repo, audience, cap, claim, source, target = setup_shared(memory)
    audience.revoke(claim_id=claim, capability=cap)
    repo.connection.execute(
        "UPDATE yy_payloads SET text='这件事保密，我喜欢紫色的纸鹤' WHERE owner_evidence_id=?",
        (source,),
    )
    with pytest.raises(StoreError, match="MEMORY_PRIVATE_OR_UNREVIEWABLE"):
        audience.approve_person(claim_id=claim, capability=cap)
    assert packet(repo, target).shared_memory is None


def test_general_group_fact_crosses_without_person_binding(memory):
    repo, audience, cap, claim, source, target = setup_shared(
        memory, automatic=True, general=True
    )
    repo.connection.execute(
        "UPDATE yy_person_accounts SET person_id=NULL,revision=revision+1 WHERE id='account-b'"
    )
    actor = Actor(platform_instance="test-qq", account_id="alice-b", kind="member")
    req = ContextRequest(
        purpose="chat",
        scope=SCOPE_B,
        actor=actor,
        topic="纸鹤展览在哪里",
        input_cap=None,
        persona_version="v1",
        system_prompt="persona",
        state_revision=0,
        history_evidence_refs=(EvidenceRef(id=target, revision=1),),
        current_message={"role": "user", "content": "纸鹤展览在哪里"},
    )
    out = Context(repo, lambda: 200).build(
        req,
        memory_subject_ids=(actor.key,),
        memory_target_identity={
            "evidence_id": target,
            "actor_id": actor.key,
            "account_id": "account-b",
            "account_revision": 2,
            "person_id": None,
        },
    )
    assert out.shared_memory and out.shared_memory[0].claim_id == claim
    assert "公园" in json.dumps(out.messages, ensure_ascii=False)


def test_personal_preference_cannot_be_relabelled_general(memory):
    repo, audience, cap, claim, source, target = setup_shared(memory)
    with repo.transaction() as conn:
        with pytest.raises(StoreError, match="MEMORY_PRIVATE_OR_UNREVIEWABLE"):
            audience._approve_group(conn, claim)


def test_unknown_or_sensitive_preferences_default_to_scoped():
    from astrbot_plugin_yingying_core.memory.audience import safe_ordinary_person

    support = (Support(evidence_id="source", quote="紫色"),)
    assert not safe_ordinary_person(
        ClaimCandidate(
            subject_id="x",
            aspect="隐私偏好",
            value="个人秘密",
            support=support,
            audience="ordinary_group",
        )
    )
    assert not safe_ordinary_person(
        ClaimCandidate(
            subject_id="x",
            aspect="颜色偏好",
            value="紫色",
            condition_key="患病时",
            support=support,
            audience="ordinary_group",
        )
    )


def test_private_source_never_enters_group_packet_even_if_model_marks_ordinary(memory):
    from astrbot_plugin_yingying_core.contracts import ScopeKey

    repo, audience, cap, claim, source, target = setup_shared(memory)
    private = str(ScopeKey("test-qq", "bot", "private", "alice-private"))
    repo.connection.execute(
        "INSERT INTO yy_m3x_scopes VALUES(?,'fixture','test-qq','bot',1,'fixture')",
        (private,),
    )
    repo.connection.execute(
        "INSERT INTO yy_person_accounts VALUES(?,?,?,?,?,?,?,?,?)",
        (
            "account-private",
            "fixture",
            "test-qq",
            "bot",
            "member",
            private,
            "alice-private",
            1,
            "person",
        ),
    )
    evidence = ingest(memory, "我喜欢橙色", scope=private, actor="alice-private")
    entry = repo.connection.execute(
        "SELECT payload_ref FROM yy_evidence WHERE id=?", (evidence,)
    ).fetchone()
    text = memory[2][entry[0]]
    repo.connection.execute(
        "INSERT INTO yy_payloads VALUES(?,1,1,1,?,?,?,?, 'active')",
        (entry[0], private, evidence, text, hashlib.sha256(text.encode()).hexdigest()),
    )
    repo.connection.execute(
        "INSERT INTO yy_m3x_routes VALUES(?,?,?,?,?,?,'passive',?,?)",
        (evidence, private, "account-private", 1, evidence, private, 10000, 1),
    )
    actor = Actor(
        platform_instance="test-qq", account_id="alice-private", kind="member"
    )
    candidate = ClaimCandidate(
        subject_id=actor.key,
        aspect="颜色偏好",
        value="橙色",
        audience="ordinary_group",
        support=(Support(evidence_id=evidence, quote="我喜欢橙色"),),
    )
    asyncio.run(
        memory[1].consolidate(
            ConsolidationBatch(
                command_id="private-fact",
                expected_revision=0,
                scope=private,
                evidence_ids=(evidence,),
                claims=(candidate,),
            )
        )
    )
    rendered = json.dumps(
        packet(repo, target).model_dump(mode="json"), ensure_ascii=False
    )
    assert "橙色" not in rendered and evidence not in rendered


@pytest.mark.parametrize(
    "prefix", ["仅限本群，别外传：", "只在这里说：", "请不要转告任何人："]
)
def test_unqualified_auto_sharing_rejects_confidential_prefix(memory, prefix):
    repo, audience, cap, claim, source, target = setup_shared(
        memory, automatic=True, prefix=prefix
    )
    assert packet(repo, target).shared_memory is None


def add_cross_correction(memory, target, *, prefix="", old="紫色"):
    repo = memory[0]
    db = repo.connection
    text = prefix + "更正：以前喜欢" + old + "，现在喜欢蓝色的纸鹤"
    evidence = ingest(memory, text, scope=SCOPE_B, occurred_at=150, actor="alice-b")
    record = db.execute(
        "SELECT payload_ref FROM yy_evidence WHERE id=?", (evidence,)
    ).fetchone()
    db.execute(
        "INSERT INTO yy_payloads VALUES(?,1,1,1,?,?,?,?, 'active')",
        (record[0], SCOPE_B, evidence, text, hashlib.sha256(text.encode()).hexdigest()),
    )
    db.execute(
        "INSERT INTO yy_m3x_routes VALUES(?,?,?,?,?,?,'passive',?,?)",
        (evidence, SCOPE_B, "account-b", 1, evidence, SCOPE_B, 10000, 1),
    )
    actor = Actor(platform_instance="test-qq", account_id="alice-b", kind="member")
    candidate = ClaimCandidate(
        subject_id=actor.key,
        aspect="color preference for paper cranes",
        value="蓝色",
        audience="ordinary_group",
        support=(Support(evidence_id=evidence, quote=text),),
    )
    result = asyncio.run(
        memory[1].consolidate(
            ConsolidationBatch(
                command_id="cross-correction",
                expected_revision=0,
                scope=SCOPE_B,
                evidence_ids=(target, evidence),
                claims=(candidate,),
            )
        )
    )
    return result["claim_ids"][0]


def test_cross_scene_verified_correction_supersedes_prior_and_shares_new(memory):
    repo, audience, cap, old, source, target = setup_shared(memory)
    blue = add_cross_correction(memory, target)
    assert (
        repo.connection.execute(
            "SELECT status FROM yy_claims WHERE id=?", (old,)
        ).fetchone()[0]
        == "superseded"
    )
    assert repo.connection.execute(
        "SELECT 1 FROM yy_claim_links WHERE from_claim=? AND to_claim=? AND relation='supersedes'",
        (blue, old),
    ).fetchone()
    text = json.dumps(packet(repo, target).messages, ensure_ascii=False)
    assert "蓝色" in text and "紫色" not in text
    actor = Actor(platform_instance="test-qq", account_id="alice-a", kind="member")
    req = ContextRequest(
        purpose="chat",
        scope=SCOPE_A,
        actor=actor,
        topic="我喜欢什么颜色的纸鹤",
        input_cap=None,
        persona_version="v1",
        system_prompt="persona",
        state_revision=0,
        history_evidence_refs=(EvidenceRef(id=source, revision=1),),
        current_message={"role": "user", "content": "我喜欢什么颜色的纸鹤"},
    )
    out = Context(repo, lambda: 200).build(
        req,
        memory_subject_ids=(actor.key,),
        memory_target_identity={
            "evidence_id": source,
            "actor_id": actor.key,
            "account_id": "account-a",
            "account_revision": 1,
            "person_id": "person",
        },
    )
    assert out.shared_memory and out.shared_memory[0].claim_id == blue
    assert "蓝色" in json.dumps(out.messages, ensure_ascii=False)


def test_unrelated_or_confidential_correction_does_not_change_prior(memory):
    repo, audience, cap, old, source, target = setup_shared(memory)
    add_cross_correction(memory, target, prefix="仅限本群，别外传：")
    assert (
        repo.connection.execute(
            "SELECT status FROM yy_claims WHERE id=?", (old,)
        ).fetchone()[0]
        == "active"
    )


def test_unmatched_previous_value_does_not_supersede(memory):
    repo, audience, cap, old, source, target = setup_shared(memory)
    blue = add_cross_correction(memory, target, old="红色")
    assert (
        repo.connection.execute(
            "SELECT status FROM yy_claims WHERE id=?", (old,)
        ).fetchone()[0]
        == "active"
    )
    assert not repo.connection.execute(
        "SELECT 1 FROM yy_claim_audiences WHERE claim_id=? AND active=1", (blue,)
    ).fetchone()


@pytest.mark.parametrize("prefix", ["请勿泄露：", "请勿泄露", "仅供本群"])
def test_general_group_private_prefix_cannot_be_shared(memory, prefix):
    repo, audience, cap, claim, source, target = setup_shared(
        memory, automatic=True, general=True, prefix=prefix
    )
    out = packet(repo, target, topic="纸鹤展览在哪里举办")
    assert out.shared_memory is None and "公园" not in json.dumps(
        out.messages, ensure_ascii=False
    )


def test_automatic_sharing_rejects_unmentioned_paper_crane_topic():
    from astrbot_plugin_yingying_core.memory.audience import safe_person_source

    candidate = ClaimCandidate(
        subject_id="member",
        aspect="color preference for paper cranes",
        value="紫色",
        audience="ordinary_group",
        support=(Support(evidence_id="source", quote="我喜欢紫色"),),
    )
    assert not safe_person_source(candidate, "我喜欢紫色")


def test_real_whole_event_extraction_is_shared_as_group_fact(memory):
    repo, audience, cap, claim, source, target = setup_shared(
        memory, automatic=True, general=True, whole_event=True
    )
    out = packet(repo, target, topic="纸鹤展览在哪里举办")
    assert out.shared_memory and out.shared_memory[0].claim_id == claim
    assert "纸鹤展览在公园举办" in json.dumps(out.messages, ensure_ascii=False)
    assert "group_fact" in json.dumps(out.messages, ensure_ascii=False)


@pytest.mark.parametrize("prefix", ["请勿泄露", "仅限本群：", "偷偷告诉你："])
def test_whole_event_format_rejects_unapproved_prefix(memory, prefix):
    repo, audience, cap, claim, source, target = setup_shared(
        memory, automatic=True, general=True, whole_event=True, prefix=prefix
    )
    out = packet(repo, target, topic="纸鹤展览在哪里举办")
    assert out.shared_memory is None and "公园" not in json.dumps(
        out.messages, ensure_ascii=False
    )


def test_general_fact_crosses_qq_accounts_without_merging_people(memory, monkeypatch):
    import sys

    target_scope = "test-qq/bot-2/group/other"
    monkeypatch.setattr(sys.modules[__name__], "SCOPE_B", target_scope)
    repo, _, _, claim, source, target = setup_shared(
        memory, automatic=True, general=True
    )
    db = repo.connection
    db.execute(
        "UPDATE yy_m3x_scopes SET platform_type='qq',platform_instance='test-qq',application_id='bot-2' WHERE scope=?",
        (target_scope,),
    )
    db.execute(
        "UPDATE yy_person_accounts SET platform_type='qq',platform_instance='test-qq',application_id='bot-2',person_id=NULL,revision=revision+1 WHERE id='account-b'"
    )
    actor = Actor(platform_instance="test-qq", account_id="alice-b", kind="member")
    db.execute(
        "UPDATE yy_evidence SET actor_id=?,actor_json=? WHERE id=?",
        (actor.key, actor.model_dump_json(), target),
    )
    req = ContextRequest(
        purpose="chat",
        scope=target_scope,
        actor=actor,
        topic="纸鹤展览在哪里",
        input_cap=None,
        persona_version="v1",
        system_prompt="persona",
        state_revision=0,
        history_evidence_refs=(EvidenceRef(id=target, revision=1),),
        current_message={"role": "user", "content": "纸鹤展览在哪里"},
    )
    identity = {
        "evidence_id": target,
        "actor_id": actor.key,
        "account_id": "account-b",
        "account_revision": 2,
        "person_id": None,
    }

    def build():
        return Context(repo, lambda: 200).build(
            req, memory_subject_ids=(actor.key,), memory_target_identity=identity
        )

    out = build()
    assert out.shared_memory and out.shared_memory[0].claim_id == claim
    assert "公园" in json.dumps(out.messages, ensure_ascii=False)
    asyncio.run(
        Evidence(repo, lambda: 200).tombstone(
            command_id="delete-cross-account",
            scope=SCOPE_A,
            evidence_id=source,
            expected_revision=1,
        )
    )
    assert build().shared_memory is None
