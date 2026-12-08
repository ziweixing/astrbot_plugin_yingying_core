"""Exercise handoffs with real migrations, delivery receipts and SQLite fencing."""

import asyncio
import hashlib
import shutil
import sqlite3
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Barrier
from uuid import uuid4

import pytest

from astrbot_plugin_yingying_core.channel_handoff import REMINDER_TEXT, ChannelHandoff
from astrbot_plugin_yingying_core.contracts import Actor, EvidenceRef, InputEvent
from astrbot_plugin_yingying_core.delivery import Delivery, Receipt, SpeechRequest
from astrbot_plugin_yingying_core.ingress import Ingress
from astrbot_plugin_yingying_core.memory.evidence import Evidence
from astrbot_plugin_yingying_core.memory.payloads import Payloads
from astrbot_plugin_yingying_core.scheduler import Scheduler
from astrbot_plugin_yingying_core.store import Repository, StoreError

ORIGIN = "qq/bot-a/private/reader"
BACKUP = "wechat/bot-b/private/reader-wx"
PREFERRED = "qq/bot-c/private/reader-qq"
GROUP = "qq/bot-a/group/topic"
OTHER_GROUP = "qq/bot-a/group/elsewhere"
PERSON = "reader-person"


class World:
    def __init__(self, path):
        self.path = path
        self.now = 10000
        self.active_routes = {BACKUP, PREFERRED, GROUP, OTHER_GROUP}
        self.authorized_scopes = {ORIGIN, *self.active_routes}
        self.authorized_groups = {GROUP, OTHER_GROUP}
        self.open()
        self.conn.execute(
            "INSERT OR IGNORE INTO yy_persons VALUES(?,?)", (PERSON, self.now)
        )

    def clock(self):
        return self.now

    def service(self, repo):
        return ChannelHandoff(
            repo,
            self.clock,
            self.active_routes.__contains__,
            scope_allowed=self.authorized_scopes.__contains__,
            group_allowed=self.authorized_groups.__contains__,
        )

    def open(self):
        self.repo = Repository(self.path)
        self.repo.migrate(now_ms=self.now)
        self.conn = self.repo.connection
        payloads = Payloads(self.repo, self.clock)
        self.ingress = Ingress(self.repo, self.clock, payloads=payloads)
        self.delivery = Delivery(
            self.repo,
            self.clock,
            Scheduler(self.repo, self.clock),
            self.ingress,
            payloads,
        )
        self.handoff = self.service(self.repo)

    def message(
        self, scope, account, text, *, person=None, observed=True, membership=True
    ):
        platform, bot, kind, destination = scope.split("/")
        payload = self.ingress.payloads.stage(scope=scope, text=text)
        event = InputEvent(
            command_id=str(uuid4()),
            scope=scope,
            actor=Actor(platform_instance=platform, account_id=account, kind="member"),
            kind="message",
            occurred_at=self.now,
            payload_ref=payload,
            digest=hashlib.sha256(text.encode()).hexdigest(),
            external_message_id=str(uuid4()),
        )
        try:
            result = asyncio.run(self.ingress.accept(event, directed=kind == "private"))
        finally:
            self.ingress.payloads.discard(payload)
        with self.repo.transaction() as conn:
            conn.execute(
                "INSERT OR IGNORE INTO yy_person_accounts VALUES(?,?,?,?,?,?,?,1,?)",
                (account, platform, platform, bot, "member", scope, account, person),
            )
            conn.execute(
                "INSERT OR IGNORE INTO yy_m3x_scopes VALUES(?,?,?,?,1,'fixture')",
                (scope, platform, platform, bot),
            )
            if membership:
                conn.execute(
                    "INSERT INTO yy_m3x_routes VALUES(?,?,?,1,?,?,'passive',?,1)",
                    (
                        result.evidence_id,
                        scope,
                        account,
                        event.external_message_id,
                        destination,
                        self.now + 1000,
                    ),
                )
            if observed:
                conn.execute(
                    "INSERT OR REPLACE INTO yy_channel_sessions VALUES(?,?,?,?,?)",
                    (scope, f"session:{scope}", result.evidence_id, account, self.now),
                )
        return EvidenceRef(id=result.evidence_id, revision=result.revision)

    def original(
        self,
        *,
        parts=("原答复第一段。", "还有第二段。"),
        roots=(),
        text="折纸鹤应该先折哪里？",
    ):
        evidence = self.message(ORIGIN, "origin-account", text, person=PERSON)
        speech = self.delivery.enqueue(
            SpeechRequest(
                command_id=str(uuid4()),
                scope=ORIGIN,
                cause_id="ingress:" + evidence.id,
                purpose="direct",
                text="".join(parts),
                segments=parts,
                expected_conversation_revision=1,
                expires_at=self.now + 100000,
                evidence_refs=(evidence, *roots),
                identity_account="origin-account",
                identity_revision=1,
                identity_person=PERSON,
            )
        )
        return speech["id"], evidence

    def private(self, scope=BACKUP, *, priority=20, expires_at=None):
        account = scope.split("/")[-1]
        self.message(scope, account, "以后在这里也可以聊折纸。", person=PERSON)
        return self.handoff.set_private_route(
            PERSON, scope, priority=priority, expires_at=expires_at
        )

    def claim(self, speech_id):
        return self.delivery.claim("worker", speech_ids={speech_id})

    def receipt(self, claim, kind):
        return asyncio.run(
            self.delivery.record_receipt(
                Receipt(
                    command_id=str(uuid4()),
                    attempt_id=claim["attempt_id"],
                    scope=claim["scope"],
                    kind=kind,
                    occurred_at=self.now,
                    platform_message_id="message:" + claim["attempt_id"]
                    if kind in {"confirmed", "read"}
                    else None,
                )
            )
        )

    def not_applied(self, speech_id):
        claim = self.claim(speech_id)
        self.receipt(claim, "not_applied")
        return claim


@pytest.fixture
def world(tmp_path):
    world = World(tmp_path / "handoff.db")
    yield world
    world.repo.close()


def test_not_applied_preserves_segments_and_uses_priority_and_native_delivery(world):
    original, evidence = world.original()
    world.private()
    world.private(PREFERRED, priority=2)
    world.not_applied(original)
    candidates = world.handoff.candidates(original, evidence)
    assert [candidate.scope for candidate in candidates] == [PREFERRED, BACKUP]
    result = world.handoff.enqueue(original, evidence, candidates[0])
    assert world.handoff.enqueue(original, evidence, candidates[0]) == {
        "id": result["id"],
        "duplicate": True,
    }
    with pytest.raises(StoreError, match="HANDOFF_TARGET_STALE"):
        world.handoff.enqueue(original, evidence, candidates[1])
    origin = world.handoff.origin_status(original)
    assert origin["state"] == "not_applied" and origin["frozen"]
    assert [segment["outbox_state"] for segment in origin["segments"]] == [
        "dead",
        "dead",
    ]
    archived = origin["segments"][0]["attempts"][0]["receipts"][0]
    assert archived["trusted"]
    assert (archived["kind"], archived["active"], bool(archived["evidence_id"])) == (
        "not_applied",
        True,
        True,
    )
    assert world.claim(original) is None
    for text in ("原答复第一段。", "还有第二段。"):
        claim = world.claim(result["id"])
        assert (claim["scope"], claim["text"]) == (PREFERRED, text)
        world.delivery.validate_claim(claim)
        world.handoff.validate_claim(claim)
        world.receipt(claim, "confirmed")
    assert world.claim(result["id"]) is None
    assert world.handoff.status(original)["paths"][0]["state"] == "confirmed"


@pytest.mark.parametrize(
    "history,expected",
    [
        ((), "awaiting_receipt"),
        (("submitted",), "partial"),
        (("unknown",), "awaiting_receipt"),
        (("submitted", "not_applied"), "partial"),
        (("unknown", "not_applied"), "awaiting_receipt"),
    ],
)
def test_uncertain_or_previous_submission_blocks_handoff(world, history, expected):
    original, evidence = world.original()
    world.private()
    claim = world.claim(original)
    for kind in history:
        world.receipt(claim, kind)
    assert world.handoff.origin_status(original)["state"] == expected
    assert world.handoff.candidates(original, evidence, origin_unavailable=True) == ()


def test_partial_confirmation_and_rejection_retains_original_evidence(world):
    original, evidence = world.original()
    world.private()
    world.receipt(world.claim(original), "confirmed")
    world.not_applied(original)
    state = world.handoff.origin_status(original)
    assert state["state"] == "partial"
    assert [segment["state"] for segment in state["segments"]] == [
        "confirmed",
        "failed",
    ]
    assert world.handoff.candidates(original, evidence, origin_unavailable=True) == ()


def test_ledger_free_failure_and_unobserved_or_unavailable_routes_are_not_candidates(
    world,
):
    original, evidence = world.original()
    world.private()
    world.private(PREFERRED, priority=0)
    world.conn.execute("DELETE FROM yy_channel_sessions WHERE scope=?", (PREFERRED,))
    world.active_routes.remove(BACKUP)
    assert world.handoff.candidates(original, evidence) == ()
    assert world.handoff.candidates(original, evidence, origin_unavailable=True) == ()
    world.active_routes.add(BACKUP)
    assert [
        candidate.scope
        for candidate in world.handoff.candidates(
            original, evidence, origin_unavailable=True
        )
    ] == [BACKUP]
    world.conn.execute("UPDATE yy_speeches SET state='failed' WHERE id=?", (original,))
    assert world.handoff.candidates(original, evidence, origin_unavailable=True) == ()


def test_configuration_shows_verified_observed_private_options(world):
    selected = world.private(expires_at=world.now + 200)
    world.message(GROUP, "actual-group-account", "纸鹤折好了。", person=PERSON)
    world.message(PREFERRED, "different-person", "刚认识。")
    world.active_routes.remove(BACKUP)
    assert world.handoff.private_route_options(PERSON) == [
        {"scope": BACKUP, "account_id": "reader-wx", "available": False},
    ]
    assert world.handoff.private_routes(PERSON)[0]["binding_current"]
    with pytest.raises(StoreError, match="HANDOFF_AUTHORIZATION_STALE"):
        world.handoff.set_private_route(PERSON, BACKUP, priority=0)
    with pytest.raises(StoreError, match="HANDOFF_TARGET_UNVERIFIED"):
        world.handoff.set_private_route(PERSON, PREFERRED, priority=0)
    world.handoff.set_private_route(
        PERSON,
        BACKUP,
        priority=0,
        expected_revision=selected["revision"],
        enabled=False,
        verification_ref="受信设置操作说明",
    )
    assert not world.handoff.private_routes(PERSON)[0]["enabled"]
    audit = world.conn.execute(
        "SELECT entity_id,from_state,to_state,reason_code,payload_digest FROM yy_audit "
        "WHERE entity_kind='channel_private_route'"
    ).fetchone()
    assert tuple(audit) == (
        "reader-wx",
        "enabled",
        "disabled",
        "HANDOFF_PRIVATE_ROUTE_REVOKED",
        hashlib.sha256("受信设置操作说明".encode()).hexdigest(),
    )


def test_failure_during_enqueue_rolls_back_freeze_and_target(world):
    original, evidence = world.original()
    world.private()
    (candidate,) = world.handoff.candidates(original, evidence, origin_unavailable=True)
    world.conn.execute(
        "CREATE TEMP TRIGGER fail_handoff BEFORE INSERT ON main.yy_channel_handoffs "
        "BEGIN SELECT RAISE(ABORT,'forced rollback'); END"
    )
    with pytest.raises(sqlite3.IntegrityError, match="forced rollback"):
        world.handoff.enqueue(original, evidence, candidate, origin_unavailable=True)
    origin = world.handoff.origin_status(original)
    assert not origin["frozen"] and origin["state"] == "pending"
    assert [segment["outbox_state"] for segment in origin["segments"]] == [
        "prepared",
        "prepared",
    ]
    assert world.conn.execute("SELECT count(*) FROM yy_speeches").fetchone()[0] == 1
    world.conn.execute("DROP TRIGGER fail_handoff")
    result = world.handoff.enqueue(
        original, evidence, candidate, origin_unavailable=True
    )
    assert world.claim(result["id"])["scope"] == BACKUP


def test_two_writers_and_restart_preserve_one_body_and_uncertain_result(world):
    original, evidence = world.original()
    world.private()
    (candidate,) = world.handoff.candidates(original, evidence, origin_unavailable=True)
    start = Barrier(2, timeout=5)

    def enqueue():
        repo = Repository(world.path)
        try:
            start.wait()
            return world.service(repo).enqueue(
                original, evidence, candidate, origin_unavailable=True
            )
        finally:
            repo.close()

    with ThreadPoolExecutor(max_workers=2) as workers:
        first = workers.submit(enqueue)
        second = workers.submit(enqueue)
        results = (first.result(), second.result())
    assert sorted(item["duplicate"] for item in results) == [False, True]
    target = results[0]["id"]
    assert target == results[1]["id"]
    assert world.claim(target) is not None
    world.repo.close()
    world.now += 30001
    world.open()
    assert world.delivery.recover() == 1
    assert world.claim(original) is None and world.claim(target) is None
    assert world.handoff.status(original)["paths"][0]["state"] == "uncertain"


@pytest.mark.parametrize(
    "change,error",
    [
        ("late_confirmation", "HANDOFF_ORIGIN_MAY_HAVE_SENT"),
        ("target_binding", "HANDOFF_AUTHORIZATION_STALE"),
        ("origin_binding", "HANDOFF_ORIGIN_STALE"),
        ("authorization", "HANDOFF_AUTHORIZATION_STALE"),
        ("authorization_expiry", "HANDOFF_AUTHORIZATION_STALE"),
        ("route", "HANDOFF_ROUTE_UNAVAILABLE"),
        ("origin_expiry", "HANDOFF_EXPIRED"),
        ("origin_scope", "HANDOFF_ORIGIN_SCOPE_REVOKED"),
    ],
)
def test_pre_submit_revalidation(world, change, error):
    original, evidence = world.original()
    world.private(expires_at=world.now + 1000)
    original_claim = world.not_applied(original)
    (candidate,) = world.handoff.candidates(original, evidence)
    target = world.handoff.enqueue(original, evidence, candidate)["id"]
    claim = world.claim(target)
    world.handoff.validate_claim(claim)
    if change == "late_confirmation":
        world.receipt(original_claim, "confirmed")
    elif change in {"target_binding", "origin_binding"}:
        account = (
            candidate.account_id if change == "target_binding" else "origin-account"
        )
        world.conn.execute(
            "UPDATE yy_person_accounts SET revision=revision+1,person_id=NULL WHERE id=?",
            (account,),
        )
    elif change == "authorization":
        world.handoff.set_private_route(
            PERSON, BACKUP, priority=20, expected_revision=1, enabled=False
        )
    elif change == "authorization_expiry":
        world.now += 1000
    elif change == "route":
        world.active_routes.remove(BACKUP)
    elif change == "origin_scope":
        world.authorized_scopes.remove(ORIGIN)
    else:
        world.now += 100000
    with pytest.raises(StoreError, match=error):
        world.handoff.validate_claim(claim)


def test_private_material_refuses_third_party_and_channel_only_dependencies(world):
    third_party = world.message(
        ORIGIN, "third-party", "纸鹤图样在书店。", observed=False
    )
    original, evidence = world.original(roots=(third_party,))
    world.private()
    assert world.handoff.candidates(original, evidence, origin_unavailable=True) == ()
    original, evidence = world.original(text="折纸方法只在这里说。")
    assert world.handoff.candidates(original, evidence, origin_unavailable=True) == ()


def test_group_material_uses_only_target_public_messages(world):
    original, evidence = world.original(text="PRIVATE-ORIGINAL")
    group_ref = world.message(GROUP, "group-member", "纸鹤的翅膀要对齐。")
    world.message(GROUP, "group-member", "这是私聊里说的隐私。")
    hidden = world.message(GROUP, "group-member", "GROUP-INTERNAL", observed=False)
    other_ref = world.message(OTHER_GROUP, "another-member", "OTHER-GROUP-ONLY")
    world.conn.execute(
        "UPDATE yy_evidence SET visibility='internal' WHERE id=?", (hidden.id,)
    )
    groups = world.handoff.candidates(original, evidence, origin_unavailable=True)
    candidate = next(choice for choice in groups if choice.scope == GROUP)
    assert candidate.kind == "group_reply"
    assert world.handoff.group_materials(candidate) == (
        {"ref": group_ref, "text": "纸鹤的翅膀要对齐。"},
    )
    for bad in (evidence, hidden, other_ref):
        with pytest.raises(StoreError, match="HANDOFF_GROUP_MATERIAL_DENIED"):
            world.handoff.enqueue(
                original,
                evidence,
                candidate,
                origin_unavailable=True,
                text="翅膀对齐。",
                evidence_refs=(bad,),
            )
    with pytest.raises(StoreError, match="HANDOFF_GROUP_CONTENT_DENIED"):
        world.handoff.enqueue(
            original,
            evidence,
            candidate,
            origin_unavailable=True,
            text="你在私聊里面说的，翅膀对齐。",
            evidence_refs=(group_ref,),
        )
    target = world.handoff.enqueue(
        original,
        evidence,
        candidate,
        origin_unavailable=True,
        text="正在聊的纸鹤，翅膀折线对齐就好。",
        evidence_refs=(group_ref,),
    )["id"]
    claim = world.claim(target)
    assert claim["scope"] == GROUP and claim["purpose"] == "proactive"
    world.delivery.validate_claim(claim)
    world.handoff.validate_claim(claim)
    world.conn.execute(
        "UPDATE yy_evidence SET revision=revision+1 WHERE id=?", (group_ref.id,)
    )
    with pytest.raises(StoreError, match="HANDOFF_GROUP_MATERIAL_DENIED"):
        world.handoff.validate_claim(claim)


def test_reminder_has_fixed_content_verified_membership_and_independent_count(world):
    original, evidence = world.original()
    world.message(GROUP, "actual-group-member", "今天在折纸。", person=PERSON)
    world.message(GROUP, "recent-other-member", "翅膀要对齐。")
    world.message(
        OTHER_GROUP, "unverified-lookalike", "今天也在折纸。", membership=False
    )
    choices = world.handoff.candidates(original, evidence, origin_unavailable=True)
    (reminder,) = [choice for choice in choices if choice.kind == "group_reminder"]
    assert reminder.account_id == "actual-group-member"
    with pytest.raises(StoreError, match="HANDOFF_REMINDER_CONTENT_DENIED"):
        world.handoff.enqueue(
            original,
            evidence,
            reminder,
            origin_unavailable=True,
            text="上次私聊没回你。",
        )
    result = world.handoff.enqueue(
        original, evidence, reminder, origin_unavailable=True
    )
    claim = world.claim(result["id"])
    assert claim["text"] == REMINDER_TEXT
    world.handoff.validate_claim(claim)
    world.conn.execute(
        "UPDATE yy_person_accounts SET revision=revision+1 WHERE id=?",
        (reminder.account_id,),
    )
    with pytest.raises(StoreError, match="HANDOFF_GROUP_MEMBER_STALE"):
        world.handoff.validate_claim(claim)
    assert world.handoff.candidates(original, evidence) == ()
    world.private()
    (private,) = world.handoff.candidates(original, evidence)
    body = world.handoff.enqueue(original, evidence, private)
    assert body["id"] != result["id"]
    diagnostic = world.handoff.status(original)
    assert diagnostic["reminder_count"] == 1
    assert {path["kind"] for path in diagnostic["paths"]} == {
        "private",
        "group_reminder",
    }


def test_old_group_participation_does_not_support_a_reminder(world):
    world.message(GROUP, "old-member", "我也在折纸。", person=PERSON)
    world.now += 301000
    original, evidence = world.original()
    world.message(GROUP, "recent-member", "折纸鹤应该先折哪里？")
    choices = world.handoff.candidates(original, evidence, origin_unavailable=True)
    assert [choice.kind for choice in choices] == ["group_reply"]


def test_tombstone_stops_cross_scope_queue_and_preserves_late_receipts(world):
    original, evidence = world.original()
    world.private()
    world.not_applied(original)
    (candidate,) = world.handoff.candidates(original, evidence)
    target = world.handoff.enqueue(original, evidence, candidate)["id"]
    claim = world.claim(target)
    asyncio.run(
        Evidence(world.repo, world.clock).tombstone(
            command_id="withdraw",
            evidence_id=evidence.id,
            scope=ORIGIN,
            expected_revision=evidence.revision,
        )
    )
    segments = world.conn.execute(
        "SELECT text FROM yy_speech_segments WHERE speech_id=?", (target,)
    ).fetchall()
    assert [row[0] for row in segments] == ["", ""]
    states = world.conn.execute(
        "SELECT state FROM yy_outbox WHERE payload_ref=? ORDER BY segment_no", (target,)
    ).fetchall()
    assert [row[0] for row in states] == ["uncertain", "dead"]
    with pytest.raises(StoreError, match="HANDOFF_ORIGIN_STALE"):
        world.handoff.validate_claim(claim)
    world.receipt(claim, "confirmed")
    assert world.handoff.status(original)["paths"][0]["state"] == "submitted"
    assert world.claim(target) is None
    assert (
        world.conn.execute("SELECT count(*) FROM yy_delivery_receipts").fetchone()[0]
        == 2
    )


def test_064_upgrade_is_additive_idempotent_and_transactional(tmp_path):
    old_migrations = tmp_path / "old_migrations"
    old_migrations.mkdir()
    migrations = Path(__file__).resolve().parents[1] / "migrations"
    for migration in migrations.glob("*.sql"):
        if int(migration.name.split("_")[0]) < 64:
            shutil.copyfile(migration, old_migrations / migration.name)
    repository = Repository(tmp_path / "legacy.db")
    try:
        repository.migrate(now_ms=1, directory=old_migrations)
        conn = repository.connection
        conn.execute("INSERT INTO yy_persons VALUES('existing',1)")
        broken = old_migrations / "064_channel_handoff.sql"
        broken.write_text(
            "CREATE TABLE handoff_canary(id TEXT);\nSELECT * FROM missing_table;\n",
            encoding="utf-8",
        )
        with pytest.raises(sqlite3.OperationalError, match="missing_table"):
            repository.migrate(now_ms=2, directory=old_migrations)
        assert (
            conn.execute(
                "SELECT name FROM sqlite_master WHERE name='handoff_canary'"
            ).fetchone()
            is None
        )
        repository.migrate(now_ms=3)
        repository.migrate(now_ms=4)
        assert (
            conn.execute(
                "SELECT applied_at FROM yy_schema_migrations WHERE version=64"
            ).fetchone()[0]
            == 3
        )
        assert conn.execute("SELECT id FROM yy_persons").fetchone()[0] == "existing"
        assert conn.execute("PRAGMA foreign_key_check").fetchall() == []
    finally:
        repository.close()
