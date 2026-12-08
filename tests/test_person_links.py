"""Offline account matching and proof contracts using temporary SQLite."""

import asyncio
import json
import shutil
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

from astrbot_plugin_yingying_core.contracts import ScopeKey
from astrbot_plugin_yingying_core.memory.evidence import Evidence
from astrbot_plugin_yingying_core.people_view import apply_people_operation, read_people
from astrbot_plugin_yingying_core.person import AccountKey, LINK_CHALLENGE_TTL_MS, NICKNAME_WINDOW_MS, PersonService
from astrbot_plugin_yingying_core.store import Repository, StoreError


NAPCAT = AccountKey("qq", "napcat", "bot-1", "user", "", "10001")
OFFICIAL = AccountKey("qq_official", "official", "app-2", "user_openid", "", "openid-2")
STRANGER = AccountKey("qq", "napcat", "bot-1", "user", "", "10003")


def scope_for(key):
    return str(ScopeKey(key.platform_instance, key.application_id, "private", key.external_id))


@pytest.fixture
def world(tmp_path):
    repo = Repository(tmp_path / "people.sqlite3")
    repo.migrate(now_ms=1)
    clock = SimpleNamespace(now=NICKNAME_WINDOW_MS + 1234)
    allowed = {scope_for(key) for key in (NAPCAT, OFFICIAL, STRANGER)}
    capability = object()
    service = PersonService(repo, lambda: clock.now, administrator_capability=capability, scope_allowed=allowed.__contains__)
    yield SimpleNamespace(
        db=repo.connection, repository=repo, clock=service.clock, time=clock,
        persons=service, person_admin_capability=capability, allowed=allowed,
    )
    repo.close()


def observe(world, key, display_name):
    # Record the trusted rows the ingress commits before invoking the matcher.
    account_id = world.persons.ensure_account(key)["id"]
    scope = scope_for(key)
    with world.repository.transaction() as conn:
        number = conn.execute("SELECT COALESCE(max(ingest_seq),0)+1 FROM yy_evidence").fetchone()[0]
        evidence = f"event-{number:04}"
        now = world.clock()
        conn.execute(
            "INSERT OR IGNORE INTO yy_m3x_scopes VALUES(?,?,?,?,1,'fixture')",
            (scope, key.platform_type, key.platform_instance, key.application_id),
        )
        conn.execute(
            "INSERT INTO yy_evidence(id,revision,created_at,updated_at,kind,scope,visibility,actor_id,"
            "occurred_at,external_id,adapter_event_id,payload_ref,digest,status,source_type,ingest_seq,"
            "actor_json,quoted_sources_json) VALUES(?,1,?,?,'message',?,'scope',?,?,?,NULL,?,?,'active','fixture',?,'{}','[]')",
            (evidence, now, now, scope, key.external_id, now, evidence, evidence, evidence, number),
        )
        conn.execute(
            "INSERT INTO yy_m3x_routes VALUES(?,?,?,1,?,?,'passive',NULL,1)",
            (evidence, scope, account_id, evidence, key.external_id),
        )
        conn.execute(
            "INSERT INTO yy_message_observations(evidence_id,platform,display_name) VALUES(?,?,?)",
            (evidence, key.platform_type, display_name),
        )
    world.persons.observe_account(evidence_id=evidence)
    return account_id, evidence


def candidates(world):
    return world.persons.list_link_candidates(capability=world.person_admin_capability)


def begin(world):
    return world.persons.begin_account_link(key=NAPCAT, scope=scope_for(NAPCAT), target_key=OFFICIAL)


def submit(world, challenge, *, sender=OFFICIAL, code=None):
    return world.persons.submit_account_link(
        key=sender, scope=scope_for(sender), challenge_id=challenge["challenge_id"],
        code=challenge["code"] if code is None else code,
    )


def confirm(world, challenge, *, sender=NAPCAT):
    return world.persons.confirm_account_link(
        key=sender, scope=scope_for(sender), challenge_id=challenge["challenge_id"],
    )


def test_nickname_candidate_deduplicates_without_binding_and_dashboard_can_reject(world):
    napcat, left_evidence = observe(world, NAPCAT, "  Ａ木 ")
    stranger, _ = observe(world, STRANGER, "a木")
    assert candidates(world) == []
    world.allowed.remove(scope_for(STRANGER))
    official, right_evidence = observe(world, OFFICIAL, "a木")
    [candidate] = candidates(world)
    assert candidate["reason"] == "same_nickname" and candidate["status"] == "pending"
    assert {candidate["left_evidence_id"], candidate["right_evidence_id"]} == {left_evidence, right_evidence}
    assert {account["id"] for account in candidate["accounts"]} == {napcat, official}
    for account in (napcat, official, stranger):
        world.persons.validate(account, 1, None)
    world.time.now += 1
    observe(world, NAPCAT, "Ａ木")
    assert candidates(world)[0]["id"] == candidate["id"]
    assert candidates(world)[0]["revision"] == candidate["revision"]
    data = {"op": "reject_link_candidate", "candidate_id": candidate["id"], "expected_revision": candidate["revision"]}
    with pytest.raises(StoreError, match="VERIFICATION_REQUIRED"):
        apply_people_operation(world, data)
    apply_people_operation(world, {**data, "verification_ref": "同名的两个人"})
    observe(world, OFFICIAL, "a木")
    [candidate] = read_people(world)["link_candidates"]
    assert candidate["status"] == "rejected" and candidate["revision"] == 2
    assert candidate["review"]["operator"] == "dashboard"
    assert candidate["review"]["verification_ref"] == "同名的两个人"
    for account in (napcat, official, stranger):
        world.persons.validate(account, 1, None)


def test_nickname_candidate_requires_current_authorization_and_evidence(world):
    observe(world, NAPCAT, "阿木")
    _, evidence = observe(world, OFFICIAL, "阿木")
    [candidate] = candidates(world)
    review = {
        "capability": world.person_admin_capability, "command_id": "admin-confirm", "candidate_id": candidate["id"],
        "expected_revision": 1, "approve": True, "operator": "admin", "source": "administrator_private",
        "verification_ref": "管理员已核实",
    }
    with pytest.raises(StoreError, match="ADMIN_CAPABILITY_REQUIRED"):
        world.persons.list_link_candidates(capability=object())
    world.allowed.remove(scope_for(OFFICIAL))
    assert candidates(world) == []
    with pytest.raises(StoreError, match="SCOPE_DENIED"):
        world.persons.review_link_candidate(**review)
    world.allowed.add(scope_for(OFFICIAL))
    world.db.execute("UPDATE yy_evidence SET status='deleted' WHERE id=?", (evidence,))
    assert candidates(world)[0]["status"] == "expired"
    with pytest.raises(StoreError, match="LINK_CANDIDATE_EXPIRED"):
        world.persons.review_link_candidate(**review)
    world.time.now += 1
    observe(world, OFFICIAL, "阿木")
    assert candidates(world)[0]["status"] == "pending"
    with pytest.raises(StoreError, match="REVISION_CONFLICT"):
        world.persons.review_link_candidate(**review)
    world.time.now += NICKNAME_WINDOW_MS
    assert candidates(world)[0]["status"] == "expired"


def test_latest_nickname_at_same_timestamp_supersedes_candidate(world):
    observe(world, NAPCAT, "阿木")
    observe(world, OFFICIAL, "阿木")
    [first] = candidates(world)
    observe(world, OFFICIAL, "阿乙")
    assert candidates(world)[0]["status"] == "expired"
    observe(world, OFFICIAL, "阿木")
    [active] = candidates(world)
    assert active["status"] == "pending" and active["id"] == first["id"]
    assert active["revision"] == first["revision"] + 1


def test_administrator_can_confirm_then_dashboard_revoke_with_binding_audit(world):
    napcat, _ = observe(world, NAPCAT, "阿木")
    official, _ = observe(world, OFFICIAL, "阿木")
    [candidate] = candidates(world)
    approve = {
        "capability": world.person_admin_capability, "command_id": "admin-confirm", "candidate_id": candidate["id"],
        "expected_revision": 1, "approve": True, "operator": "admin", "source": "administrator_private",
        "verification_ref": "本人线下已核实",
    }
    confirmed = world.persons.review_link_candidate(**approve)
    assert world.persons.review_link_candidate(**approve) == confirmed
    person_id = confirmed["person_id"]
    assert confirmed["status"] == "confirmed"
    assert candidates(world)[0]["confirmation_source"] == "administrator_private"
    world.persons.validate(napcat, 2, person_id)
    world.persons.validate(official, 2, person_id)
    revoked = apply_people_operation(world, {
        "op": "revoke_link_candidate", "candidate_id": candidate["id"], "expected_revision": 2,
        "account_id": official, "verification_ref": "官方账号移出",
    })
    assert revoked["status"] == "revoked" and revoked["revision"] == 3
    with pytest.raises(StoreError, match="IDENTITY_STALE"):
        world.persons.validate(official, 2, person_id)
    world.persons.validate(official, 3, None)
    world.persons.validate(napcat, 2, person_id)
    assert candidates(world)[0]["review"]["source"] == "yingying-memory-people-view"
    assert [row[0] for row in world.db.execute("SELECT action FROM yy_person_link_audit ORDER BY id")] == ["confirmed", "revoked"]
    assert world.db.execute("SELECT count(*) FROM yy_person_binding_audit").fetchone()[0] == 3


def test_manual_merge_then_unbind_updates_confirmed_relationship(world):
    napcat, _ = observe(world, NAPCAT, "阿木")
    official, observation = observe(world, OFFICIAL, "阿木")
    [candidate] = candidates(world)
    confirmation = apply_people_operation(world, {
        "op": "approve_link_candidate", "candidate_id": candidate["id"], "expected_revision": 1,
        "verification_ref": "两处账号已核实",
    })
    from_person = confirmation["person_id"]
    to_person = apply_people_operation(world, {"op": "create_person", "verification_ref": "原人物"})["person_id"]
    manual = [world.persons.ensure_account(key)["id"] for key in (
        STRANGER, AccountKey("qq_official", "official", "app-2", "user_openid", "", "openid-4"),
    )]
    for account_id in manual:
        apply_people_operation(world, {
            "op": "bind", "account_id": account_id, "person_id": to_person,
            "expected_revision": 1, "verification_ref": "管理员单独核验的归属",
        })
    apply_people_operation(world, {
        "op": "merge_persons", "source_person_id": from_person, "target_person_id": to_person,
        "verification_ref": "继续使用原人物",
    })
    [candidate] = candidates(world)
    assert candidate["person_id"] == to_person and candidate["revision"] == 3
    assert candidate["review"]["action"] == "merged"
    world.persons.validate(napcat, 3, to_person)
    world.persons.validate(official, 3, to_person)
    world.persons.require_link_access(world.db, napcat, official, to_person)
    world.persons.require_link_access(world.db, napcat, manual[0], to_person)
    asyncio.run(Evidence(world.repository, world.clock).tombstone(
        command_id="forget-origin", evidence_id=observation, scope=scope_for(OFFICIAL), expected_revision=1,
    ))
    for peer in (official, manual[0]):
        with pytest.raises(StoreError, match="IDENTITY_STALE"):
            world.persons.require_link_access(world.db, napcat, peer, to_person)
    world.persons.require_link_access(world.db, *manual, to_person)
    apply_people_operation(world, {
        "op": "bind", "account_id": official, "person_id": None, "expected_revision": 3,
        "expected_person_id": to_person, "verification_ref": "从人物页移出账号",
    })
    [candidate] = candidates(world)
    assert candidate["status"] == "revoked" and candidate["revision"] == 4
    assert candidate["review"]["action"] == "revoked"


def test_double_proof_is_private_three_step_and_codes_are_consumed(world):
    official, _ = observe(world, OFFICIAL, "不同昵称")
    observe(world, STRANGER, "另一个人")
    with pytest.raises(StoreError, match="SCOPE_DENIED"):
        world.persons.begin_account_link(key=NAPCAT, scope=scope_for(STRANGER), target_key=OFFICIAL)
    challenge = begin(world)
    assert challenge["expires_at"] - world.clock() == LINK_CHALLENGE_TTL_MS
    with pytest.raises(StoreError, match="LINK_CHALLENGE_ACTIVE"):
        begin(world)
    napcat = world.persons.ensure_account(NAPCAT)["id"]
    stored_digest = world.db.execute("SELECT code_digest FROM yy_person_link_challenges").fetchone()[0]
    assert len(stored_digest) == 64 and challenge["code"] not in stored_digest
    with pytest.raises(StoreError, match="LINK_CHALLENGE_STATE"):
        confirm(world, challenge)
    for wrong_account in (NAPCAT, STRANGER):
        with pytest.raises(StoreError, match="LINK_CHALLENGE_NOT_FOUND"):
            submit(world, challenge, sender=wrong_account)
    with pytest.raises(StoreError, match="LINK_CODE_INVALID"):
        submit(world, challenge, code="-" * 22)
    assert submit(world, challenge)["status"] == "submitted"
    assert world.db.execute("SELECT code_digest FROM yy_person_link_challenges").fetchone()[0] is None
    world.persons.validate(official, 1, None)
    world.persons.validate(napcat, 1, None)
    with pytest.raises(StoreError, match="LINK_CHALLENGE_STATE"):
        submit(world, challenge)
    with pytest.raises(StoreError, match="LINK_CHALLENGE_NOT_FOUND"):
        confirm(world, challenge, sender=OFFICIAL)
    result = confirm(world, challenge)
    assert result["status"] == "confirmed"
    for account in (napcat, official):
        world.persons.validate(account, 2, result["person_id"])
    with pytest.raises(StoreError, match="LINK_CHALLENGE_STATE"):
        confirm(world, challenge)
    [candidate] = candidates(world)
    assert candidate["reason"] == "account_control" and candidate["confirmation_source"] == "dual_account_proof"
    records = [tuple(row) for row in world.db.execute("SELECT action,verification_ref FROM yy_person_link_audit ORDER BY id")]
    assert records == [(step, challenge["challenge_id"]) for step in ("issued", "submitted", "confirmed")]
    assert challenge["code"] not in "\n".join(world.db.iterdump())


def test_link_access_requires_an_independent_path_after_evidence_withdrawal(world):
    napcat, evidence = observe(world, NAPCAT, "阿木")
    official, _ = observe(world, OFFICIAL, "阿木")
    third, third_evidence = observe(world, STRANGER, "另一个名字")
    [candidate] = candidates(world)
    result = apply_people_operation(world, {
        "op": "approve_link_candidate", "candidate_id": candidate["id"], "expected_revision": 1,
        "verification_ref": "确认这两个显示同昵称的账号",
    })
    person = result["person_id"]
    challenge = world.persons.begin_account_link(key=OFFICIAL, scope=scope_for(OFFICIAL), target_key=STRANGER)
    submit(world, challenge, sender=STRANGER)
    assert confirm(world, challenge, sender=OFFICIAL)["person_id"] == person

    with world.repository.transaction() as conn:
        world.persons.require_link_access(conn, napcat, third, person)
    world.allowed.remove(scope_for(NAPCAT))
    with pytest.raises(StoreError, match="IDENTITY_STALE"):
        world.persons.require_link_access(world.db, napcat, third, person)
    world.allowed.add(scope_for(NAPCAT))
    world.time.now += NICKNAME_WINDOW_MS
    world.persons.require_link_access(world.db, napcat, third, person)

    for key, evidence_id in ((NAPCAT, evidence), (STRANGER, third_evidence)):
        asyncio.run(Evidence(world.repository, world.clock).tombstone(
            command_id="forget-" + evidence_id, evidence_id=evidence_id,
            scope=scope_for(key), expected_revision=1,
        ))
    for account_id in (napcat, official, third):
        world.persons.validate(account_id, 2, person)
    for destination in (official, third):
        with pytest.raises(StoreError, match="IDENTITY_STALE"):
            world.persons.require_link_access(world.db, napcat, destination, person)
    world.persons.require_link_access(world.db, third, official, person)
    world.persons.require_link_access(world.db, napcat, napcat, person)
    world.allowed.remove(scope_for(STRANGER))
    with pytest.raises(StoreError, match="IDENTITY_STALE"):
        world.persons.require_link_access(world.db, third, official, person)


def test_proof_expires_and_a_stale_request_cannot_rebind(world):
    napcat, _ = observe(world, NAPCAT, "阿木")
    official, _ = observe(world, OFFICIAL, "阿木")
    expired = begin(world)
    world.time.now = expired["expires_at"]
    with pytest.raises(StoreError, match="LINK_CHALLENGE_EXPIRED"):
        submit(world, expired)
    challenge = begin(world)
    assert world.db.execute("SELECT status,code_digest FROM yy_person_link_challenges WHERE id=?", (expired["challenge_id"],)).fetchone()[:] == ("expired", None)
    submit(world, challenge)
    world.allowed.remove(scope_for(OFFICIAL))
    with pytest.raises(StoreError, match="SCOPE_DENIED"):
        confirm(world, challenge)
    world.allowed.add(scope_for(OFFICIAL))
    [candidate] = candidates(world)
    args = {"candidate_id": candidate["id"], "expected_revision": 1, "verification_ref": "管理员独立核实"}
    apply_people_operation(world, {**args, "op": "approve_link_candidate"})
    apply_people_operation(world, {**args, "op": "revoke_link_candidate", "expected_revision": 2, "account_id": official})
    with pytest.raises(StoreError, match="REVISION_CONFLICT"):
        confirm(world, challenge)
    assert world.persons.snapshot(napcat)["person_id"] is not None
    world.persons.validate(official, 3, None)
    assert candidates(world)[0]["status"] == "revoked"


def test_unknown_target_and_person_conflict_cannot_be_claimed(world):
    with pytest.raises(StoreError, match="LINK_TARGET_UNKNOWN"):
        begin(world)
    first, _ = observe(world, NAPCAT, "阿木")
    second, _ = observe(world, OFFICIAL, "阿木")
    for account_id in (first, second):
        person = apply_people_operation(world, {"op": "create_person", "verification_ref": "不同人物"})
        apply_people_operation(world, {
            "op": "bind", "account_id": account_id, "person_id": person["person_id"],
            "expected_revision": 1, "verification_ref": "独立账号归属",
        })
    world.time.now += 1
    observe(world, NAPCAT, "阿木")
    with pytest.raises(StoreError, match="PERSON_BINDING_CONFLICT"):
        begin(world)
    [candidate] = candidates(world)
    assert candidate["binding_conflict"]
    with pytest.raises(StoreError, match="PERSON_BINDING_CONFLICT"):
        apply_people_operation(world, {
            "op": "approve_link_candidate", "candidate_id": candidate["id"],
            "expected_revision": candidate["revision"], "verification_ref": "复核失败",
        })
    assert world.persons.snapshot(first)["person_id"] != world.persons.snapshot(second)["person_id"]


def test_private_account_commands_use_verified_events_without_archiving_secrets(tmp_path, monkeypatch):
    from astrbot_plugin_yingying_core.assembly_plugin import assemble_plugin_mvp0
    from test_f1_accounts import CLIENT, onebot
    from test_lifecycle import plugin_class
    from test_m3x_qq_native import construct, event
    from test_plugin_mvp0 import fake_http

    class Plain:
        def __init__(self, text):
            self.text = text

    monkeypatch.setitem(sys.modules, "astrbot.api.message_components", SimpleNamespace(Plain=Plain))
    monkeypatch.setitem(
        sys.modules, "astrbot.core.message.message_event_result", SimpleNamespace(MessageChain=SimpleNamespace),
    )

    async def run():
        prepared, _, _, _, official = construct(tmp_path, monkeypatch)
        await prepared.close()
        path = tmp_path / "profile.json"
        profile = json.loads(path.read_text(encoding="utf-8"))
        profile["additional_qq_accounts"] = [{"platform_instance": "napcat", "self_account": "bot-2"}]
        profile["admin_identities"] = [
            {"platform_instance": "official", "bot_account": "app-123", "external_user_id": "admin-openid"}
        ]
        path.write_text(json.dumps(profile), encoding="utf-8")
        napcat = type("AiocqhttpAdapter", (), {
            "__module__": "astrbot.core.platform.sources.aiocqhttp.aiocqhttp_platform_adapter",
            "get_client": lambda self: CLIENT,
            "meta": lambda self: SimpleNamespace(id="napcat"),
        })()
        platforms = {"official": official, "napcat": napcat}
        context = SimpleNamespace(get_platform_inst=platforms.get)
        runtime, binding, deletions, probe = assemble_plugin_mvp0(context, path)
        plugin = plugin_class()(context, {"enabled": True})
        plugin.bind_runtime(runtime, binding, deletion_manifest=deletions, legacy_writer_probe=probe)
        await plugin.initialize()
        assert runtime.state == "ready"
        runtime.background.cancel()
        await asyncio.gather(runtime.background, return_exceptions=True)
        calls = fake_http(monkeypatch)
        sent = []

        async def receive(message_id, text, *, other=False, actor="user-openid", admin=False, private=True, nickname="同名"):
            if other:
                current = onebot(message_id, sent, text=text, actor=actor, directed=False)
                if private:
                    current.get_message_type = lambda: SimpleNamespace(name="FRIEND_MESSAGE")
                    current.get_group_id = lambda: ""
                    current.message_obj.raw_message = {"sub_type": "friend"}
            else:
                current = event(message_id, sent, private=private)
                current.get_sender_id = lambda: actor
            current.get_sender_name = lambda: nickname
            current.get_message_str = lambda: text.removeprefix("/")
            current.get_messages = lambda: [Plain(text)]
            current.is_admin = lambda: admin
            await plugin.ingress_event(current)
            return sent[-1][1].chain[0].text if sent and sent[-1][0] == message_id else ""

        try:
            await receive("observed-official", "你好")
            await receive("observed-qq", "你好", other=True, actor="10001")
            [candidate] = candidates(runtime)
            assert candidate["reason"] == "same_nickname"
            assert all(account["person_id"] is None for account in candidate["accounts"])
            assert "ADMIN_CAPABILITY_REQUIRED" in await receive("deny", "/盈盈账号 候选")
            assert "ADMIN_CAPABILITY_REQUIRED" in await receive(
                "deny-unscoped-host-admin", "/盈盈账号 候选", actor="user-openid", admin=True
            )
            assert not await receive("group", "/盈盈账号 候选", actor="admin-openid", admin=True, private=False)
            assert candidate["id"] in await receive("list", "/盈盈账号 候选", actor="admin-openid", admin=True)
            review = f"/盈盈账号 通过 {candidate['id']} {candidate['revision']}"
            assert "已记账" in await receive("review", review, actor="admin-openid", admin=True)
            [reviewed] = candidates(runtime)
            assert reviewed["status"] == "confirmed"
            assert reviewed["review"]["source"] == "administrator_private"

            await receive("observed-target", "你好", other=True, actor="10002", nickname="新号")
            answer = await receive("begin", "/盈盈账号 发起 napcat bot-2 10002", actor="openid-proof")
            submit = answer.splitlines()[-1]
            assert submit.startswith("/盈盈账号 提交 ")
            challenge, code = submit.split()[-2:]
            premature = f"/盈盈账号 确认 {challenge}"
            assert "LINK_CHALLENGE_STATE" in await receive("early", premature, actor="openid-proof")
            assert "LINK_CHALLENGE_NOT_FOUND" in await receive("wrong", submit, other=True, actor="10003")
            assert "已提交" in await receive("submit", submit, other=True, actor="10002")
            assert "已确认" in await receive("confirm", premature, actor="openid-proof")
            assert "LINK_CHALLENGE_STATE" in await receive("replay", submit, other=True, actor="10002")
            conn = runtime.repository.connection
            assert {row[0] for row in conn.execute("SELECT external_id FROM yy_evidence")} == {
                "observed-official", "observed-qq", "observed-target",
            }
            assert conn.execute("SELECT code_digest FROM yy_person_link_challenges").fetchone()[0] is None
            assert all(code not in statement for statement in conn.iterdump())
            assert calls == []
        finally:
            await plugin.terminate()

    asyncio.run(run())


def test_migration_062_preserves_previous_account_history(tmp_path):
    previous = tmp_path / "prior"
    previous.mkdir()
    for migration in (Path(__file__).parents[1] / "migrations").glob("[0-9][0-9][0-9]_*.sql"):
        if int(migration.name[:3]) <= 61:
            shutil.copyfile(migration, previous / migration.name)
    database = tmp_path / "upgrade.sqlite3"
    repo = Repository(database)
    repo.migrate(now_ms=1, directory=previous)
    capability = object()
    service = PersonService(repo, lambda: 1, administrator_capability=capability)
    accounts = [service.ensure_account(key)["id"] for key in (NAPCAT, OFFICIAL)]
    admin = {"capability": capability, "operator": "prior", "source": "old-dashboard", "verification_ref": "已有绑定"}
    person = service.create_person(command_id="prior-person", **admin)["person_id"]
    for account in accounts:
        service.bind(command_id="prior-binding-" + account, account_id=account, person_id=person, expected_revision=1, **admin)
    service.require_link_access(repo.connection, *accounts, person)
    audit = [tuple(row) for row in repo.connection.execute("SELECT * FROM yy_person_binding_audit ORDER BY id")]
    repo.close()
    repo = Repository(database)
    repo.migrate(now_ms=2)
    repo.migrate(now_ms=3)
    service = PersonService(repo, lambda: 3, administrator_capability=capability)
    for account in accounts:
        service.validate(account, 2, person)
    service.require_link_access(repo.connection, *accounts, person)
    assert service.list_link_candidates(capability=capability) == []
    assert [tuple(row) for row in repo.connection.execute("SELECT * FROM yy_person_binding_audit ORDER BY id")] == audit
    assert [row[0] for row in repo.connection.execute(
        "SELECT version FROM yy_schema_migrations WHERE version>=62 ORDER BY version"
    )] == [62, 63, 64, 65, 66, 67, 68, 69, 70]
    assert repo.connection.execute("PRAGMA quick_check").fetchone()[0] == "ok"
    assert not repo.connection.execute("PRAGMA foreign_key_check").fetchall()
    repo.close()
