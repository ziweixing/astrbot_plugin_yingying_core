"""M3X offline contracts: only fake transport can send, no platform I/O."""

import asyncio
import hashlib
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest
from astrbot_plugin_yingying_core.adapters.qq_official_inbound import (
    FixtureTransport,
    OfficialQQIngress,
)
from astrbot_plugin_yingying_core.contracts import Actor, ScopeKey
from astrbot_plugin_yingying_core.person import AccountKey, PersonService
from astrbot_plugin_yingying_core.store import StoreError
from test_runtime_integration import configured as configured
from test_model_invocation import invocation as invocation

SCOPE = str(ScopeKey("fixture", "appid", "group", "group-openid"))
FAKE_CLIENT = object()
ACTOR = Actor(platform_instance="fixture", account_id="member-openid", kind="member")
KEY = AccountKey(
    "qq_official",
    "fixture",
    "appid",
    "group_member_openid",
    "group-openid",
    "member-openid",
)


def admin(service, cap):
    return service.create_person(
        capability=cap,
        command_id="person",
        operator="admin:fixture",
        source="local",
        verification_ref="review:1",
    )["person_id"]


def associate(service, cap, account, person, *, command="bind", revision=1, old=None):
    return service.bind(
        capability=cap,
        command_id=command,
        account_id=account,
        person_id=person,
        expected_revision=revision,
        expected_person_id=old,
        operator="admin:fixture",
        source="local",
        verification_ref="review:1",
    )


async def setup(configured, *, fixture):
    transport = FixtureTransport()

    async def runner(request, gateway, *, admission_check=None):
        return await gateway.invoke(request, admission_check=admission_check)

    runtime = configured.create(transport=transport, conversation_runner=runner)
    await runtime.start(deletion_manifest=(), legacy_writers_stopped=True)
    cap = object()
    service = PersonService(
        runtime.repository, runtime.clock, administrator_capability=cap
    )
    runtime.install_m3x_scope(
        scope=SCOPE,
        platform_type="qq_official",
        platform_instance="fixture",
        application_id="appid",
        binding_revision=1,
        persons=service,
        fixture=fixture,
    )
    return runtime, service, cap, transport


async def receive(runtime, *, message="one", deadline="future", key=KEY):
    if deadline == "future":
        deadline = runtime.clock() + 60000
    return await runtime.accept(
        scope=SCOPE,
        actor=ACTOR,
        external_id=message,
        text="hello",
        directed=True,
        m3x_route={
            "account": key,
            "source_id": message,
            "target": "group-openid",
            "binding_revision": 1,
            "deadline": deadline,
        },
    )


def test_official_channel_archives_but_blocks_paid_model(configured):
    async def run():
        runtime, _, _, transport = await setup(configured, fixture=False)
        await receive(runtime, deadline=None)
        assert await runtime.run_next()
        assert not configured.provider.requests and not transport.submissions
        db = runtime.repository.connection
        assert (
            db.execute(
                "SELECT reason_code FROM yy_jobs WHERE kind='ingress'"
            ).fetchone()[0]
            == "M3X_CHANNEL_UNAVAILABLE"
        )
        assert db.execute("SELECT deadline FROM yy_m3x_routes").fetchone()[0] is None
        await runtime.close()

    asyncio.run(run())


def test_fixture_identity_core_model_outbox_and_send(configured):
    async def run():
        runtime, service, cap, transport = await setup(configured, fixture=True)
        account = service.ensure_account(KEY)["id"]
        person = admin(service, cap)
        associate(service, cap, account, person)
        first = await receive(runtime)
        duplicate = await receive(runtime)
        assert (
            duplicate["duplicate"] and first["evidence_id"] == duplicate["evidence_id"]
        )
        assert await runtime.run_next()
        assert len(configured.provider.requests) == 1
        db = runtime.repository.connection
        request = db.execute("SELECT request_json FROM yy_run_requests").fetchone()[0]
        assert person in request
        assert (await runtime.send_next())["state"] == "submitted"
        assert len(transport.submissions) == 1
        assert (
            db.execute(
                "SELECT account_id,revision,person_id FROM yy_m3x_speech_identity"
            ).fetchone()[2]
            == person
        )
        await runtime.close()

    asyncio.run(run())


def test_binding_change_invalidates_queued_and_old_request(configured):
    async def run():
        runtime, service, cap, transport = await setup(configured, fixture=True)
        account = service.ensure_account(KEY)["id"]
        person = admin(service, cap)
        associate(service, cap, account, person)
        await receive(runtime)
        assert await runtime.run_next()
        associate(service, cap, account, None, command="unbind", revision=2, old=person)
        assert await runtime.send_next() is None and not transport.submissions
        assert (
            runtime.repository.connection.execute(
                "SELECT state FROM yy_speeches"
            ).fetchone()[0]
            == "stale"
        )
        await runtime.close()

    asyncio.run(run())


def test_identity_namespace_conflict_and_cas(configured):
    async def run():
        runtime, service, cap, _ = await setup(configured, fixture=False)
        a = service.ensure_account(KEY)["id"]
        other_key = AccountKey(
            "qq_official",
            "fixture",
            "appid",
            "group_member_openid",
            "different-group",
            "member-openid",
        )
        other_app = AccountKey(
            "qq_official",
            "fixture",
            "other-app",
            "group_member_openid",
            "group-openid",
            "member-openid",
        )
        assert (
            len(
                {
                    a,
                    service.ensure_account(other_key)["id"],
                    service.ensure_account(other_app)["id"],
                }
            )
            == 3
        )
        person = admin(service, cap)
        first = associate(service, cap, a, person)
        assert associate(service, cap, a, person) == first
        with pytest.raises(StoreError, match="IDEMPOTENCY_CONFLICT"):
            associate(service, cap, a, None)
        with pytest.raises(StoreError, match="BINDING_CONFLICT"):
            associate(service, cap, a, None, command="bad", revision=2)
        with pytest.raises(StoreError, match="REVISION_CONFLICT"):
            associate(service, cap, a, None, command="race", revision=1, old=person)
        with pytest.raises(StoreError, match="ADMIN_CAPABILITY_REQUIRED"):
            associate(
                service, object(), a, None, command="forged", revision=2, old=person
            )
        await runtime.close()

    asyncio.run(run())


def test_unavailable_or_expired_fixture_no_model(configured):
    async def run():
        runtime, _, _, transport = await setup(configured, fixture=True)
        await receive(runtime, deadline=1)
        assert await runtime.run_next()
        assert not configured.provider.requests and not transport.submissions
        await runtime.close()

    asyncio.run(run())


def test_official_binding_uses_appid_not_placeholder(monkeypatch):
    platform_module = (
        "astrbot.core.platform.sources.qqofficial.qqofficial_platform_adapter"
    )
    event_module = "astrbot.core.platform.sources.qqofficial.qqofficial_message_event"
    monkeypatch.setitem(
        sys.modules, platform_module, SimpleNamespace(__file__=__file__)
    )
    monkeypatch.setitem(sys.modules, event_module, SimpleNamespace(__file__=__file__))
    source_hash = hashlib.sha256(Path(__file__).read_bytes()).hexdigest()

    class Platform:
        __module__ = (
            "astrbot.core.platform.sources.qqofficial.qqofficial_platform_adapter"
        )
        appid = "appid"

        def get_client(self):
            return FAKE_CLIENT

        def meta(self):
            return SimpleNamespace(id="fixture")

    platform = Platform()
    binding = OfficialQQIngress(
        SimpleNamespace(get_platform_inst=lambda _: platform),
        platform_instance="fixture",
        application_id="appid",
        scope=SCOPE,
        binding_revision=1,
        adapter_sha256=source_hash,
        event_sha256=source_hash,
    )
    Plain = type("Plain", (), {})
    At = type("At", (), {"qq": "qq_official"})
    Event = type(
        "QQOfficialMessageEvent",
        (),
        {
            "__module__": "astrbot.core.platform.sources.qqofficial.qqofficial_message_event",
            "get_platform_id": lambda s: "fixture",
            "get_message_type": lambda s: SimpleNamespace(name="GROUP_MESSAGE"),
            "get_group_id": lambda s: "group-openid",
            "get_self_id": lambda s: "qq_official",
            "get_sender_id": lambda s: "member-openid",
            "get_messages": lambda s: [Plain(), At()],
            "get_message_str": lambda s: "hello",
            "is_at_or_wake_command": True,
            "message_obj": SimpleNamespace(message_id="source-event"),
            "bot": FAKE_CLIENT,
        },
    )
    resolved = binding.resolve(Event())
    assert resolved["scope"] == SCOPE and resolved["m3x_route"]["deadline"] is None
    assert resolved["m3x_route"]["account"] == KEY and resolved["directed"]
    binding.event_sha256 = "0" * 64
    with pytest.raises(StoreError, match="M3X_API_VERSION_MISMATCH"):
        binding.resolve(Event())
    binding.event_sha256 = source_hash
    platform.appid = "different"
    with pytest.raises(StoreError, match="UNTRUSTED_IDENTITY"):
        binding.resolve(Event())


def test_unbind_after_claim_blocks_final_submission(configured):
    async def run():
        runtime, service, cap, transport = await setup(configured, fixture=True)
        account = service.ensure_account(KEY)["id"]
        person = admin(service, cap)
        associate(service, cap, account, person)
        await receive(runtime)
        await runtime.run_next()
        transport.before_check = lambda: associate(
            service, cap, account, None, command="during-send", revision=2, old=person
        )
        result = await runtime.send_next()
        assert result["state"] == "failed" and not transport.submissions
        assert (
            runtime.repository.connection.execute(
                "SELECT kind FROM yy_delivery_receipts"
            ).fetchone()[0]
            == "not_applied"
        )
        await runtime.close()

    asyncio.run(run())


def test_unbind_during_model_response_preserves_cost_and_no_speech(configured):
    async def run():
        runtime, service, cap, transport = await setup(configured, fixture=True)
        account = service.ensure_account(KEY)["id"]
        person = admin(service, cap)
        associate(service, cap, account, person)
        reached, proceed = asyncio.Event(), asyncio.Event()

        async def runner(request, gateway, *, admission_check):
            result = await gateway.invoke(request, admission_check=admission_check)
            reached.set()
            await proceed.wait()
            return result

        runtime.runner = runner
        await receive(runtime)
        pending = asyncio.create_task(runtime.run_next())
        await reached.wait()
        associate(
            service, cap, account, None, command="during-model", revision=2, old=person
        )
        proceed.set()
        with pytest.raises(StoreError, match="IDENTITY_STALE"):
            await pending
        db = runtime.repository.connection
        assert not db.execute("SELECT 1 FROM yy_speeches").fetchone()
        assert (
            db.execute(
                "SELECT settled FROM yy_budget_buckets WHERE category='total'"
            ).fetchone()[0]
            > 0
        )
        assert not transport.submissions
        await runtime.close()

    asyncio.run(run())


def test_two_accounts_one_person_no_scope_or_permission_merge(configured):
    async def run():
        runtime, service, cap, _ = await setup(configured, fixture=True)
        a = service.ensure_account(KEY)["id"]
        second = AccountKey(
            "wechat",
            "wechat-instance",
            "wechat-app",
            "private_user",
            "",
            "member-openid",
        )
        b = service.ensure_account(second)["id"]
        person = admin(service, cap)
        associate(service, cap, a, person)
        associate(service, cap, b, person, command="bind-second")
        assert (
            service.snapshot(a)["person_id"]
            == service.snapshot(b)["person_id"]
            == person
        )
        assert a != b
        db = runtime.repository.connection
        assert (
            db.execute("SELECT count(*) FROM yy_person_binding_audit").fetchone()[0]
            == 2
        )
        assert db.execute("SELECT count(*) FROM yy_evidence").fetchone()[0] == 0
        assert db.execute("SELECT count(*) FROM yy_grants").fetchone()[0] == 0
        await runtime.close()

    asyncio.run(run())


def test_concurrent_binding_one_winner(configured):
    import concurrent.futures
    import threading
    from astrbot_plugin_yingying_core.store import Repository

    async def run():
        runtime, service, cap, _ = await setup(configured, fixture=False)
        account = service.ensure_account(KEY)["id"]
        one = admin(service, cap)
        two = service.create_person(
            capability=cap,
            command_id="person-two",
            operator="admin",
            source="local",
            verification_ref="case-two",
        )["person_id"]
        barrier = threading.Barrier(2)
        db_path = runtime.repository.path

        def worker(person, command):
            repo = Repository(db_path)
            local_cap = object()
            local = PersonService(
                repo, lambda: runtime.clock(), administrator_capability=local_cap
            )
            try:
                barrier.wait(timeout=10)
                try:
                    associate(local, local_cap, account, person, command=command)
                    return "won"
                except StoreError as error:
                    return error.code
            finally:
                repo.close()

        with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
            outcomes = await asyncio.gather(
                asyncio.wrap_future(pool.submit(worker, one, "race-one")),
                asyncio.wrap_future(pool.submit(worker, two, "race-two")),
            )
        assert sorted(outcomes) == ["REVISION_CONFLICT", "won"]
        assert service.snapshot(account)["person_id"] in {one, two}
        assert (
            runtime.repository.connection.execute(
                "SELECT count(*) FROM yy_person_binding_audit"
            ).fetchone()[0]
            == 1
        )
        await runtime.close()

    asyncio.run(run())


def test_mismatched_group_account_rejected_before_archival(configured):
    async def run():
        runtime, _, _, _ = await setup(configured, fixture=True)
        wrong = AccountKey(
            "qq_official",
            "fixture",
            "appid",
            "group_member_openid",
            "other-group",
            "member-openid",
        )
        with pytest.raises(StoreError, match="UNTRUSTED_IDENTITY"):
            await receive(runtime, key=wrong)
        assert not runtime.repository.connection.execute(
            "SELECT 1 FROM yy_evidence"
        ).fetchone()
        await runtime.close()

    asyncio.run(run())


def test_linked_person_private_claim_never_enters_group_context(configured):
    import json
    from astrbot_plugin_yingying_core.memory.claims import (
        Claims,
        ClaimCandidate,
        ConsolidationBatch,
        Support,
    )

    async def run():
        runtime, service, cap, _ = await setup(configured, fixture=True)
        a = service.ensure_account(KEY)["id"]
        private_key = AccountKey(
            "wechat", "fixture", "appid", "private_user", "", "member-openid"
        )
        b = service.ensure_account(private_key)["id"]
        person = admin(service, cap)
        associate(service, cap, a, person)
        associate(service, cap, b, person, command="bind-private")
        private_scope = str(ScopeKey("fixture", "appid", "private", "member-openid"))
        private = await runtime.accept(
            scope=private_scope,
            actor=ACTOR,
            external_id="private-old",
            text="secretprivate blueberry",
            directed=True,
        )
        claims = Claims(runtime.repository, runtime.clock, runtime.payloads.read)
        await claims.consolidate(
            ConsolidationBatch(
                command_id="private-claim",
                expected_revision=0,
                scope=private_scope,
                evidence_ids=(private["evidence_id"],),
                claims=(
                    ClaimCandidate(
                        subject_id=ACTOR.key,
                        aspect="hello",
                        value="secretprivate blueberry",
                        support=(
                            Support(
                                evidence_id=private["evidence_id"],
                                quote="secretprivate blueberry",
                            ),
                        ),
                    ),
                ),
            )
        )
        runtime.repository.connection.execute(
            "UPDATE yy_jobs SET state='cancelled' WHERE id=?", (private["job_id"],)
        )
        await receive(runtime)
        assert await runtime.run_next()
        assert "secretprivate" not in json.dumps(
            configured.provider.requests, ensure_ascii=False, default=str
        )
        assert (
            "secretprivate"
            not in runtime.repository.connection.execute(
                "SELECT request_json FROM yy_run_requests"
            ).fetchone()[0]
        )
        await runtime.close()

    asyncio.run(run())


def test_only_bound_account_projection_invalidates(configured):
    async def run():
        runtime, service, cap, _ = await setup(configured, fixture=False)
        account = service.ensure_account(KEY)["id"]
        db = runtime.repository.connection
        db.execute(
            "INSERT INTO yy_projections VALUES('affected',1,1,1,'role',?,'scope',?,'derived','0','fixture',1,'active')",
            (SCOPE, account),
        )
        db.execute(
            "INSERT INTO yy_projections VALUES('other',1,1,1,'role',?,'scope',?,'independent','0','fixture',1,'active')",
            (SCOPE, "unrelated"),
        )
        db.execute(
            "INSERT INTO yy_projection_dependencies VALUES('affected','person_account',?,1)",
            (account,),
        )
        person = admin(service, cap)
        associate(service, cap, account, person)
        assert tuple(
            db.execute(
                "SELECT status,text FROM yy_projections WHERE id='affected'"
            ).fetchone()
        ) == ("stale", "")
        assert tuple(
            db.execute(
                "SELECT status,text FROM yy_projections WHERE id='other'"
            ).fetchone()
        ) == ("active", "independent")
        await runtime.close()

    asyncio.run(run())


def test_restart_preserves_binding_and_never_replays_submitted(configured):
    async def run():
        runtime, service, cap, transport = await setup(configured, fixture=True)
        account = service.ensure_account(KEY)["id"]
        person = admin(service, cap)
        associate(service, cap, account, person)
        await receive(runtime)
        assert await runtime.run_next()
        assert (await runtime.send_next())["state"] == "submitted"
        await runtime.close()
        fresh = FixtureTransport()

        async def runner(request, gateway, *, admission_check=None):
            return await gateway.invoke(request, admission_check=admission_check)

        resumed = configured.create(transport=fresh, conversation_runner=runner)
        await resumed.start(deletion_manifest=(), legacy_writers_stopped=True)
        new_cap = object()
        persons = PersonService(
            resumed.repository, resumed.clock, administrator_capability=new_cap
        )
        resumed.install_m3x_scope(
            scope=SCOPE,
            platform_type="qq_official",
            platform_instance="fixture",
            application_id="appid",
            binding_revision=1,
            persons=persons,
            fixture=True,
        )
        assert persons.snapshot(account)["person_id"] == person
        assert await resumed.send_next() is None and not fresh.submissions
        assert resumed.repository.connection.execute(
            "SELECT state FROM yy_speeches"
        ).fetchone()[0] in {"submitted", "uncertain"}
        await resumed.close()

    asyncio.run(run())


def test_upgrade_23_to_24_twice_with_integrity(tmp_path):
    import shutil
    from astrbot_plugin_yingying_core.store import Repository

    source = Path(__file__).parents[1] / "migrations"
    old = tmp_path / "prior"
    old.mkdir()
    for file in source.glob("[0-9][0-9][0-9]_*.sql"):
        if int(file.name[:3]) <= 23:
            shutil.copyfile(file, old / file.name)
    repo = Repository(tmp_path / "m3x-upgrade.db")
    repo.migrate(now_ms=1, directory=old)
    before = dict(
        repo.connection.execute("SELECT version,checksum FROM yy_schema_migrations")
    )
    assert len(before) == 23
    repo.migrate(now_ms=2)
    repo.migrate(now_ms=3)
    after = dict(
        repo.connection.execute("SELECT version,checksum FROM yy_schema_migrations")
    )
    assert 62 in after and all(after[k] == v for k, v in before.items())
    assert repo.connection.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
    assert not repo.connection.execute("PRAGMA foreign_key_check").fetchall()
    repo.close()


def test_channel_revocation_during_claim_blocks_fixture_submission(configured):
    async def run():
        runtime, _, _, transport = await setup(configured, fixture=True)
        await receive(runtime)
        assert await runtime.run_next()
        transport.before_check = lambda: runtime.revoke_m3x_scope(
            scope=SCOPE, expected_revision=1
        )
        result = await runtime.send_next()
        assert result["state"] == "failed" and not transport.submissions
        assert runtime.repository.connection.execute(
            "SELECT binding_revision,mode FROM yy_m3x_scopes"
        ).fetchone()[:] == (2, "blocked")
        with pytest.raises(StoreError, match="REVISION_CONFLICT"):
            runtime.revoke_m3x_scope(scope=SCOPE, expected_revision=1)
        await runtime.close()

    asyncio.run(run())


def test_native_shaped_event_through_runtime_fake_send(configured, monkeypatch):
    async def run():
        runtime, _, _, transport = await setup(configured, fixture=True)
        platform_module = (
            "astrbot.core.platform.sources.qqofficial.qqofficial_platform_adapter"
        )
        event_module = (
            "astrbot.core.platform.sources.qqofficial.qqofficial_message_event"
        )
        monkeypatch.setitem(
            sys.modules, platform_module, SimpleNamespace(__file__=__file__)
        )
        monkeypatch.setitem(
            sys.modules, event_module, SimpleNamespace(__file__=__file__)
        )
        source_hash = hashlib.sha256(Path(__file__).read_bytes()).hexdigest()
        Platform = type(
            "Platform",
            (),
            {
                "__module__": platform_module,
                "appid": "appid",
                "get_client": lambda s: FAKE_CLIENT,
                "meta": lambda s: SimpleNamespace(id="fixture"),
            },
        )
        platform = Platform()
        Plain = type("Plain", (), {})
        At = type("At", (), {"qq": "qq_official"})
        Event = type(
            "QQOfficialMessageEvent",
            (),
            {
                "__module__": event_module,
                "get_platform_id": lambda s: "fixture",
                "get_message_type": lambda s: SimpleNamespace(name="GROUP_MESSAGE"),
                "get_group_id": lambda s: "group-openid",
                "get_sender_id": lambda s: "member-openid",
                "get_self_id": lambda s: "qq_official",
                "get_messages": lambda s: [Plain(), At()],
                "get_message_str": lambda s: "hello",
                "is_at_or_wake_command": True,
                "message_obj": SimpleNamespace(message_id="native-fake"),
                "bot": FAKE_CLIENT,
            },
        )
        binding = OfficialQQIngress(
            SimpleNamespace(get_platform_inst=lambda _: platform),
            platform_instance="fixture",
            application_id="appid",
            scope=SCOPE,
            binding_revision=1,
            adapter_sha256=source_hash,
            event_sha256=source_hash,
        )
        incoming = binding.resolve(Event())
        assert incoming["m3x_route"]["deadline"] is None
        # Only the dedicated no-network fixture supplies this synthetic deadline.
        incoming["m3x_route"]["deadline"] = runtime.clock() + 60000
        await runtime.accept(**incoming)
        assert await runtime.run_next()
        assert (await runtime.send_next())["state"] == "submitted"
        assert len(configured.provider.requests) == len(transport.submissions) == 1
        await runtime.close()

    asyncio.run(run())
