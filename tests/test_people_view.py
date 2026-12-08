"""Dashboard people view: read-only projection plus audited manual associations."""

import asyncio
import json
from html.parser import HTMLParser
from pathlib import Path
from types import SimpleNamespace

from astrbot_plugin_yingying_core.person import PersonService
from astrbot_plugin_yingying_core.settings_view import SettingsView
from test_m3x_qq_native import SCOPE, construct, drain, event, receive
from test_plugin_mvp0 import fake_http

ROUTE = "/astrbot_plugin_yingying_core/memory_people"


def people_view(runtime):
    plugin = SimpleNamespace(
        config={"enabled": True},
        runtime=runtime,
        lifecycle_error=None,
        startup=None,
    )
    if runtime is not None:
        runtime.state = "ready"
    return SettingsView(plugin), plugin


async def started(tmp_path, monkeypatch):
    runtime, binding, deletions, _, _ = construct(tmp_path, monkeypatch)
    capability = object()
    service = PersonService(
        runtime.repository, runtime.clock, administrator_capability=capability
    )
    await runtime.start(deletion_manifest=deletions, legacy_writers_stopped=True)
    runtime.install_m3x_scope(
        scope=SCOPE,
        platform_type="qq_official",
        platform_instance="official",
        application_id="app-123",
        binding_revision=1,
        persons=service,
        native=True,
    )
    runtime.person_admin_capability = capability
    return runtime, binding


async def one_message(runtime, binding, monkeypatch, name="one"):
    fake_http(monkeypatch)
    sends = []
    await receive(runtime, binding, event(name, sends))
    await drain(runtime)
    await runtime.send_next()
    return sends


def test_people_routes_register_with_settings_and_activity():
    handlers = {}
    context = SimpleNamespace(
        register_web_api=lambda route, handler, methods, _: handlers.update(
            {(route, methods[0]): handler}
        ),
        get_platform_inst=lambda _: None,
        get_config=lambda: {},
    )
    SettingsView(
        SimpleNamespace(config={}, runtime=None, lifecycle_error=None, startup=None)
    ).register(context)
    assert (ROUTE, "GET") in handlers and (ROUTE, "POST") in handlers
    for other in (
        "/astrbot_plugin_yingying_core/settings",
        "/astrbot_plugin_yingying_core/activity",
    ):
        assert any(key[0] == other for key in handlers)


def test_people_read_only_without_core():
    view, plugin = people_view(None)
    plugin.runtime = None
    data = asyncio.run(view.people())["data"]
    assert data["state"] == "idle"
    assert data["people"] is None and data["issue"] is None
    assert view.people_update({"op": "create_person"})["message"] == "CORE_NOT_READY"


def test_read_people_lists_unbound_then_bind_and_audit(tmp_path, monkeypatch):
    async def run():
        runtime, binding = await started(tmp_path, monkeypatch)
        view, _ = people_view(runtime)
        await one_message(runtime, binding, monkeypatch)
        conn = runtime.repository.connection
        conn.execute(
            "UPDATE yy_message_observations SET display_name='阿盈' WHERE display_name IS NULL"
        )
        people = (await view.people())["data"]["people"]
        assert people["admin_available"]
        assert people["counts"]["accounts"] == 1
        assert people["counts"]["unbound"] == 1
        assert people["counts"]["persons"] == 0
        assert people["counts"]["active_claims"] == 0
        assert people["counts"]["projections"] == 0
        assert people["counts"]["messages"] >= 1
        account = people["unbound"][0]
        assert account["display_name"] == "阿盈"
        assert account["revision"] == 1 and account["person_id"] is None
        assert account["platform_type"] == "qq_official"
        assert people["persons"] == [] and people["audit"] == []
        person_id = view.people_update(
            {"op": "create_person", "verification_ref": "线下确认是同一个人"}
        )["data"]["person_id"]
        bound = view.people_update({
            "op": "bind",
            "account_id": account["id"],
            "person_id": person_id,
            "expected_revision": 1,
            "expected_person_id": None,
            "verification_ref": "线下确认是同一个人",
        })
        assert bound["status"] == "success"
        assert bound["data"] == {
            "account_id": account["id"], "person_id": person_id, "revision": 2,
        }
        people = (await view.people())["data"]["people"]
        assert people["counts"]["unbound"] == 0
        assert [a["id"] for a in people["persons"][0]["accounts"]] == [account["id"]]
        audit = people["audit"][0]
        assert audit["old_person_id"] is None and audit["new_person_id"] == person_id
        assert audit["operator"] == "dashboard"
        assert audit["source"] == "yingying-memory-people-view"
        assert audit["verification_ref"] == "线下确认是同一个人"
        moved_out = view.people_update({
            "op": "bind",
            "account_id": account["id"],
            "person_id": None,
            "expected_revision": 2,
            "expected_person_id": person_id,
            "verification_ref": "移错了",
        })
        assert moved_out["status"] == "success"
        people = (await view.people())["data"]["people"]
        assert people["counts"]["unbound"] == 1 and people["persons"][0]["accounts"] == []
        await runtime.close()

    asyncio.run(run())


def test_bind_and_merge_reject_invalid_requests(tmp_path, monkeypatch):
    async def run():
        runtime, binding = await started(tmp_path, monkeypatch)
        view, plugin = people_view(runtime)
        await one_message(runtime, binding, monkeypatch)
        conn = runtime.repository.connection
        account = dict(
            conn.execute(
                "SELECT id,revision,person_id FROM yy_person_accounts"
            ).fetchone()
        )
        before = conn.execute(
            "SELECT COUNT(*) FROM yy_person_binding_audit"
        ).fetchone()[0]
        plugin.runtime = None
        assert view.people_update({"op": "create_person", "verification_ref": "x"})[
            "message"
        ] == "CORE_NOT_READY"
        plugin.runtime = runtime
        saved, runtime.person_admin_capability = runtime.person_admin_capability, None
        assert view.people_update({"op": "create_person", "verification_ref": "x"})[
            "message"
        ] == "ADMIN_CAPABILITY_REQUIRED"
        runtime.person_admin_capability = saved
        assert view.people_update({"op": "nope", "verification_ref": "x"})[
            "message"
        ] == "INVALID_INPUT"
        assert view.people_update({"op": "bind", "verification_ref": "x"})[
            "message"
        ] == "INVALID_INPUT"
        assert view.people_update({"op": "create_person", "verification_ref": "  "})[
            "message"
        ] == "VERIFICATION_REQUIRED"
        assert view.people_update({
            "op": "bind",
            "account_id": account["id"],
            "person_id": None,
            "expected_revision": 5,
            "expected_person_id": None,
            "verification_ref": "x",
        })["message"] == "REVISION_CONFLICT"
        first = view.people_update(
            {"op": "create_person", "verification_ref": "a"}
        )["data"]["person_id"]
        assert view.people_update({
            "op": "bind",
            "account_id": account["id"],
            "person_id": first,
            "expected_revision": 1,
            "expected_person_id": "wrong-person",
            "verification_ref": "x",
        })["message"] == "BINDING_CONFLICT"
        assert view.people_update({
            "op": "merge_persons",
            "source_person_id": first,
            "target_person_id": first,
            "verification_ref": "x",
        })["message"] == "PERSON_SAME"
        assert view.people_update({
            "op": "merge_persons",
            "source_person_id": "ghost",
            "target_person_id": first,
            "verification_ref": "x",
        })["message"] == "PERSON_NOT_FOUND"
        assert view.people_update({
            "op": "bind",
            "account_id": account["id"],
            "person_id": "ghost",
            "expected_revision": 1,
            "expected_person_id": None,
            "verification_ref": "x",
        })["message"] == "PERSON_NOT_FOUND"
        assert conn.execute(
            "SELECT COUNT(*) FROM yy_person_binding_audit"
        ).fetchone()[0] == before
        row = conn.execute(
            "SELECT revision,person_id FROM yy_person_accounts WHERE id=?",
            (account["id"],),
        ).fetchone()
        assert row["revision"] == 1 and row["person_id"] is None
        await runtime.close()

    asyncio.run(run())


def test_merge_persons_moves_accounts_and_stales_speeches(tmp_path, monkeypatch):
    async def run():
        runtime, binding = await started(tmp_path, monkeypatch)
        view, _ = people_view(runtime)
        await one_message(runtime, binding, monkeypatch)
        conn = runtime.repository.connection
        account = dict(
            conn.execute(
                "SELECT id,revision,person_id FROM yy_person_accounts"
            ).fetchone()
        )
        first = view.people_update(
            {"op": "create_person", "verification_ref": "a"}
        )["data"]["person_id"]
        second = view.people_update(
            {"op": "create_person", "verification_ref": "b"}
        )["data"]["person_id"]
        view.people_update({
            "op": "bind",
            "account_id": account["id"],
            "person_id": first,
            "expected_revision": 1,
            "expected_person_id": None,
            "verification_ref": "a",
        })
        conn.execute(
            "INSERT INTO yy_speeches VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            ("speech-1", 1, 0, 0, SCOPE, "cause-1", "proactive", "text-ref",
             "queued", 1, 0, None, "[]", None),
        )
        conn.execute(
            "INSERT INTO yy_m3x_speech_identity VALUES(?,?,?,?,?)",
            ("speech-1", SCOPE, account["id"], 1, first),
        )
        conn.execute(
            "INSERT INTO yy_outbox VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            ("outbox-1", 1, 0, 0, "speech", SCOPE, "speech-1", "prepared", 0, 0,
             None, None, 0, 0),
        )
        merged = view.people_update({
            "op": "merge_persons",
            "source_person_id": first,
            "target_person_id": second,
            "verification_ref": "同一个人",
        })
        assert merged["status"] == "success"
        assert merged["data"]["moved"] == [
            {"account_id": account["id"], "revision": 3}
        ]
        row = conn.execute(
            "SELECT person_id,revision FROM yy_person_accounts WHERE id=?",
            (account["id"],),
        ).fetchone()
        assert row["person_id"] == second and row["revision"] == 3
        assert conn.execute(
            "SELECT state FROM yy_outbox WHERE id='outbox-1'"
        ).fetchone()[0] == "dead"
        assert conn.execute(
            "SELECT state FROM yy_speeches WHERE id='speech-1'"
        ).fetchone()[0] == "stale"
        audit = dict(
            conn.execute(
                "SELECT old_person_id,new_person_id,verification_ref "
                "FROM yy_person_binding_audit ORDER BY at DESC, revision DESC"
            ).fetchone()
        )
        assert (audit["old_person_id"], audit["new_person_id"]) == (first, second)
        assert audit["verification_ref"] == "同一个人"
        people = (await view.people())["data"]["people"]
        by_person = {person["id"]: person for person in people["persons"]}
        assert by_person[first]["accounts"] == []
        assert by_person[second]["accounts"][0]["id"] == account["id"]
        await runtime.close()

    asyncio.run(run())


def test_read_people_shows_memory_projection_and_claims(tmp_path, monkeypatch):
    async def run():
        runtime, binding = await started(tmp_path, monkeypatch)
        view, _ = people_view(runtime)
        await one_message(runtime, binding, monkeypatch)
        conn = runtime.repository.connection
        evidence = conn.execute(
            "SELECT id FROM yy_evidence WHERE kind='message'"
        ).fetchone()["id"]
        conn.execute(
            "INSERT INTO yy_projections VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)",
            ("proj-1", 1, 0, 0, "self", SCOPE, "internal", "subject-1",
             "记" * 900, "wm", "digest", 1, "active"),
        )
        conn.execute(
            "INSERT INTO yy_claims VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            ("claim-1", 1, 0, 0, SCOPE, "internal", "subject-1", "偏好", "",
             json.dumps({"value": "喜欢安静"}, ensure_ascii=False), "reported",
             "active", 0, None, None, 0, 0, 30),
        )
        conn.execute(
            "INSERT INTO yy_memory_watermarks VALUES(?,?,?,?,?,?,?,?)",
            ("wm-1", 1, 0, 0, SCOPE, 0, evidence, 1),
        )
        people = (await view.people())["data"]["people"]
        assert people["counts"]["projections"] == 1
        assert people["counts"]["active_claims"] == 1
        projection = people["projections"][0]
        assert projection["kind"] == "self"
        assert projection["text"] == "记" * 600
        claim = people["claims"][0]
        assert json.loads(claim["value_json"])["value"] == "喜欢安静"
        assert claim["epistemic"] == "reported" and claim["salience"] == 30
        assert people["watermarks"] == [
            {"scope": SCOPE, "through_at": 0, "updated_at": 0}
        ]
        await runtime.close()

    asyncio.run(run())


class _PeopleIdCollector(HTMLParser):
    def __init__(self):
        super().__init__()
        self.ids = set()

    def handle_starttag(self, tag, attrs):
        for name, value in attrs:
            if name == "id" and value:
                self.ids.add(value)


def test_people_frontend_assets_wire_memory_management_preview_audit_and_ops(
    tmp_path, monkeypatch
):
    view_dir = Path(__file__).resolve().parents[1] / "views" / "盈盈面板"
    html_text = (view_dir / "index.html").read_text(encoding="utf-8")
    js_text = (view_dir / "people.js").read_text(encoding="utf-8")

    parser = _PeopleIdCollector()
    parser.feed(html_text)
    for legacy_id in (
        "unbound",
        "persons",
        "projections",
        "claims",
        "audit",
        "confirm-dialog",
        "confirm-reason",
    ):
        assert legacy_id in parser.ids, f"legacy ID removed: {legacy_id}"
    for new_id in (
        "account-links-panel",
        "account-links",
        "account-links-empty",
        "memory-mgmt-hint",
        "memory-mgmt-panel",
        "memory-status-filter",
        "memory-mgmt-list",
        "duplicate-preview-panel",
        "duplicate-preview-list",
        "memory-audit-panel",
        "memory-audit-list",
        "group-expr-panel",
        "group-expr-list",
        "confirm-value-group",
        "confirm-value",
    ):
        assert new_id in parser.ids, f"missing people UI element: {new_id}"

    for token in (
        "link_candidates",
        "approve_link_candidate",
        "reject_link_candidate",
        "revoke_link_candidate",
        "memory_management",
        "duplicate_previews",
        "management_audit",
        "evidence_sources",
        "applicable_scope",
        "timeliness",
        "history",
        "correct_claim",
        "revoke_claim",
        "group_expressions",
        "revoke_group_expression",
        "CLAIM_REVISION_CONFLICT",
    ):
        assert token in js_text, f"missing JS handling for {token}"

    # Verify read_people payload matches frontend expectations when expanded view is enabled.
    async def run():
        runtime, binding = await started(tmp_path, monkeypatch)
        view, _ = people_view(runtime)
        await one_message(runtime, binding, monkeypatch)
        runtime.release_profile = runtime.release_profile.model_copy(
            update={"memory_management_view_enabled": True}
        )
        conn = runtime.repository.connection
        ev_id = conn.execute("SELECT id FROM yy_evidence WHERE kind='message'").fetchone()["id"]
        with runtime.repository.transaction() as tx:
            tx.execute(
                "INSERT INTO yy_claims VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (
                    "claim-a", 1, 10, 10, SCOPE, "scope", "official/app-123:u1", "喜好", "",
                    json.dumps({"value": "冰美式"}, ensure_ascii=False), "reported",
                    "active", 10, None, None, 1, 10, 40,
                ),
            )
            tx.execute(
                "INSERT INTO yy_claims VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (
                    "claim-b", 1, 20, 20, SCOPE, "scope", "official/app-123:u1", "喜好", "",
                    json.dumps({"value": "热美式"}, ensure_ascii=False), "reported",
                    "active", 20, None, None, 1, 20, 40,
                ),
            )
            tx.execute(
                "INSERT OR IGNORE INTO yy_evidence_links VALUES('claim','claim-a',?,'source')",
                (ev_id,),
            )
        ppl = (await view.people())["data"]["people"]
        mgmt = ppl["memory_management"]
        assert mgmt["enabled"] is True
        assert len(mgmt["memories"]) == 2
        assert len(mgmt["duplicate_previews"]) == 1
        assert len(mgmt["duplicate_previews"][0]["claims"]) == 2
        res = view.people_update(
            {
                "op": "correct_claim",
                "claim_id": "claim-a",
                "expected_revision": 1,
                "new_value": "低因拿铁",
                "verification_ref": "前端联调测试更正",
            }
        )
        assert res["status"] == "success"
        ppl_after = (await view.people())["data"]["people"]
        assert len(ppl_after["memory_management"]["management_audit"]) == 1
        assert ppl_after["memory_management"]["management_audit"][0]["operation"] == "correct"
        await runtime.close()

    asyncio.run(run())
