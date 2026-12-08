"""Offline upgrade coverage for the self-experience audience schema."""

import asyncio
import hashlib
import json
import shutil
from contextlib import closing
from pathlib import Path

import pytest

from astrbot_plugin_yingying_core.context import Context, ContextRequest
from astrbot_plugin_yingying_core.contracts import Actor, EvidenceRef, InputEvent, ScopeKey
from astrbot_plugin_yingying_core.ingress import Ingress
from astrbot_plugin_yingying_core.store import Repository


SOURCE_SCOPE = str(ScopeKey("official", "app-123", "group", "group-100"))
OTHER_SCOPE = str(ScopeKey("official", "app-123", "group", "group-200"))
ACTOR = Actor(platform_instance="official", account_id="member-alice", kind="member")
EXPERIENCE_ID = "legacy-self-experience"
EXPERIENCE_REVISION = 3
EXPERIENCE_TEXT = "我发现排查问题时先缩小范围，更容易找到原因。"
LEGACY_TIME = 1_764_554_400_000
UPGRADE_TIME = LEGACY_TIME + 1_000


def migration_history(repo):
    return [tuple(row) for row in repo.connection.execute(
        "SELECT version, checksum, applied_at FROM yy_schema_migrations ORDER BY version"
    )]


@pytest.fixture
def legacy_experience(tmp_path):
    migrations = Path(__file__).resolve().parents[1] / "migrations"
    previous = tmp_path / "pre_070"
    previous.mkdir()
    for migration in migrations.glob("[0-9][0-9][0-9]_*.sql"):
        if int(migration.name[:3]) <= 69:
            shutil.copyfile(migration, previous / migration.name)

    database = tmp_path / "upgrade_070.sqlite3"
    with closing(Repository(database)) as repo:
        repo.migrate(now_ms=LEGACY_TIME, directory=previous)
        history = migration_history(repo)
        assert [row[0] for row in history] == list(range(1, 70))

        source_text = "昨晚终于和大家一起查清那个复杂问题了。"
        event = InputEvent(
            command_id="legacy-message",
            scope=SOURCE_SCOPE,
            kind="message",
            occurred_at=LEGACY_TIME,
            actor=ACTOR,
            payload_ref="fixture:legacy-message",
            digest=hashlib.sha256(source_text.encode()).hexdigest(),
            external_message_id="legacy-message",
        )
        evidence_id = asyncio.run(Ingress(repo, lambda: LEGACY_TIME).accept(event)).evidence_id
        with repo.transaction() as conn:
            conn.execute(
                "INSERT INTO yy_self_experiences "
                "(id, revision, created_at, updated_at, scope, topic_key, text, source_evidence_ids_json) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    EXPERIENCE_ID, EXPERIENCE_REVISION, LEGACY_TIME, LEGACY_TIME,
                    SOURCE_SCOPE, "排查问题", EXPERIENCE_TEXT, json.dumps([evidence_id]),
                ),
            )
            conn.execute(
                "INSERT INTO yy_self_experience_deps "
                "(experience_id, evidence_id, evidence_revision) VALUES (?, ?, 1)",
                (EXPERIENCE_ID, evidence_id),
            )
    return database, history


def test_migration_069_to_070_preserves_history_and_is_idempotent(legacy_experience):
    database, previous_history = legacy_experience
    with closing(Repository(database)) as repo:
        repo.migrate(now_ms=UPGRADE_TIME)
        history = migration_history(repo)
        assert history[:-1] == previous_history
        assert (history[-1][0], history[-1][2]) == (70, UPGRADE_TIME)

    with closing(Repository(database)) as repo:
        repo.migrate(now_ms=UPGRADE_TIME + 1_000)
        assert migration_history(repo) == history
        conn = repo.connection
        cross_scope = next(
            col for col in conn.execute("PRAGMA table_info(yy_self_experiences)")
            if col["name"] == "cross_scope"
        )
        assert (cross_scope["type"], cross_scope["dflt_value"]) == ("INTEGER", "0")
        row = conn.execute(
            "SELECT scope, revision, text, status, cross_scope FROM yy_self_experiences WHERE id=?",
            (EXPERIENCE_ID,),
        ).fetchone()
        assert tuple(row) == (SOURCE_SCOPE, EXPERIENCE_REVISION, EXPERIENCE_TEXT, "active", 0)
        assert conn.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
        assert conn.execute("PRAGMA foreign_key_check").fetchall() == []


def test_migrated_self_experience_available_only_in_its_scope_by_default(legacy_experience):
    database, _ = legacy_experience
    with closing(Repository(database)) as repo:
        repo.migrate(now_ms=UPGRADE_TIME)
        context = Context(repo, lambda: UPGRADE_TIME)

        def build_for(scope):
            return context.build(
                ContextRequest(
                    purpose="chat",
                    scope=scope,
                    actor=ACTOR,
                    topic="排查问题",
                    input_cap=4000,
                    persona_version="v1",
                    system_prompt="你是盈盈。",
                    state_revision=0,
                    current_message={"role": "user", "content": "最近排查问题顺利吗？"},
                ),
                include_memory=True,
                include_self_experiences=True,
            )

        refs = (EvidenceRef(id=EXPERIENCE_ID, revision=EXPERIENCE_REVISION),)
        same_scope = build_for(SOURCE_SCOPE)
        assert same_scope.self_experience_refs == refs
        assert any(EXPERIENCE_TEXT in message["content"] for message in same_scope.messages)

        other_scope = build_for(OTHER_SCOPE)
        assert not other_scope.self_experience_refs
        assert all(EXPERIENCE_TEXT not in message["content"] for message in other_scope.messages)

        # Prove the migrated default alone kept this relevant insight in its source scope.
        with repo.transaction() as conn:
            conn.execute("UPDATE yy_self_experiences SET cross_scope=1 WHERE id=?", (EXPERIENCE_ID,))
        assert build_for(OTHER_SCOPE).self_experience_refs == refs
