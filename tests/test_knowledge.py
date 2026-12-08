"""Verify KB metadata transactions with a fake index-readiness observer."""

import sqlite3

import pytest
from astrbot_plugin_yingying_core.knowledge import KBEntry, Knowledge
from astrbot_plugin_yingying_core.store import Repository, StoreError


@pytest.fixture
def knowledge(tmp_path):
    repo = Repository(tmp_path / "knowledge.db")
    repo.migrate(now_ms=1)
    service = Knowledge(repo, lambda: 100)
    yield service
    repo.close()


def test_staged_index_never_replaces_active_without_readiness(knowledge):
    entry = KBEntry(
        entry_id="story",
        domain="canon",
        doc_ref="kb:story-v1",
        source_ref="source:fixture",
        version="v1",
        viewpoint="player_known",
        digest="a" * 64,
    )
    batch = knowledge.stage(command_id="stage", index_ref="index:v1", entries=(entry,))
    with pytest.raises(StoreError, match="KB_INDEX_NOT_VERIFIED"):
        knowledge.activate(
            command_id="activate", batch_id=batch["id"], expected_revision=0
        )
    assert not knowledge.repository.connection.execute(
        "SELECT 1 FROM yy_kb_state"
    ).fetchone()
    knowledge.index_ready_probe = lambda index, digest: (
        index == "index:v1" and digest == batch["digest"]
    )
    result = knowledge.activate(
        command_id="activate", batch_id=batch["id"], expected_revision=0
    )
    assert result["revision"] == 1
    assert (
        knowledge.activate(
            command_id="activate", batch_id=batch["id"], expected_revision=0
        )
        == result
    )
    assert (
        knowledge.repository.connection.execute(
            "SELECT viewpoint FROM yy_kb_manifest"
        ).fetchone()[0]
        == "player_known"
    )


def test_kb_activation_failure_keeps_old_mapping_and_immutable_version(knowledge):
    knowledge.index_ready_probe = lambda *args: True
    entry = KBEntry(
        entry_id="story",
        domain="canon",
        doc_ref="kb:v1",
        source_ref="source:fixture",
        version="v1",
        viewpoint="player_known",
        digest="a" * 64,
    )
    first = knowledge.stage(command_id="first", index_ref="index:v1", entries=(entry,))
    knowledge.activate(
        command_id="activate-first", batch_id=first["id"], expected_revision=0
    )
    with pytest.raises(StoreError, match="KB_VERSION_CONFLICT"):
        knowledge.stage(
            command_id="conflict",
            index_ref="index:v1-other",
            entries=(entry.model_copy(update={"digest": "b" * 64}),),
        )
    old_id = knowledge.repository.connection.execute(
        "SELECT id FROM yy_kb_manifest"
    ).fetchone()[0]
    second = knowledge.stage(
        command_id="second",
        index_ref="index:v2",
        entries=(
            entry.model_copy(
                update={
                    "version": "v2",
                    "doc_ref": "kb:v2",
                    "supersedes_id": old_id,
                    "digest": "b" * 64,
                }
            ),
        ),
    )
    db = knowledge.repository.connection
    db.execute(
        "CREATE TEMP TRIGGER reject_kb_switch BEFORE UPDATE ON main.yy_kb_state BEGIN SELECT RAISE(ABORT,'fixture mapping rollback'); END"
    )
    with pytest.raises(sqlite3.IntegrityError):
        knowledge.activate(
            command_id="switch", batch_id=second["id"], expected_revision=1
        )
    assert (
        db.execute("SELECT active_batch_id FROM yy_kb_state").fetchone()[0]
        == first["id"]
    )
    assert (
        db.execute(
            "SELECT status FROM yy_kb_manifest WHERE id=?", (old_id,)
        ).fetchone()[0]
        == "active"
    )
    db.execute("DROP TRIGGER reject_kb_switch")
    assert (
        knowledge.activate(
            command_id="switch", batch_id=second["id"], expected_revision=1
        )["revision"]
        == 2
    )
    assert db.execute("SELECT count(*) FROM yy_kb_manifest").fetchone()[0] == 2
    assert (
        db.execute(
            "SELECT status FROM yy_kb_manifest WHERE id=?", (old_id,)
        ).fetchone()[0]
        == "superseded"
    )


def test_only_changed_entry_dependencies_are_invalidated(knowledge):
    knowledge.index_ready_probe = lambda *args: True
    changed = KBEntry(
        entry_id="changed",
        domain="canon",
        doc_ref="kb:a",
        source_ref="source:a",
        version="v1",
        viewpoint="player_known",
        digest="a" * 64,
    )
    same = KBEntry(
        entry_id="same",
        domain="canon",
        doc_ref="kb:b",
        source_ref="source:b",
        version="v1",
        viewpoint="user_confirmed_mapping",
        digest="b" * 64,
    )
    batch = knowledge.stage(
        command_id="stage", index_ref="index:v1", entries=(changed, same)
    )
    knowledge.activate(command_id="activate", batch_id=batch["id"], expected_revision=0)
    db = knowledge.repository.connection
    manifest = {
        row["entry_id"]: row["id"] for row in db.execute("SELECT * FROM yy_kb_manifest")
    }
    for entry_id, identity in manifest.items():
        db.execute(
            "INSERT INTO yy_projections VALUES(?,1,1,1,'role','internal/yingying','internal',?,'fixture text','0','fixture',1,'active')",
            (entry_id, entry_id),
        )
        db.execute(
            "INSERT INTO yy_projection_dependencies VALUES(?,'kb_entry',?,1)",
            (entry_id, identity),
        )
    next_batch = knowledge.stage(
        command_id="stage-next",
        index_ref="index:v2",
        entries=(
            changed.model_copy(
                update={
                    "version": "v2",
                    "digest": "c" * 64,
                    "supersedes_id": manifest["changed"],
                }
            ),
            same,
        ),
    )
    knowledge.activate(
        command_id="activate-next", batch_id=next_batch["id"], expected_revision=1
    )
    assert (
        db.execute(
            "SELECT text,status FROM yy_projections WHERE id='changed'"
        ).fetchone()[0]
        == ""
    )
    assert (
        db.execute("SELECT status FROM yy_projections WHERE id='changed'").fetchone()[0]
        == "stale"
    )
    assert (
        db.execute("SELECT text FROM yy_projections WHERE id='same'").fetchone()[0]
        == "fixture text"
    )
    assert (
        db.execute(
            "SELECT viewpoint FROM yy_kb_manifest WHERE entry_id='changed' AND version='v2'"
        ).fetchone()[0]
        == "player_known"
    )
