"""Transaction and recovery tests using local temporary databases only."""

import shutil
import sqlite3
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest
from astrbot_plugin_yingying_core.store import Repository, StoreError


@pytest.fixture
def repo(tmp_path):
    store = Repository(tmp_path / "memory.db")
    store.migrate(now_ms=1)
    yield store
    store.close()


def test_migration_preserves_legacy_and_repeats(tmp_path):
    path = tmp_path / "memory.db"
    with sqlite3.connect(path) as db:
        db.execute("CREATE TABLE raw_messages(id INTEGER PRIMARY KEY, text TEXT)")
        db.execute("INSERT INTO raw_messages VALUES(1, 'synthetic legacy')")
    repo = Repository(path)
    repo.migrate(now_ms=1)
    first = list(repo.connection.execute("SELECT * FROM yy_schema_migrations"))
    repo.migrate(now_ms=2)
    assert [tuple(r) for r in first] == [
        tuple(r) for r in repo.connection.execute("SELECT * FROM yy_schema_migrations")
    ]
    assert (
        repo.connection.execute("SELECT text FROM raw_messages").fetchone()[0]
        == "synthetic legacy"
    )
    repo.close()


def test_commit_failure_rolls_back(repo):
    repo.connection.execute("CREATE TABLE parent(id INTEGER PRIMARY KEY)")
    repo.connection.execute(
        "CREATE TABLE child(id INTEGER REFERENCES parent(id) DEFERRABLE INITIALLY DEFERRED)"
    )
    with pytest.raises(sqlite3.IntegrityError):
        with repo.transaction() as db:
            db.execute("INSERT INTO child VALUES(9)")
            db.execute("INSERT INTO yy_commands VALUES('failed', 'hash', '{}')")
    assert not repo.connection.in_transaction
    assert repo.connection.execute("SELECT count(*) FROM child").fetchone()[0] == 0
    assert (
        repo.connection.execute("SELECT count(*) FROM yy_commands").fetchone()[0] == 0
    )


def test_begin_failure_does_not_run_body(repo):
    contender = Repository(repo.path, timeout=0)
    with repo.transaction():
        with pytest.raises(sqlite3.OperationalError):
            with contender.transaction():
                pytest.fail("body ran after failed BEGIN")
    contender.close()


def test_nested_transaction_rejected(repo):
    with pytest.raises(StoreError, match="NESTED_TRANSACTION"):
        with repo.transaction() as db:
            db.execute("INSERT INTO yy_commands VALUES('nested', 'hash', '{}')")
            with repo.transaction():
                pass
    assert (
        repo.connection.execute("SELECT count(*) FROM yy_commands").fetchone()[0] == 0
    )


def test_idempotency_and_concurrency(repo):
    def run(_):
        local = Repository(repo.path)
        try:
            return local.command("one", {"revision": 0}, lambda db: {"result": "same"})
        finally:
            local.close()

    with ThreadPoolExecutor(max_workers=2) as pool:
        assert list(pool.map(run, range(2))) == [{"result": "same"}] * 2
    with pytest.raises(StoreError, match="IDEMPOTENCY_CONFLICT"):
        repo.command("one", {"revision": 1}, lambda db: {})
    assert (
        repo.connection.execute("SELECT count(*) FROM yy_commands").fetchone()[0] == 1
    )


def test_failed_migration_is_atomic(tmp_path):
    migration = tmp_path / "sql"
    migration.mkdir()
    (migration / "001_bad.sql").write_text(
        "CREATE TABLE partial(id INTEGER);\nINVALID SQL;\n", encoding="utf-8"
    )
    repo = Repository(tmp_path / "memory.db")
    with pytest.raises(sqlite3.OperationalError):
        repo.migrate(now_ms=1, directory=migration)
    assert (
        repo.connection.execute(
            "SELECT name FROM sqlite_master WHERE name='partial'"
        ).fetchone()
        is None
    )
    repo.migrate(now_ms=2)
    (migration / "001_changed.sql").write_text("SELECT 1;\n", encoding="utf-8")
    (migration / "001_bad.sql").unlink()
    for source in (Path(__file__).parents[1] / "migrations").glob("*.sql"):
        if not source.name.startswith("001_"):
            shutil.copy2(source, migration / source.name)
    with pytest.raises(StoreError, match="MIGRATION_CHECKSUM_MISMATCH"):
        repo.migrate(now_ms=3, directory=migration)
    repo.close()


def test_q32_backup_contains_wal_and_protects_destination(repo, tmp_path):
    repo.command("saved", {}, lambda db: {"pending_operation": "synthetic"})
    backup = tmp_path / "backup.db"
    repo.backup(backup)
    with sqlite3.connect(backup) as db:
        assert db.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
        assert not db.execute("PRAGMA foreign_key_check").fetchall()
        assert db.execute("SELECT count(*) FROM yy_commands").fetchone()[0] == 1
    with pytest.raises(FileExistsError):
        repo.backup(backup)
    with pytest.raises(StoreError, match="UNSAFE_BACKUP"):
        repo.backup(repo.path)


def test_migration_cannot_commit_around_repository_transaction(tmp_path):
    migration = tmp_path / "sql"
    migration.mkdir()
    (migration / "001_bad.sql").write_text(
        "CREATE TABLE partial(id INTEGER);\n-- premature commit\nCOMMIT;\n",
        encoding="utf-8",
    )
    repo = Repository(tmp_path / "memory.db")
    try:
        with pytest.raises(sqlite3.DatabaseError):
            repo.migrate(now_ms=1, directory=migration)
        assert (
            repo.connection.execute(
                "SELECT name FROM sqlite_master WHERE name='partial'"
            ).fetchone()
            is None
        )
        assert not repo.connection.in_transaction
    finally:
        repo.close()
