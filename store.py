"""Short SQLite transactions and additive, checksummed migrations."""

from __future__ import annotations

import hashlib
import json
import re
import shutil
import sqlite3
from collections.abc import Callable, Iterator
from contextlib import closing, contextmanager
from pathlib import Path

MIN_FREE_DISK_BYTES = 50 * 1024 * 1024


class StoreError(RuntimeError):
    """Expose a safe machine-readable failure code."""

    def __init__(self, code: str):
        super().__init__(code)
        self.code = code


class Repository:
    """Own one connection used only for short, synchronous transactions.

    Each worker owns a separate repository. Never await network calls inside a
    transaction. SQLite serializes concurrent writers across repositories.

    Args:
        path: Explicit database location supplied by the runtime or test.
        timeout: Lock acquisition timeout in seconds.
    """

    def __init__(self, path: Path, *, timeout: float = 5.0):
        self.path = Path(path)
        self.ready_gate = None
        self.writer_gate = None
        self.corrupt: bool = False
        self.corrupt_reason: str | None = None
        self.last_health_check: dict | None = None
        self.connection = sqlite3.connect(
            self.path, isolation_level=None, timeout=timeout
        )
        self.connection.row_factory = sqlite3.Row
        self.connection.execute("PRAGMA foreign_keys=ON")
        self.connection.execute("PRAGMA journal_mode=WAL")
        self.connection.execute("PRAGMA synchronous=FULL")

    def mark_corrupt(self, reason: str) -> None:
        """Lock this repository into read-only alert mode to prevent secondary corruption."""
        self.corrupt = True
        self.corrupt_reason = str(reason or "DB_CORRUPT")[:200]
        try:
            if not self.connection.in_transaction:
                self.connection.execute("PRAGMA query_only=ON")
        except sqlite3.Error:
            pass

    def mark_read_only(self, _reason: str = "READ_ONLY") -> None:
        """Restrict connection to read-only diagnostics without marking corruption."""
        try:
            if not self.connection.in_transaction:
                self.connection.execute("PRAGMA query_only=ON")
        except sqlite3.Error:
            pass

    def check_disk_space(
        self,
        *,
        min_free_bytes: int = MIN_FREE_DISK_BYTES,
        disk_usage_fn=None,
        checked_at: int | None = None,
    ) -> dict:
        """Check only filesystem free headroom without touching SQLite locks or I/O."""
        free_bytes: int | None = None
        try:
            usage = (disk_usage_fn or shutil.disk_usage)(self.path.parent)
            free_bytes = int(usage.free)
        except OSError:
            free_bytes = None
        disk_low = free_bytes is not None and free_bytes < int(min_free_bytes)
        disk_status = {
            "free_bytes": free_bytes,
            "disk_low": disk_low,
            "min_free_bytes": int(min_free_bytes),
        }
        if self.last_health_check is not None:
            prev = dict(self.last_health_check)
            prev_integrity = prev.get("integrity") or (
                "corrupt"
                if (self.corrupt or prev.get("status") == "corrupt")
                else "unchecked"
                if prev.get("status") == "unchecked"
                else "ok"
            )
            if self.corrupt or prev_integrity == "corrupt":
                next_status = "corrupt"
                next_reason = prev.get("reason") or self.corrupt_reason or "DB_CORRUPT"
            elif prev_integrity == "unchecked":
                next_status = "unchecked"
                next_reason = prev.get("reason")
            elif disk_low:
                next_status = "disk_low"
                next_reason = "DISK_SPACE_LOW"
            else:
                next_status = "ok"
                next_reason = None
            prev.update(
                {
                    **disk_status,
                    "ok": next_status == "ok",
                    "status": next_status,
                    "integrity": prev_integrity,
                    "reason": next_reason,
                }
            )
            self.last_health_check = prev
        elif disk_low:
            self.last_health_check = {
                "ok": False,
                "status": "disk_low",
                "integrity": "unchecked",
                "reason": "DISK_SPACE_LOW",
                "checked_at": checked_at,
                "elapsed_ms": 0,
                "trigger": "disk",
                **disk_status,
            }
        return disk_status

    def check_health(
        self,
        *,
        min_free_bytes: int = MIN_FREE_DISK_BYTES,
        disk_usage_fn=None,
        quick_check_fn=None,
    ) -> dict:
        """Verify free disk headroom and synchronous PRAGMA quick_check."""
        import time

        started = time.monotonic()
        disk = self.check_disk_space(
            min_free_bytes=min_free_bytes, disk_usage_fn=disk_usage_fn
        )
        free_bytes = disk["free_bytes"]
        disk_low = disk["disk_low"]

        try:
            if quick_check_fn is not None:
                raw = quick_check_fn(self.connection)
                rows = raw if isinstance(raw, (list, tuple)) else [raw]
            else:
                rows = [
                    r[0]
                    for r in self.connection.execute("PRAGMA quick_check").fetchall()
                ]
        except sqlite3.Error as error:
            elapsed_ms = max(0, int((time.monotonic() - started) * 1000))
            code = getattr(error, "sqlite_errorcode", 0) & 0xFF
            if code in {sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED}:
                self.last_health_check = {
                    "ok": False,
                    "status": "unchecked",
                    "integrity": "unchecked",
                    "reason": "DB_CHECK_BUSY",
                    "checked_at": None,
                    "elapsed_ms": elapsed_ms,
                    "trigger": "sync",
                    **disk,
                }
                return dict(self.last_health_check)
            detail = f"{type(error).__name__}: {error}"
            self.mark_corrupt(detail)
            self.last_health_check = {
                "ok": False,
                "status": "corrupt",
                "integrity": "corrupt",
                "reason": detail,
                "checked_at": None,
                "elapsed_ms": elapsed_ms,
                "trigger": "sync",
                **disk,
            }
            return dict(self.last_health_check)

        elapsed_ms = max(0, int((time.monotonic() - started) * 1000))
        ok_qc = len(rows) == 1 and str(rows[0]).strip().lower() == "ok"
        if not ok_qc:
            detail = "; ".join(str(r) for r in rows)[:200] or "quick_check_failed"
            self.mark_corrupt(detail)
            self.last_health_check = {
                "ok": False,
                "status": "corrupt",
                "integrity": "corrupt",
                "reason": detail,
                "checked_at": None,
                "elapsed_ms": elapsed_ms,
                "trigger": "sync",
                **disk,
            }
            return dict(self.last_health_check)

        self.last_health_check = {
            "ok": not disk_low,
            "status": "disk_low" if disk_low else "ok",
            "integrity": "ok",
            "reason": "DISK_SPACE_LOW" if disk_low else None,
            "checked_at": None,
            "elapsed_ms": elapsed_ms,
            "trigger": "sync",
            **disk,
        }
        return dict(self.last_health_check)

    def close(self) -> None:
        """Close the connection, rolling back unfinished work."""
        self.connection.close()

    def require_ready(self) -> None:
        """Enforce the runtime startup/recovery gate when a runtime owns this store."""
        if self.ready_gate is not None:
            self.ready_gate()

    @contextmanager
    def transaction(self) -> Iterator[sqlite3.Connection]:
        """Begin a write transaction; never suppress begin or commit errors.

        Yields:
            Connection belonging to this transaction.

        Raises:
            StoreError: Nested transactions are forbidden.
            sqlite3.Error: SQLite could not begin, execute, or commit the work.
        """
        if self.corrupt:
            raise StoreError("DB_CORRUPT_READ_ONLY")
        if self.writer_gate is not None:
            self.writer_gate()
        if self.connection.in_transaction:
            raise StoreError("NESTED_TRANSACTION")
        self.connection.execute("BEGIN IMMEDIATE")
        try:
            yield self.connection
            if self.writer_gate is not None:
                self.writer_gate()
            self.connection.commit()
        except BaseException:
            self.connection.rollback()
            raise

    def migrate(
        self, *, now_ms: int, directory: Path | None = None, admission=None
    ) -> None:
        """Apply additive migrations atomically without executescript commits.

        Args:
            now_ms: Timestamp supplied by the caller's clock.
            directory: Migration directory override for failure injection.
            admission: Optional startup ownership check inside the write transaction.

        Raises:
            StoreError: Applied migration checksum changed or SQL is incomplete.
            sqlite3.Error: Migration failed; its entire transaction is rolled back.
        """
        directory = directory or Path(__file__).parent / "migrations"
        # Migration 027 rebuilds the task parent table while preserving its name.
        # SQLite requires foreign keys disabled before BEGIN for that operation;
        # check every reference inside the same transaction before committing.
        rebuild = (directory / "027_user_task_origin.sql").is_file()
        if rebuild:
            if self.connection.in_transaction:
                raise StoreError("NESTED_TRANSACTION")
            self.connection.execute("PRAGMA foreign_keys=OFF")
        try:
            self._migrate_transaction(now_ms, directory, admission, rebuild)
        finally:
            if rebuild:
                self.connection.execute("PRAGMA foreign_keys=ON")

    def _migrate_transaction(self, now_ms, directory, admission, rebuild):
        with self.transaction() as conn:
            if admission is not None:
                admission(conn)
            exists = conn.execute(
                "SELECT 1 FROM sqlite_master WHERE name='yy_schema_migrations'"
            ).fetchone()
            applied = (
                dict(conn.execute("SELECT version, checksum FROM yy_schema_migrations"))
                if exists
                else {}
            )
            files = sorted(directory.glob("[0-9][0-9][0-9]_*.sql"))
            versions = {int(p.name.split("_", 1)[0]) for p in files}
            if set(applied) - versions or len(versions) != len(files):
                raise StoreError("MIGRATION_SET_MISMATCH")
            for file in files:
                version = int(file.name.split("_", 1)[0])
                sql = file.read_text(encoding="utf-8")
                checksum = hashlib.sha256(sql.encode()).hexdigest()
                if version in applied:
                    if applied[version] != checksum:
                        raise StoreError("MIGRATION_CHECKSUM_MISMATCH")
                    continue
                statement = ""
                for line in sql.splitlines(keepends=True):
                    statement += line
                    if sqlite3.complete_statement(statement):
                        conn.set_authorizer(
                            lambda action, *_: (
                                sqlite3.SQLITE_DENY
                                if action
                                in {
                                    sqlite3.SQLITE_TRANSACTION,
                                    sqlite3.SQLITE_SAVEPOINT,
                                    sqlite3.SQLITE_ATTACH,
                                    sqlite3.SQLITE_DETACH,
                                }
                                else sqlite3.SQLITE_OK
                            )
                        )
                        try:
                            conn.execute(statement)
                        finally:
                            conn.set_authorizer(None)
                        statement = ""
                if statement.strip():
                    raise StoreError("INCOMPLETE_MIGRATION")
                conn.execute(
                    "INSERT INTO yy_schema_migrations VALUES (?, ?, ?)",
                    (version, checksum, now_ms),
                )
            if rebuild and conn.execute("PRAGMA foreign_key_check").fetchone():
                raise StoreError("MIGRATION_FOREIGN_KEY_CHECK_FAILED")

    def command(
        self,
        command_id: str,
        payload: dict,
        apply: Callable[[sqlite3.Connection], dict],
    ) -> dict:
        """Commit a command result with its mutations exactly once locally.

        Args:
            command_id: Application-generated idempotency key.
            payload: Complete validated command including expected revision.
            apply: Short synchronous mutation, called inside the transaction.

        Returns:
            Previously stored or newly committed JSON result.

        Raises:
            StoreError: Same key has different input or the key is empty.
            sqlite3.Error: Storage failed; neither result nor mutation persists.
        """
        if not command_id:
            raise StoreError("INVALID_INPUT")
        digest = hashlib.sha256(
            json.dumps(
                payload,
                sort_keys=True,
                separators=(",", ":"),
                ensure_ascii=False,
                allow_nan=False,
            ).encode()
        ).hexdigest()
        with self.transaction() as conn:
            previous = conn.execute(
                "SELECT payload_hash, result_json FROM yy_commands WHERE command_id=?",
                (command_id,),
            ).fetchone()
            if previous:
                if previous["payload_hash"] != digest:
                    raise StoreError("IDEMPOTENCY_CONFLICT")
                return json.loads(previous["result_json"])
            result = apply(conn)
            encoded = json.dumps(result, ensure_ascii=False, allow_nan=False)
            conn.execute(
                "INSERT INTO yy_commands VALUES (?, ?, ?)",
                (command_id, digest, encoded),
            )
            return result

    def backup(self, destination: Path) -> None:
        """Create and verify a consistent backup including committed WAL data.

        Args:
            destination: New local file; existing files are never overwritten.

        Raises:
            StoreError: Backup is unsafe or fails integrity/foreign-key checks.
            sqlite3.Error: SQLite backup failed.
        """
        destination = Path(destination)
        if (
            self.connection.in_transaction
            or destination.resolve() == self.path.resolve()
        ):
            raise StoreError("UNSAFE_BACKUP")
        with destination.open("xb"):
            pass
        try:
            with closing(sqlite3.connect(destination)) as target:
                self.connection.backup(target)
                if target.execute("PRAGMA integrity_check").fetchone()[0] != "ok":
                    raise StoreError("BACKUP_INTEGRITY_FAILED")
                if target.execute("PRAGMA foreign_key_check").fetchall():
                    raise StoreError("BACKUP_FOREIGN_KEY_FAILED")
        except BaseException:
            destination.unlink(missing_ok=True)
            raise

    @staticmethod
    def compare_and_swap(
        conn: sqlite3.Connection,
        *,
        table: str,
        entity_id: str,
        expected_revision: int,
        changes: dict,
        now_ms: int,
    ) -> int:
        """Update a mutable core row under its expected revision.

        Args:
            conn: Connection inside the caller's active write transaction.
            table: Existing mutable yy_ table.
            entity_id: Row UUID.
            expected_revision: Last observed row revision.
            changes: Mutable column values, excluding identity and timestamps.
            now_ms: Update timestamp from the injected clock.

        Returns:
            New revision.

        Raises:
            StoreError: Invalid identifiers, missing transaction, or stale revision.
        """
        if (
            not conn.in_transaction
            or not re.fullmatch(r"yy_[a-z_]+", table)
            or not changes
            or expected_revision < 1
        ):
            raise StoreError("INVALID_INPUT")
        columns = {row[1] for row in conn.execute(f"PRAGMA table_info({table})")}
        if (
            not {"id", "revision", "created_at", "updated_at"} <= columns
            or not set(changes) <= columns
            or set(changes) & {"id", "revision", "created_at", "updated_at"}
        ):
            raise StoreError("INVALID_INPUT")
        for column in changes:
            if not re.fullmatch(r"[a-z_]+", column):
                raise StoreError("INVALID_INPUT")
        assignments = ", ".join(f"{column}=?" for column in changes)
        cursor = conn.execute(
            f"UPDATE {table} SET {assignments}, revision=revision+1, updated_at=? "
            "WHERE id=? AND revision=?",
            (*changes.values(), now_ms, entity_id, expected_revision),
        )
        if cursor.rowcount != 1:
            raise StoreError("REVISION_CONFLICT")
        return expected_revision + 1
