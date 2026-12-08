"""Bounded, consistent SQLite reads for the authenticated diagnostics views."""

from __future__ import annotations

import asyncio
import logging
import sqlite3
import threading
import time
from collections import Counter
from concurrent.futures import Future
from contextlib import closing
from dataclasses import dataclass
from pathlib import Path
from types import SimpleNamespace
from typing import Callable

from .store import StoreError

READ_TIMEOUT_SECONDS = 3.0
LOCK_TIMEOUT_SECONDS = 0.25
BUSY = "ACTIVITY_LEDGER_BUSY"
TIMEOUT = "ACTIVITY_LEDGER_TIMEOUT"
INVALIDATED = "ACTIVITY_LEDGER_INVALIDATED"
UNAVAILABLE = "ACTIVITY_LEDGER_UNAVAILABLE"

logger = logging.getLogger("astrbot")


@dataclass(frozen=True)
class DiagnosticInputs:
    """Detached runtime values captured on the event loop for synchronous view builders."""

    path: Path
    now: int
    profile: object
    scene_snapshot: dict
    web_reading: bool
    health: dict | None
    ownership: dict | None = None

    @classmethod
    def capture(cls, runtime, *, activity: bool) -> DiagnosticInputs:
        profile = runtime.release_profile if activity else None
        scenes = getattr(runtime, "scene_prompts", None) if activity else None
        health = runtime.repository.last_health_check
        own_fn = getattr(runtime, "ownership_status", None)
        ownership = own_fn() if callable(own_fn) else None
        return cls(
            path=Path(runtime.repository.path).absolute(),
            now=runtime.clock(),
            profile=profile.model_copy(deep=True) if profile is not None else None,
            scene_snapshot=scenes.snapshot() if scenes is not None else {"active": {}, "recent_errors": []},
            web_reading=getattr(runtime, "web_reading", None) is not None,
            health=dict(health) if health is not None else None,
            ownership=dict(ownership) if ownership is not None else None,
        )

    def view(self, conn: sqlite3.Connection, check_deadline: Callable[[], None]):
        return SimpleNamespace(
            repository=SimpleNamespace(connection=conn, last_health_check=self.health),
            clock=lambda: self.now,
            release_profile=self.profile,
            scene_prompts=SimpleNamespace(snapshot=lambda: self.scene_snapshot),
            web_reading=True if self.web_reading else None,
            ownership_status=(lambda: self.ownership),
            check_deadline=check_deadline,
        )


def _authorization_watermark(conn, tables):
    """Read reset, evidence deletion, memory administration and account binding markers."""
    queries = {
        "yy_memory_reset": "SELECT command_id,cutoff_seq,completed_at FROM yy_memory_reset WHERE id=1",
        "yy_deletions": "SELECT MAX(rowid) FROM yy_deletions",
        "yy_memory_management_audit": "SELECT MAX(rowid) FROM yy_memory_management_audit",
        "yy_person_binding_audit": "SELECT MAX(rowid) FROM yy_person_binding_audit",
        "yy_m3x_scopes": "SELECT scope,binding_revision,mode FROM yy_m3x_scopes ORDER BY scope",
    }
    return tuple(
        tuple(map(tuple, conn.execute(query)))
        for table, query in queries.items()
        if table in tables
    )


def _read_snapshot(slot, inputs, reader, capture_stamp):
    def interrupted():
        return slot.stop.is_set() or time.monotonic() >= slot.deadline

    def check_deadline():
        if interrupted():
            raise StoreError(TIMEOUT)

    check_deadline()
    slot.stage = "snapshot_open"
    # as_uri escapes filesystem paths containing spaces, #, and ? on both Windows and POSIX.
    uri = f"{inputs.path.as_uri()}?mode=ro"
    with closing(sqlite3.connect(
        uri, uri=True, isolation_level=None,
        timeout=min(LOCK_TIMEOUT_SECONDS, max(0.0, slot.deadline - time.monotonic())),
    )) as conn:
        conn.row_factory = sqlite3.Row
        conn.set_progress_handler(interrupted, 1000)
        conn.execute("PRAGMA query_only=ON")
        conn.execute("BEGIN")
        tables = {row[0] for row in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        watermark = _authorization_watermark(conn, tables)
        audit_rowid = conn.execute("SELECT MAX(rowid) FROM yy_audit").fetchone()[0] if "yy_audit" in tables else None
        slot.stage = "ledger_read"
        data = reader(inputs.view(conn, check_deadline))
        check_deadline()
        conn.rollback()

        # The event-loop stamp closes the window between the last SQLite validation
        # and delivering a result. Read ordinary runtime mutations in the fresh
        # snapshot below so steady-state ingress and lease writes can coexist.
        slot.stage = "runtime_stamp"
        stamp = capture_stamp()
        if stamp is None:
            raise StoreError(INVALIDATED)
        check_deadline()
        slot.stage = "authorization_recheck"
        conn.execute("BEGIN")
        if watermark != _authorization_watermark(conn, tables):
            raise StoreError(INVALIDATED)
        if "yy_audit" in tables and conn.execute(
            "SELECT 1 FROM yy_audit WHERE rowid>? "
            "AND to_state IN ('revoked','deleted','redacted','invalidated','blocked') LIMIT 1",
            (audit_rowid or 0,),
        ).fetchone():
            raise StoreError(INVALIDATED)
        check_deadline()
        return data, stamp


@dataclass
class _Slot:
    key: tuple
    deadline: float
    result: asyncio.Future
    stop: threading.Event
    thread: threading.Thread | None = None
    waiters: int = 0
    stage: str = "starting"


class DiagnosticReader:
    """One in-flight worker owned by the runtime instance, shared by its views."""

    def __init__(self):
        self._slot: _Slot | None = None
        self._counts: Counter = Counter()

    def _record(self, kind, issue, started, stage):
        result = issue or "ok"
        self._counts[result] += 1
        log = logger.warning if issue == TIMEOUT else logger.info
        log(
            "Yingying diagnostic read kind=%s result=%s stage=%s elapsed_ms=%d count=%d",
            kind, result, stage, (time.monotonic() - started) * 1000, self._counts[result],
        )

    def _publish(self, slot, result):
        if slot.thread.is_alive():
            asyncio.get_running_loop().call_later(0.001, self._publish, slot, result)
            return
        if self._slot is slot:
            self._slot = None
        slot.result.set_result(result)

    def _work(self, loop, slot, inputs, reader, stamp):
        def capture_stamp():
            answer = Future()

            def capture_on_loop():
                try:
                    answer.set_result(stamp())
                except Exception as error:
                    answer.set_exception(error)

            loop.call_soon_threadsafe(capture_on_loop)
            return answer.result(timeout=max(0.0, slot.deadline - time.monotonic()))

        try:
            data, version = _read_snapshot(slot, inputs, reader, capture_stamp)
            result = data, None, version
        except (StoreError, TimeoutError) as error:
            issue = error.code if isinstance(error, StoreError) else TIMEOUT
            result = None, issue, None
        except sqlite3.Error as error:
            reason = getattr(error, "sqlite_errorcode", 0) & 0xff
            if slot.stop.is_set() or time.monotonic() >= slot.deadline:
                issue = TIMEOUT
            elif reason in {sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED}:
                issue = BUSY
            else:
                issue = UNAVAILABLE
            result = None, issue, None
        except Exception as error:
            logger.warning("Yingying diagnostic reader failed: %s", type(error).__name__)
            result = None, UNAVAILABLE, None
        try:
            loop.call_soon_threadsafe(self._publish, slot, result)
        except RuntimeError:
            # The request loop may be closed during shutdown. The next caller can
            # reclaim the slot after this thread exits.
            pass

    async def read(self, key, capture_inputs, reader, stamp):
        started = time.monotonic()
        loop = asyncio.get_running_loop()
        slot = self._slot
        if slot is not None and not slot.thread.is_alive():
            slot = None
        if slot is not None:
            if (slot.key != key or slot.stop.is_set() or started >= slot.deadline
                    or slot.result.get_loop() is not loop):
                self._record(key[0], BUSY, started, slot.stage)
                return None, BUSY
        else:
            slot = _Slot(key, started + READ_TIMEOUT_SECONDS, loop.create_future(), threading.Event())
            try:
                slot.thread = threading.Thread(
                    target=self._work, args=(loop, slot, capture_inputs(), reader, stamp),
                    name="yingying-diagnostic-read", daemon=True,
                )
                self._slot = slot
                slot.thread.start()
            except Exception as error:
                self._slot = None
                logger.warning("Yingying diagnostic reader could not start: %s", type(error).__name__)
                self._record(key[0], UNAVAILABLE, started, slot.stage)
                return None, UNAVAILABLE

        slot.waiters += 1
        try:
            data, issue, version = await asyncio.wait_for(
                asyncio.shield(slot.result), timeout=max(0.0, slot.deadline - time.monotonic()),
            )
        except TimeoutError:
            data, issue = None, TIMEOUT
        except asyncio.CancelledError:
            self._record(key[0], "ACTIVITY_LEDGER_CANCELLED", started, slot.stage)
            raise
        else:
            if issue is None:
                try:
                    if version != stamp():
                        data, issue = None, INVALIDATED
                except Exception as error:
                    logger.warning("Yingying diagnostic reader could not validate: %s", type(error).__name__)
                    data, issue = None, UNAVAILABLE
        finally:
            slot.waiters -= 1
            if not slot.waiters and not slot.result.done():
                slot.stop.set()
        self._record(key[0], issue, started, slot.stage)
        return data, issue
