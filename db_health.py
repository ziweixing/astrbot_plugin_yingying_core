"""Isolated read-only worker-thread SQLite integrity checks."""

from __future__ import annotations

import asyncio
from contextlib import closing
from dataclasses import dataclass
import logging
import os
from pathlib import Path
import sqlite3
import threading
import time

DEFAULT_CHECK_TIMEOUT_SECONDS = 45.0
DEFAULT_LOCK_TIMEOUT_SECONDS = 0.25
DEFAULT_PERIODIC_INTERVAL_MS = 12 * 60 * 60 * 1000
UNCHECKED_RETRY_INTERVAL_MS = 15 * 60 * 1000

REASON_BUSY = "DB_CHECK_BUSY"
REASON_TIMEOUT = "DB_CHECK_TIMEOUT"
REASON_CANCELLED = "DB_CHECK_CANCELLED"
REASON_UNAVAILABLE = "DB_CHECK_UNAVAILABLE"
REASON_CORRUPT = "DB_CORRUPT_READ_ONLY"

logger = logging.getLogger("astrbot")


def _canonical_db_key(path: Path) -> str:
    return os.path.normcase(os.path.realpath(str(Path(path).absolute())))


def _is_corrupt_sqlite_error(error: sqlite3.Error) -> bool:
    code = getattr(error, "sqlite_errorcode", 0) & 0xFF
    if code in {sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED, sqlite3.SQLITE_INTERRUPT}:
        return False
    if code in {sqlite3.SQLITE_CORRUPT, sqlite3.SQLITE_NOTADB}:
        return True
    msg = str(error).lower()
    return any(tok in msg for tok in ("malformed", "corrupt", "not a database"))


def _classify_sqlite_error(
    error: sqlite3.Error, *, stopped: bool, timed_out: bool
) -> tuple[str, str | None]:
    code = getattr(error, "sqlite_errorcode", 0) & 0xFF
    if stopped:
        return "unchecked", REASON_CANCELLED
    if timed_out or code == sqlite3.SQLITE_INTERRUPT:
        return "unchecked", REASON_TIMEOUT
    msg = str(error).lower()
    if code in {sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED} or "locked" in msg or "busy" in msg:
        return "unchecked", REASON_BUSY
    if _is_corrupt_sqlite_error(error):
        return "corrupt", f"{type(error).__name__}: {error}"[:200]
    return "unchecked", REASON_UNAVAILABLE


@dataclass
class _HealthSlot:
    db_key: str
    deadline: float
    result: asyncio.Future
    stop: threading.Event
    loop: asyncio.AbstractEventLoop
    started_mono: float
    thread: threading.Thread | None = None
    waiters: int = 0


_SLOTS_LOCK = threading.Lock()
_ACTIVE_SLOTS: dict[str, _HealthSlot] = {}


def _run_quick_check_in_thread(
    db_path: Path,
    slot: _HealthSlot,
    *,
    lock_timeout: float,
    quick_check_fn=None,
) -> tuple[str, str | None]:
    def interrupted() -> int:
        return 1 if (slot.stop.is_set() or time.monotonic() >= slot.deadline) else 0

    if slot.stop.is_set():
        return "unchecked", REASON_CANCELLED
    if time.monotonic() >= slot.deadline:
        return "unchecked", REASON_TIMEOUT

    uri = f"{Path(db_path).resolve().as_uri()}?mode=ro"
    remaining = max(0.0, slot.deadline - time.monotonic())
    try:
        with closing(
            sqlite3.connect(
                uri,
                uri=True,
                isolation_level=None,
                timeout=min(lock_timeout, remaining),
            )
        ) as conn:
            conn.set_progress_handler(interrupted, 1000)
            conn.execute("PRAGMA query_only=ON")
            if slot.stop.is_set():
                return "unchecked", REASON_CANCELLED
            if time.monotonic() >= slot.deadline:
                return "unchecked", REASON_TIMEOUT
            if quick_check_fn is not None:
                raw = quick_check_fn(conn)
                rows = raw if isinstance(raw, (list, tuple)) else [raw]
            else:
                rows = [r[0] for r in conn.execute("PRAGMA quick_check").fetchall()]
    except sqlite3.Error as error:
        return _classify_sqlite_error(
            error,
            stopped=slot.stop.is_set(),
            timed_out=time.monotonic() >= slot.deadline,
        )
    except Exception as error:
        logger.warning("Yingying DB integrity check failed: %s", type(error).__name__)
        return "unchecked", REASON_UNAVAILABLE

    if slot.stop.is_set():
        return "unchecked", REASON_CANCELLED
    if time.monotonic() >= slot.deadline:
        return "unchecked", REASON_TIMEOUT

    if len(rows) == 1 and str(rows[0]).strip().lower() == "ok":
        return "ok", None
    detail = "; ".join(str(r) for r in rows)[:200] or "quick_check_failed"
    return "corrupt", detail


def _build_health_payload(
    *,
    integrity: str,
    reason: str | None,
    checked_at: int,
    elapsed_ms: int,
    trigger: str,
    disk_status: dict,
) -> dict:
    if integrity == "corrupt":
        status = "corrupt"
    elif integrity == "unchecked":
        status = "unchecked"
    elif disk_status["disk_low"]:
        status = "disk_low"
    else:
        status = "ok"
    return {
        "ok": status == "ok",
        "status": status,
        "integrity": integrity,
        "reason": (
            reason
            if integrity != "ok"
            else ("DISK_SPACE_LOW" if disk_status["disk_low"] else None)
        ),
        "checked_at": int(checked_at),
        "elapsed_ms": max(0, int(elapsed_ms)),
        "trigger": trigger,
        "free_bytes": disk_status["free_bytes"],
        "disk_low": disk_status["disk_low"],
        "min_free_bytes": disk_status["min_free_bytes"],
    }


class DbIntegrityChecker:
    """Run non-blocking SQLite quick_check on a dedicated read-only worker thread."""

    def __init__(self) -> None:
        self._owned_keys: set[str] = set()

    def _publish(self, slot: _HealthSlot, outcome: tuple[str, str | None, int]) -> None:
        if slot.thread is not None and slot.thread.is_alive():
            try:
                slot.loop.call_later(0.001, self._publish, slot, outcome)
                return
            except RuntimeError:
                pass
        with _SLOTS_LOCK:
            if _ACTIVE_SLOTS.get(slot.db_key) is slot:
                _ACTIVE_SLOTS.pop(slot.db_key, None)
        if not slot.result.done():
            slot.result.set_result(outcome)

    def _worker(
        self,
        db_path: Path,
        slot: _HealthSlot,
        *,
        lock_timeout: float,
        quick_check_fn=None,
    ) -> None:
        integrity, reason = _run_quick_check_in_thread(
            db_path,
            slot,
            lock_timeout=lock_timeout,
            quick_check_fn=quick_check_fn,
        )
        elapsed_ms = max(0, int((time.monotonic() - slot.started_mono) * 1000))
        try:
            slot.loop.call_soon_threadsafe(
                self._publish, slot, (integrity, reason, elapsed_ms)
            )
        except RuntimeError:
            with _SLOTS_LOCK:
                if _ACTIVE_SLOTS.get(slot.db_key) is slot:
                    _ACTIVE_SLOTS.pop(slot.db_key, None)

    def cancel(self, db_path: Path | None = None) -> None:
        """Signal active worker checks for db_path (or all owned paths) to stop."""
        keys = (
            {_canonical_db_key(db_path)}
            if db_path is not None
            else set(self._owned_keys)
        )
        with _SLOTS_LOCK:
            for key in keys:
                slot = _ACTIVE_SLOTS.get(key)
                if slot is not None:
                    slot.stop.set()

    async def check(
        self,
        db_path: Path,
        *,
        clock,
        trigger: str,
        disk_status: dict,
        timeout_seconds: float = DEFAULT_CHECK_TIMEOUT_SECONDS,
        lock_timeout: float = DEFAULT_LOCK_TIMEOUT_SECONDS,
        quick_check_fn=None,
    ) -> dict:
        db_path = Path(db_path)
        db_key = _canonical_db_key(db_path)
        loop = asyncio.get_running_loop()
        started_mono = time.monotonic()

        with _SLOTS_LOCK:
            self._owned_keys.add(db_key)
            slot = _ACTIVE_SLOTS.get(db_key)
            if slot is not None and slot.thread is not None and not slot.thread.is_alive() and slot.result.done():
                _ACTIVE_SLOTS.pop(db_key, None)
                slot = None
            if slot is not None:
                if (
                    slot.loop is loop
                    and not slot.stop.is_set()
                    and started_mono < slot.deadline
                    and not slot.result.done()
                ):
                    slot.waiters += 1
                else:
                    return _build_health_payload(
                        integrity="unchecked",
                        reason=REASON_BUSY,
                        checked_at=clock(),
                        elapsed_ms=0,
                        trigger=trigger,
                        disk_status=disk_status,
                    )
            else:
                slot = _HealthSlot(
                    db_key=db_key,
                    deadline=started_mono + max(0.01, float(timeout_seconds)),
                    result=loop.create_future(),
                    stop=threading.Event(),
                    loop=loop,
                    started_mono=started_mono,
                    waiters=1,
                )
                try:
                    slot.thread = threading.Thread(
                        target=self._worker,
                        args=(db_path, slot),
                        kwargs={
                            "lock_timeout": lock_timeout,
                            "quick_check_fn": quick_check_fn,
                        },
                        name="yingying-db-health",
                        daemon=True,
                    )
                    _ACTIVE_SLOTS[db_key] = slot
                    slot.thread.start()
                except Exception as error:
                    _ACTIVE_SLOTS.pop(db_key, None)
                    logger.warning(
                        "Yingying DB integrity thread could not start: %s",
                        type(error).__name__,
                    )
                    return _build_health_payload(
                        integrity="unchecked",
                        reason=REASON_UNAVAILABLE,
                        checked_at=clock(),
                        elapsed_ms=0,
                        trigger=trigger,
                        disk_status=disk_status,
                    )

        waiter_active = True
        try:
            integrity, reason, elapsed_ms = await asyncio.wait_for(
                asyncio.shield(slot.result),
                timeout=max(0.0, slot.deadline - time.monotonic()),
            )
        except TimeoutError:
            slot.stop.set()
            integrity = "unchecked"
            reason = REASON_TIMEOUT
            elapsed_ms = max(0, int((time.monotonic() - started_mono) * 1000))
        except asyncio.CancelledError:
            with _SLOTS_LOCK:
                if waiter_active:
                    slot.waiters = max(0, slot.waiters - 1)
                    waiter_active = False
                    if slot.waiters == 0 and not slot.result.done():
                        slot.stop.set()
            raise
        finally:
            with _SLOTS_LOCK:
                if waiter_active:
                    slot.waiters = max(0, slot.waiters - 1)
                    waiter_active = False
                    if slot.waiters == 0 and not slot.result.done():
                        slot.stop.set()

        return _build_health_payload(
            integrity=integrity,
            reason=reason,
            checked_at=clock(),
            elapsed_ms=elapsed_ms,
            trigger=trigger,
            disk_status=disk_status,
        )


async def run_runtime_health_check(
    runtime,
    *,
    trigger: str = "manual",
    timeout_seconds: float | None = None,
    quick_check_fn=None,
) -> dict:
    """Run isolated read-only integrity check and apply result only if runtime state matches."""
    repo = runtime.repository
    if trigger == "startup" and "check_health" in repo.__dict__ and quick_check_fn is None:
        health = repo.check_health()
    else:
        disk = repo.check_disk_space()
        health = await runtime.db_health_checker.check(
            repo.path,
            clock=runtime.clock,
            trigger=trigger,
            disk_status=disk,
            timeout_seconds=(
                runtime.db_health_timeout_seconds
                if timeout_seconds is None
                else timeout_seconds
            ),
            quick_check_fn=quick_check_fn,
        )

    if runtime.repository is not repo or (
        (trigger == "startup" and runtime.state != "starting")
        or (trigger == "periodic" and runtime.state != "ready")
        or (trigger == "manual" and runtime.state not in {"ready", "corrupt", "read_only"})
    ):
        return dict(health)

    status = health.get("status")
    if status == "corrupt" or repo.corrupt:
        if not repo.corrupt:
            repo.mark_corrupt(health.get("reason") or REASON_CORRUPT)
        repo.last_health_check = dict(health)
        runtime.state = "corrupt"
        runtime.log_buffer.record(
            "ERROR",
            f"Database quick_check failed ({trigger}): {health.get('reason')}",
            source="store",
            code=REASON_CORRUPT,
            timestamp_ms=runtime.clock(),
        )
        logger.error(
            "Yingying database corrupt (%s): %s", trigger, health.get("reason")
        )
        runtime.wakeup.set()
    elif status == "unchecked":
        repo.last_health_check = dict(health)
        runtime.log_buffer.record(
            "WARN",
            f"Database integrity check deferred ({trigger}): {health.get('reason')}",
            source="store",
            code=str(health.get("reason") or "DB_CHECK_UNCHECKED"),
            timestamp_ms=runtime.clock(),
        )
        if runtime.state != "read_only":
            runtime._db_health_next_at = runtime.clock() + min(
                int(runtime.db_health_interval_ms), UNCHECKED_RETRY_INTERVAL_MS
            )
    else:
        repo.last_health_check = dict(health)
        if health.get("disk_low"):
            runtime.log_buffer.record(
                "WARN",
                f"Low disk free space detected ({trigger}: {health.get('free_bytes')} bytes)",
                source="store",
                code="DISK_SPACE_LOW",
                timestamp_ms=runtime.clock(),
            )
        if runtime.state != "read_only":
            runtime._db_health_next_at = runtime.clock() + int(runtime.db_health_interval_ms)
    return dict(health)
