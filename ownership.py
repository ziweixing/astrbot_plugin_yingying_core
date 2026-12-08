"""Process-exclusive companion file lock and cross-reload generation registry."""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from dataclasses import dataclass
import json
import logging
import os
from pathlib import Path
import sys
import threading

if os.name == "nt":
    import msvcrt
else:
    import fcntl

from .store import StoreError

_REGISTRY_ATTR = "_yingying_ownership_registry"
_LOCK_BYTE_OFFSET = 4096


@dataclass(frozen=True)
class OwnershipHandle:
    db_key: str
    lock_path: str
    holder_id: str
    generation: int
    pid: int
    acquired_at: int


def canonical_db_key(path: Path | str) -> str:
    return os.path.normcase(os.path.realpath(str(Path(path).absolute())))


def companion_lock_path(path: Path | str) -> Path:
    resolved = os.path.realpath(str(Path(path).absolute()))
    return Path(f"{resolved}.owner.lock")


def _registry() -> dict:
    reg = getattr(sys, _REGISTRY_ATTR, None)
    if reg is None:
        reg = {"lock": threading.RLock(), "entries": {}}
        setattr(sys, _REGISTRY_ATTR, reg)
    return reg


def _acquire_os_lock(lock_path: Path, *, db_key: str, now_ms: int) -> int:
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    fd = os.open(str(lock_path), os.O_CREAT | os.O_RDWR, 0o600)
    try:
        os.set_inheritable(fd, False)
        if os.name == "nt":
            os.lseek(fd, _LOCK_BYTE_OFFSET, os.SEEK_SET)
            msvcrt.locking(fd, msvcrt.LK_NBLCK, 1)
        else:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError as error:
        try:
            os.close(fd)
        except OSError:
            pass
        raise StoreError("RESOURCE_BUSY") from error

    payload = (
        json.dumps(
            {"pid": os.getpid(), "acquired_at": int(now_ms), "db_key": db_key},
            ensure_ascii=False,
        )
        + "\n"
    ).encode("utf-8")[: _LOCK_BYTE_OFFSET - 16]
    padded = payload.ljust(_LOCK_BYTE_OFFSET - 16, b" ")
    try:
        os.lseek(fd, 0, os.SEEK_SET)
        os.write(fd, padded)
    except OSError:
        pass
    return fd


def _release_os_lock(fd: int) -> None:
    try:
        if os.name == "nt":
            os.lseek(fd, _LOCK_BYTE_OFFSET, os.SEEK_SET)
            msvcrt.locking(fd, msvcrt.LK_UNLCK, 1)
        else:
            fcntl.flock(fd, fcntl.LOCK_UN)
    except OSError:
        pass
    try:
        os.close(fd)
    except OSError:
        pass


def _read_lock_metadata(lock_path: Path) -> dict | None:
    try:
        fd = os.open(str(lock_path), os.O_RDONLY)
        try:
            os.set_inheritable(fd, False)
            raw = os.read(fd, _LOCK_BYTE_OFFSET - 16)
        finally:
            os.close(fd)
        data = json.loads(raw.decode("utf-8", errors="ignore").strip() or "{}")
        return data if isinstance(data, dict) else None
    except (OSError, ValueError):
        return None


def acquire_ownership(
    db_path: Path | str,
    holder_id: str,
    *,
    now_ms: int,
    quiesce_cb: Callable[[], None] | None = None,
    take_over: bool = False,
) -> OwnershipHandle:
    """Acquire process-exclusive companion lock and cross-reload instance generation."""
    if not holder_id or not isinstance(holder_id, str):
        raise StoreError("INVALID_INPUT")
    key = canonical_db_key(db_path)
    lock_path = companion_lock_path(db_path)
    reg = _registry()
    with reg["lock"]:
        entry = reg["entries"].get(key)
        if entry is None:
            entry = {
                "lock_fd": None,
                "lock_path": str(lock_path),
                "holder_id": None,
                "quiesce_cb": None,
                "generation": 0,
                "pid": None,
                "acquired_at": None,
            }
            reg["entries"][key] = entry
        if entry["lock_fd"] is None:
            entry["lock_fd"] = _acquire_os_lock(lock_path, db_key=key, now_ms=now_ms)
            entry["lock_path"] = str(lock_path)
        prev_holder = entry["holder_id"]
        if prev_holder is not None and prev_holder != holder_id:
            if not take_over:
                raise StoreError("RESOURCE_BUSY")
            prev_quiesce = entry.get("quiesce_cb")
            if callable(prev_quiesce):
                try:
                    prev_quiesce()
                except Exception:
                    pass
        entry["generation"] = int(entry["generation"]) + 1
        entry["holder_id"] = holder_id
        entry["quiesce_cb"] = quiesce_cb
        entry["pid"] = os.getpid()
        entry["acquired_at"] = int(now_ms)
        return OwnershipHandle(
            db_key=key,
            lock_path=entry["lock_path"],
            holder_id=holder_id,
            generation=entry["generation"],
            pid=entry["pid"],
            acquired_at=entry["acquired_at"],
        )


def validate_ownership(handle: OwnershipHandle | None) -> None:
    """Reject stale, superseded, or released runtime generations without SQLite queries."""
    if handle is None:
        raise StoreError("STALE_EXECUTOR")
    reg = _registry()
    with reg["lock"]:
        entry = reg["entries"].get(handle.db_key)
        if (
            entry is None
            or entry.get("lock_fd") is None
            or entry.get("holder_id") != handle.holder_id
            or entry.get("generation") != handle.generation
        ):
            raise StoreError("STALE_EXECUTOR")


def release_ownership(
    handle: OwnershipHandle | None, *, keep_process_lock: bool = False
) -> None:
    """Release only matching active generation ownership; stale releases cannot affect successors."""
    if handle is None:
        return
    reg = _registry()
    with reg["lock"]:
        entry = reg["entries"].get(handle.db_key)
        if entry is None:
            return
        if (entry.get("holder_id"), entry.get("generation")) != (
            handle.holder_id,
            handle.generation,
        ):
            return
        entry["holder_id"] = None
        entry["quiesce_cb"] = None
        if not keep_process_lock and entry.get("lock_fd") is not None:
            _release_os_lock(entry["lock_fd"])
            entry["lock_fd"] = None


def probe_owner(db_path: Path | str) -> dict:
    """Inspect whether any live process holds the exclusive companion lock for db_path."""
    key = canonical_db_key(db_path)
    lock_path = companion_lock_path(db_path)
    reg = _registry()
    with reg["lock"]:
        entry = reg["entries"].get(key)
        if (
            entry is not None
            and entry.get("lock_fd") is not None
            and entry.get("holder_id") is not None
        ):
            return {
                "busy": True,
                "in_process": True,
                "pid": entry.get("pid"),
                "generation": entry.get("generation"),
                "holder_id": entry.get("holder_id"),
                "acquired_at": entry.get("acquired_at"),
                "lock_path": entry.get("lock_path") or str(lock_path),
            }
        # Only probe OS file lock if we don't already hold lock_fd in this process.
        if entry is not None and entry.get("lock_fd") is not None:
            return {
                "busy": False,
                "in_process": True,
                "pid": entry.get("pid"),
                "generation": entry.get("generation"),
                "holder_id": None,
                "acquired_at": entry.get("acquired_at"),
                "lock_path": entry.get("lock_path") or str(lock_path),
            }

    if not lock_path.exists():
        return {"busy": False, "in_process": False, "lock_path": str(lock_path)}

    fd = None
    try:
        fd = _acquire_os_lock(lock_path, db_key=key, now_ms=0)
        return {"busy": False, "in_process": False, "lock_path": str(lock_path)}
    except StoreError:
        meta = _read_lock_metadata(lock_path) or {}
        return {
            "busy": True,
            "in_process": False,
            "pid": meta.get("pid"),
            "acquired_at": meta.get("acquired_at"),
            "lock_path": str(lock_path),
        }
    finally:
        if fd is not None:
            _release_os_lock(fd)


def is_held_by_any_process(db_path: Path | str) -> bool:
    return bool(probe_owner(db_path)["busy"])


def build_ownership_status(runtime) -> dict:
    """Return safe read-only summary of instance lock, generation, and worker loop health."""
    state = runtime.state
    mode = (
        "read_only"
        if state == "read_only"
        else "corrupt"
        if state == "corrupt"
        else "superseded"
        if state == "superseded"
        else "owner"
        if runtime.ownership is not None
        else state
    )
    return {
        "mode": mode,
        "generation": runtime.generation,
        "holder_id": runtime.ownership.holder_id if runtime.ownership is not None else None,
        "pid": runtime.ownership.pid if runtime.ownership is not None else None,
        "lock_path": runtime.ownership.lock_path if runtime.ownership is not None else None,
        "holder": dict(runtime.ownership_holder)
        if runtime.ownership_holder is not None
        else None,
        "read_only_reason": runtime.read_only_reason,
        "recovery_stage": runtime.recovery_stage,
        "loops": {name: dict(info) for name, info in runtime.loop_status.items()},
    }


async def supervise_worker_loop(runtime, name: str, coro_factory) -> None:
    """Isolate one worker loop with bounded exponential backoff while keeping peers alive."""
    fatal_codes = {
        "STALE_EXECUTOR",
        "DB_CORRUPT_READ_ONLY",
        "RUNTIME_NOT_READY",
        "RESOURCE_BUSY",
    }
    status = runtime.loop_status.setdefault(
        name,
        {
            "state": "starting",
            "failures": 0,
            "consecutive_failures": 0,
            "last_error": None,
            "last_error_at": None,
            "backoff_ms": 0,
        },
    )
    while runtime.state == "ready" and not runtime.repository.corrupt:
        status["state"] = "running"
        try:
            await coro_factory()
            status["state"] = "stopped"
            return
        except asyncio.CancelledError:
            status["state"] = "stopped"
            raise
        except Exception as error:
            code = (
                error.code if isinstance(error, StoreError) else type(error).__name__
            )
            now = runtime.clock()
            status["failures"] += 1
            status["consecutive_failures"] += 1
            status["last_error"] = code
            status["last_error_at"] = now
            if (
                code in fatal_codes
                or runtime.state != "ready"
                or runtime.repository.corrupt
            ):
                status["state"] = "stopped"
                runtime.log_buffer.record(
                    "ERROR",
                    f"Worker loop {name} stopped cleanly: {code}",
                    source="runtime",
                    code=str(code),
                    timestamp_ms=now,
                )
                return
            backoff_s = min(
                5.0, 0.05 * (2 ** min(6, status["consecutive_failures"] - 1))
            )
            status["backoff_ms"] = int(backoff_s * 1000)
            status["state"] = "backing_off"
            runtime.log_buffer.record(
                "ERROR",
                f"Worker loop {name} failed ({code}); restarting in {status['backoff_ms']} ms",
                source="runtime",
                code=str(code),
                timestamp_ms=now,
            )
            logging.getLogger("astrbot").error(
                "Yingying worker loop %s error (%s); restarting", name, code
            )
            await asyncio.sleep(backoff_s)
