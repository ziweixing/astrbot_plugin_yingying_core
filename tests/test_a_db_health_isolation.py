"""Offline tests for Plan 05 Batch A: Isolated worker-thread DB integrity checks."""

from __future__ import annotations

import asyncio
from contextlib import closing
from pathlib import Path
import sqlite3
import threading
import time
from types import SimpleNamespace

import pytest

from astrbot_plugin_yingying_core.activity_view import build_diagnostic_report, read_activity
from astrbot_plugin_yingying_core.db_health import (
    DEFAULT_CHECK_TIMEOUT_SECONDS,
    REASON_BUSY,
    REASON_TIMEOUT,
    DbIntegrityChecker,
)
from astrbot_plugin_yingying_core.store import Repository, StoreError
from test_lifecycle import plugin_class
from test_m3x_qq_native import SCOPE, construct, event, ready, receive
from test_plugin_mvp0 import fake_http
from test_settings_view import setup_view


def test_batch_a_maintenance_never_runs_sync_quick_check_and_respects_low_disk(
    tmp_path, monkeypatch
):
    rt, _, deletions, _, _ = construct(
        tmp_path,
        monkeypatch,
        groups=("group-456",),
        unlimited=True,
    )
    asyncio.run(rt.start(deletion_manifest=deletions, legacy_writers_stopped=True))
    try:
        calls = []
        orig_check_health = Repository.check_health
        monkeypatch.setattr(
            Repository,
            "check_health",
            lambda self, *a, **kw: calls.append(1) or orig_check_health(self, *a, **kw),
        )
        # Empty maintenance & rolling summary loops must never invoke synchronous PRAGMA quick_check
        assert rt.schedule_maintenance() is None
        assert asyncio.run(rt.run_maintenance_next()) is False
        assert rt.schedule_rolling_summary(scope=SCOPE) is None
        assert asyncio.run(rt.run_rolling_summary_next()) is False
        assert calls == []

        # Low disk still safely defers maintenance without running quick_check
        monkeypatch.setattr(
            rt.repository,
            "check_disk_space",
            lambda **kw: {"free_bytes": 1024, "disk_low": True, "min_free_bytes": 50 * 1024 * 1024},
        )
        assert rt.schedule_maintenance() is None
        warns = rt.log_buffer.query(level="WARN", keyword="DISK_SPACE_LOW")
        assert len(warns["items"]) >= 1
    finally:
        asyncio.run(rt.close())


def test_batch_a_worker_thread_keeps_event_loop_responsive_and_coalesces_duplicates(
    tmp_path, monkeypatch
):
    rt, binding, deletions, _, _ = construct(
        tmp_path,
        monkeypatch,
        groups=("group-456",),
        unlimited=True,
    )
    asyncio.run(ready(rt, binding, deletions))
    try:
        assert rt.db_health_timeout_seconds == DEFAULT_CHECK_TIMEOUT_SECONDS
        assert rt.repository.last_health_check["status"] == "ok"
        assert rt.repository.last_health_check["trigger"] == "startup"
        assert rt.repository.last_health_check["integrity"] == "ok"
        assert isinstance(rt.repository.last_health_check["elapsed_ms"], int)

        fake_http(monkeypatch)
        sends = []
        scan_count = 0
        seen_threads: list[int] = []
        main_thread = threading.get_ident()
        enter_scan = threading.Event()
        release_scan = threading.Event()

        def slow_quick_check(conn):
            nonlocal scan_count
            scan_count += 1
            seen_threads.append(threading.get_ident())
            # Must run on a separate daemon worker thread using a distinct ?mode=ro connection
            assert conn is not rt.repository.connection
            assert conn.execute("PRAGMA query_only").fetchone()[0] == 1
            enter_scan.set()
            release_scan.wait(timeout=3.0)
            return ["ok"]

        async def scenario():
            disk = rt.repository.check_disk_space()
            first = asyncio.create_task(
                rt.db_health_checker.check(
                    rt.repository.path,
                    clock=rt.clock,
                    trigger="manual",
                    disk_status=disk,
                    quick_check_fn=slow_quick_check,
                )
            )
            assert await asyncio.to_thread(enter_scan.wait, 2.0)

            # Duplicate request on the same DB must coalesce onto the single active worker slot
            second = asyncio.create_task(
                rt.db_health_checker.check(
                    rt.repository.path,
                    clock=rt.clock,
                    trigger="periodic",
                    disk_status=disk,
                    quick_check_fn=slow_quick_check,
                )
            )

            # Measure event loop responsiveness while quick_check is blocked in worker thread
            max_lag_ms = 0.0
            for _ in range(5):
                t0 = time.monotonic()
                await asyncio.sleep(0.01)
                lag = (time.monotonic() - t0 - 0.01) * 1000
                if lag > max_lag_ms:
                    max_lag_ms = lag

            # Normal interactive work must remain unblocked during the worker scan
            accepted = await receive(rt, binding, event("msg-scan-ok", sends))
            assert accepted is not None
            assert accepted["job_id"]
            assert await rt.run_next(kinds=("ingress",)) is True

            release_scan.set()
            res1, res2 = await asyncio.gather(first, second)
            return max_lag_ms, res1, res2

        max_lag_ms, res1, res2 = asyncio.run(scenario())
        assert scan_count == 1
        assert seen_threads and seen_threads[0] != main_thread
        assert max_lag_ms < 120.0
        assert res1["status"] == "ok" and res1["integrity"] == "ok"
        assert res2["status"] == "ok" and res2["integrity"] == "ok"
    finally:
        asyncio.run(rt.close())


def test_batch_a_busy_timeout_cancel_and_stale_result_mark_unchecked_without_blocking(
    tmp_path, monkeypatch
):
    # 1. Transient SQLITE_BUSY during startup -> status='unchecked', startup proceeds cleanly
    busy_dir = tmp_path / "busy_rt"
    busy_dir.mkdir(parents=True, exist_ok=True)
    rt_busy, _, deletions_busy, _, _ = construct(
        busy_dir,
        monkeypatch,
        groups=("group-456",),
        unlimited=True,
    )

    def raise_busy(_conn):
        err = sqlite3.OperationalError("database is locked")
        err.sqlite_errorcode = sqlite3.SQLITE_BUSY
        raise err

    checker = rt_busy.db_health_checker
    orig_check = checker.check

    async def busy_startup(*args, **kwargs):
        kwargs["quick_check_fn"] = raise_busy
        return await orig_check(*args, **kwargs)

    monkeypatch.setattr(checker, "check", busy_startup)
    asyncio.run(rt_busy.start(deletion_manifest=deletions_busy, legacy_writers_stopped=True))
    try:
        assert rt_busy.state == "ready"
        assert rt_busy.repository.corrupt is False
        assert rt_busy.repository.last_health_check["status"] == "unchecked"
        assert rt_busy.repository.last_health_check["reason"] == REASON_BUSY
        report = build_diagnostic_report(rt_busy)
        assert "暂未完成" in report["text"]
        assert REASON_BUSY in report["text"]
    finally:
        asyncio.run(rt_busy.close())

    # 2. Timeout interrupts SQLite via progress handler -> status='unchecked', reason='DB_CHECK_TIMEOUT'
    checker2 = DbIntegrityChecker()
    repo = Repository(tmp_path / "timeout.sqlite3")
    repo.migrate(now_ms=1_000_000)
    try:
        worker_exited = threading.Event()

        def long_sqlite_loop(conn):
            try:
                # Generate recursive CTE work so SQLite periodically invokes set_progress_handler
                conn.execute(
                    "WITH RECURSIVE cnt(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM cnt WHERE x<50000000) "
                    "SELECT count(*) FROM cnt"
                ).fetchall()
                return ["ok"]
            finally:
                worker_exited.set()

        async def run_timeout():
            return await checker2.check(
                repo.path,
                clock=lambda: 1_000_500,
                trigger="periodic",
                disk_status=repo.check_disk_space(),
                timeout_seconds=0.05,
                quick_check_fn=long_sqlite_loop,
            )

        res_to = asyncio.run(run_timeout())
        assert worker_exited.wait(timeout=3.0)
        assert res_to["status"] == "unchecked"
        assert res_to["integrity"] == "unchecked"
        assert res_to["reason"] == REASON_TIMEOUT
    finally:
        repo.close()

    # 3. Stale result arriving after runtime is closed/stopped does not mutate state
    stale_dir = tmp_path / "stale_rt"
    stale_dir.mkdir(parents=True, exist_ok=True)
    rt_stale, _, deletions_stale, _, _ = construct(
        stale_dir,
        monkeypatch,
        groups=("group-456",),
        unlimited=True,
    )
    asyncio.run(rt_stale.start(deletion_manifest=deletions_stale, legacy_writers_stopped=True))
    enter = threading.Event()
    allow_finish = threading.Event()

    def slow_corrupt_after_close(_conn):
        enter.set()
        allow_finish.wait(timeout=3.0)
        return ["*** late corrupt after close ***"]

    async def run_stale():
        task = asyncio.create_task(
            rt_stale.run_db_health_check(trigger="periodic", quick_check_fn=slow_corrupt_after_close)
        )
        assert await asyncio.to_thread(enter.wait, 2.0)
        await rt_stale.close()
        allow_finish.set()
        return await task

    asyncio.run(run_stale())
    assert rt_stale.state == "closed"
    assert rt_stale.repository.corrupt is False


def test_batch_a_corrupt_detection_stops_writes_and_exposes_manual_route_and_ui(
    tmp_path, monkeypatch
):
    # 1. Corrupt DB blocks startup and exposes read-only diagnostics
    bad_dir = tmp_path / "bad_rt"
    bad_dir.mkdir(parents=True, exist_ok=True)
    rt_bad, _, deletions_bad, _, platform = construct(
        bad_dir,
        monkeypatch,
        groups=("group-456",),
        unlimited=True,
    )
    orig_check = rt_bad.db_health_checker.check

    async def corrupt_startup(*args, **kwargs):
        kwargs["quick_check_fn"] = lambda _conn: ["*** page 42 malformed ***"]
        return await orig_check(*args, **kwargs)

    monkeypatch.setattr(rt_bad.db_health_checker, "check", corrupt_startup)
    with pytest.raises(StoreError, match="DB_CORRUPT_READ_ONLY"):
        asyncio.run(rt_bad.start(deletion_manifest=deletions_bad, legacy_writers_stopped=True))
    assert rt_bad.state == "corrupt"
    assert rt_bad.repository.corrupt is True
    with pytest.raises(StoreError, match="DB_CORRUPT_READ_ONLY"):
        with rt_bad.repository.transaction():
            pass
    rt_bad.repository.close()

    # 2. Manual POST /db_health/check on a live runtime returns timestamp & elapsed_ms, and detects runtime corruption
    ok_dir = tmp_path / "ok_rt"
    ok_dir.mkdir(parents=True, exist_ok=True)
    rt_ok, _, deletions_ok, _, plat_ok = construct(
        ok_dir,
        monkeypatch,
        groups=("group-456",),
        unlimited=True,
    )
    asyncio.run(rt_ok.start(deletion_manifest=deletions_ok, legacy_writers_stopped=True))
    try:
        path = tmp_path / "profile.json"
        _, _, _ = setup_view(path, enabled=True)
        handlers = {}
        ctx = SimpleNamespace(
            register_web_api=lambda route, handler, methods, _: handlers.update(
                {(route, methods[0]): handler}
            ),
            get_platform_inst=lambda _: plat_ok,
            get_config=lambda: {},
        )
        core = plugin_class()(ctx, {"mvp0_profile_path": str(path), "enabled": True})
        core.runtime = rt_ok
        assert ("/astrbot_plugin_yingying_core/db_health/check", "POST") in handlers
        sv = handlers[("/astrbot_plugin_yingying_core/db_health/check", "POST")].__self__

        res_ok = asyncio.run(sv.check_db_health())
        assert res_ok["status"] == "success"
        h_ok = res_ok["data"]["db_health"]
        assert h_ok["status"] == "ok"
        assert h_ok["trigger"] == "manual"
        assert h_ok["checked_at"] > 0
        assert h_ok["elapsed_ms"] >= 0

        # Next manual check returns SQLITE_CORRUPT -> transitions live runtime to corrupt & blocks writes
        def raise_corrupt(_conn):
            err = sqlite3.DatabaseError("database disk image is malformed")
            err.sqlite_errorcode = sqlite3.SQLITE_CORRUPT
            raise err

        orig_live_check = rt_ok.db_health_checker.check

        async def corrupt_manual(*args, **kwargs):
            kwargs["quick_check_fn"] = raise_corrupt
            return await orig_live_check(*args, **kwargs)

        monkeypatch.setattr(rt_ok.db_health_checker, "check", corrupt_manual)
        res_corrupt = asyncio.run(sv.check_db_health())
        assert res_corrupt["data"]["state"] == "corrupt"
        assert res_corrupt["data"]["db_health"]["status"] == "corrupt"
        assert rt_ok.state == "corrupt"
        with pytest.raises(StoreError, match="DB_CORRUPT_READ_ONLY"):
            with rt_ok.repository.transaction():
                pass
        act = read_activity(rt_ok)
        assert act["db_health"]["status"] == "corrupt"
    finally:
        asyncio.run(rt_ok.close())

    # 3. Frontend assets expose manual check button & unchecked state text
    base = Path(__file__).resolve().parents[1] / "views"
    s_html = (base / "盈盈面板" / "index.html").read_text(encoding="utf-8")
    s_js = (base / "盈盈面板" / "settings.js").read_text(encoding="utf-8")
    a_js = (base / "盈盈面板" / "activity.js").read_text(encoding="utf-8")
    assert "db-health-summary" in s_html and "check-db-health" in s_html
    assert "db_health/check" in s_js and "renderDbHealth" in s_js
    assert 'health.status === "unchecked"' in a_js
