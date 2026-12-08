"""Exercise the registered diagnostic routes and worker lifetime using a temporary SQLite ledger."""

import asyncio
import sqlite3
import threading
import time
from types import SimpleNamespace

import pytest

from astrbot_plugin_yingying_core import activity_view, diagnostic_read, settings_view
from astrbot_plugin_yingying_core.memory_reset import reset
from astrbot_plugin_yingying_core.store import Repository
from test_m2_plugin_memory import profile


@pytest.fixture
def core(tmp_path):
    profile_path = tmp_path / "profile.json"
    current_profile = profile(tmp_path)
    profile_path.write_text(current_profile.model_dump_json(), encoding="utf-8")
    repo = Repository(tmp_path / "diagnostic # ledger.sqlite3")
    repo.migrate(now_ms=1)
    try:
        runtime = SimpleNamespace(
            repository=repo, release_profile=current_profile, state="ready",
            clock=lambda: 100, scene_prompts=SimpleNamespace(
                snapshot=lambda: {"active": {}, "recent_errors": []},
            ),
        )
        plugin = SimpleNamespace(
            runtime=runtime, lifecycle_error=None,
            config={"enabled": True, "mvp0_profile_path": str(profile_path)},
        )
        routes = {}
        view = settings_view.SettingsView(plugin)
        view.register(SimpleNamespace(register_web_api=lambda route, handler, methods, _: routes.update(
            {(route.rsplit("/", 1)[-1], methods[0]): handler},
        )))
        yield plugin, view, routes
    finally:
        repo.close()


async def wait_until(predicate, timeout=2):
    async with asyncio.timeout(timeout):
        while not predicate():
            await asyncio.sleep(0.001)


def test_registered_routes_open_separate_read_only_connections(core, monkeypatch):
    plugin, view, routes = core
    main_thread = threading.get_ident()
    main_db = plugin.runtime.repository.connection
    main_statements = []
    main_db.set_trace_callback(main_statements.append)
    seen = []

    def check_connection(conn):
        assert threading.get_ident() != main_thread
        assert conn is not main_db
        assert conn.in_transaction
        assert conn.execute("PRAGMA query_only").fetchone()[0] == 1
        # Bypass query_only to verify the open mode independently prevents writes.
        conn.execute("PRAGMA query_only=OFF")
        with pytest.raises(sqlite3.OperationalError, match="readonly"):
            conn.execute("CREATE TABLE must_not_write (id INTEGER)")
        conn.execute("PRAGMA query_only=ON")
        seen.append(conn)

    def read_activity(worker_view):
        check_connection(worker_view.repository.connection)
        return activity_view.read_activity(worker_view)

    def diagnostics(worker_view, **options):
        check_connection(worker_view.repository.connection)
        return activity_view.build_diagnostic_report(worker_view, **options)

    def settings(conn, task_id):
        check_connection(conn)
        return real_settings(conn, task_id)

    real_settings = settings_view._read_overview_ledger
    monkeypatch.setattr(settings_view, "read_activity", read_activity)
    monkeypatch.setattr(settings_view, "build_diagnostic_report", diagnostics)
    monkeypatch.setattr(settings_view, "_read_overview_ledger", settings)

    async def run():
        activity = (await routes["activity", "GET"]())["data"]
        assert activity["issue"] is None and activity["activity"]["observed_at"] == 100
        diagnostics_result = (await routes["diagnostics", "GET"]())["data"]
        assert diagnostics_result["report"]["generated_at"] == 100
        result = (await routes["settings", "GET"]())["data"]
        assert result["schema"] >= 60
        assert result["prompt_cache_stats"]["sample_attempts"] == 0
        assert main_statements == []
        assert len(seen) == 3
        assert len({id(conn) for conn in seen}) == 3
        for conn in seen:
            with pytest.raises(sqlite3.ProgrammingError):
                conn.execute("SELECT 1")

    asyncio.run(run())
    # The offline synchronous entry continues using the caller's connection.
    monkeypatch.setattr(settings_view, "build_diagnostic_report", activity_view.build_diagnostic_report)
    assert view.read_diagnostics()["report"]["generated_at"] == 100
    assert main_statements


@pytest.mark.parametrize("cancel_request", [False, True])
def test_one_slot_survives_timeout_or_cancellation(core, monkeypatch, cancel_request):
    plugin, view, routes = core
    started = threading.Event()
    release = threading.Event()
    calls = []

    def blocked(worker_view):
        calls.append(threading.get_ident())
        started.set()
        assert release.wait(3)
        worker_view.check_deadline()
        return {"private": "result"}

    monkeypatch.setattr(settings_view, "read_activity", blocked)
    monkeypatch.setattr(diagnostic_read, "READ_TIMEOUT_SECONDS", 0.12)

    async def run():
        activity = routes["activity", "GET"]
        request = asyncio.create_task(activity())
        await wait_until(started.is_set)
        coordinator = plugin.runtime._diagnostic_reader
        slot = coordinator._slot
        assert (await view.diagnostics())["data"]["issue"] == diagnostic_read.BUSY
        settings = (await routes["settings", "GET"]())["data"]
        assert settings["prompt_cache_issue"] == diagnostic_read.BUSY
        assert settings["prompt_cache_stats"] is None
        if cancel_request:
            request.cancel()
            with pytest.raises(asyncio.CancelledError):
                await request
        else:
            reply = (await request)["data"]
            assert reply["issue"] == diagnostic_read.TIMEOUT and reply["activity"] is None
        assert slot.thread.is_alive()
        assert (await activity())["data"]["issue"] == diagnostic_read.BUSY
        assert len(calls) == 1
        release.set()
        await wait_until(lambda: coordinator._slot is None)
        assert not slot.thread.is_alive()
        assert (await view.diagnostics())["data"]["report"] is not None

    try:
        asyncio.run(run())
    finally:
        release.set()


def test_equivalent_waiters_share_one_consistent_snapshot(core, monkeypatch):
    plugin, view, _ = core
    main_db = plugin.runtime.repository.connection
    main_db.execute("CREATE TABLE ordinary_writes (id INTEGER)")
    started = threading.Event()
    release = threading.Event()
    dispatched = []

    def blocked(worker_view):
        conn = worker_view.repository.connection
        query = "SELECT COUNT(*) FROM ordinary_writes"
        before = conn.execute(query).fetchone()[0]
        dispatched.append(1)
        started.set()
        assert release.wait(3)
        return {"counts": [before, conn.execute(query).fetchone()[0]]}

    monkeypatch.setattr(settings_view, "read_activity", blocked)

    async def run():
        first = asyncio.create_task(view.activity())
        await wait_until(started.is_set)
        second = asyncio.create_task(settings_view.SettingsView(plugin).activity())
        slot = plugin.runtime._diagnostic_reader._slot
        await wait_until(lambda: slot.waiters == 2)
        first.cancel()
        with pytest.raises(asyncio.CancelledError):
            await first
        main_db.execute("INSERT INTO ordinary_writes VALUES (1)")
        assert (await view.diagnostics())["data"]["issue"] == diagnostic_read.BUSY
        release.set()
        assert (await second)["data"]["activity"] == {"counts": [0, 0]}
        assert dispatched == [1]
        assert (await view.activity())["data"]["activity"] == {"counts": [1, 1]}
        assert dispatched == [1, 1]

    try:
        asyncio.run(run())
    finally:
        release.set()


@pytest.mark.parametrize("mutation", ["reload", "hot_profile", "reset", "revoke"])
def test_discards_an_inflight_snapshot_after_lifecycle_or_security_changes(core, monkeypatch, mutation):
    plugin, view, _ = core
    runtime = plugin.runtime
    started = threading.Event()
    release = threading.Event()

    def blocked(worker_view):
        started.set()
        assert release.wait(3)
        return {"private": "read before authorization changed"}

    monkeypatch.setattr(settings_view, "read_activity", blocked)

    async def run():
        request = asyncio.create_task(view.activity())
        await wait_until(started.is_set)
        if mutation == "reload":
            plugin.runtime = SimpleNamespace(**vars(runtime))
        elif mutation == "hot_profile":
            runtime.release_profile = runtime.release_profile.model_copy()
        elif mutation == "reset":
            reset(runtime.repository, command_id="reset", cutoff_seq=0, now=100)
        else:
            runtime.repository.connection.execute(
                "INSERT INTO yy_audit VALUES('grant-change','grant-revoke','grant','g',"
                "'active','revoked','HOST_REVOKED','host',100,'')",
            )
        release.set()
        reply = (await request)["data"]
        assert reply["activity"] is None
        assert reply["issue"] == diagnostic_read.INVALIDATED

    try:
        asyncio.run(run())
    finally:
        release.set()


@pytest.mark.parametrize("failure_at", ["inputs", "worker_validation", "final_validation"])
def test_runtime_stamp_failures_return_unavailable_and_release_slot(core, failure_at):
    plugin, _, _ = core
    reader = diagnostic_read.DiagnosticReader()
    stamp_calls = 0

    def capture_inputs():
        if failure_at == "inputs":
            raise RuntimeError("cannot capture inputs")
        return diagnostic_read.DiagnosticInputs.capture(plugin.runtime, activity=True)

    def stamp():
        nonlocal stamp_calls
        stamp_calls += 1
        if failure_at == "worker_validation" or stamp_calls == 2:
            raise RuntimeError("cannot validate runtime")
        return 0

    async def run():
        callback_errors = []
        asyncio.get_running_loop().set_exception_handler(lambda _, context: callback_errors.append(context))
        data, issue = await reader.read(("activity",), capture_inputs, lambda _: {"private": True}, stamp)
        assert data is None and issue == diagnostic_read.UNAVAILABLE
        assert not callback_errors
        assert reader._slot is None

    asyncio.run(run())


def test_sqlite_lock_wait_is_short_and_releases_slot(core):
    plugin, view, _ = core
    repo = plugin.runtime.repository
    db = repo.connection
    db.execute("PRAGMA journal_mode=DELETE")
    db.execute("BEGIN EXCLUSIVE")
    start = time.monotonic()
    try:
        reply = asyncio.run(view.diagnostics())["data"]
    finally:
        db.rollback()
    assert time.monotonic() - start < 2
    assert reply["issue"] == diagnostic_read.BUSY
    assert asyncio.run(view.diagnostics())["data"]["report"] is not None


def test_sqlite_progress_handler_interrupts_cancelled_query(core, monkeypatch):
    plugin, view, _ = core
    started = threading.Event()
    interrupted = []

    def expensive(worker_view):
        conn = worker_view.repository.connection
        started.set()
        try:
            conn.execute(
                "WITH RECURSIVE nums(n) AS (SELECT 0 UNION ALL SELECT n+1 FROM nums WHERE n<1000000000) "
                "SELECT SUM(n) FROM nums",
            ).fetchone()
        except sqlite3.OperationalError as error:
            interrupted.append(error.sqlite_errorcode)
            raise

    monkeypatch.setattr(diagnostic_read, "READ_TIMEOUT_SECONDS", 0.12)
    monkeypatch.setattr(settings_view, "read_activity", expensive)

    async def run():
        request = asyncio.create_task(view.activity())
        await wait_until(started.is_set)
        reply = (await request)["data"]
        assert reply["issue"] == diagnostic_read.TIMEOUT
        await wait_until(lambda: plugin.runtime._diagnostic_reader._slot is None)
        assert interrupted == [sqlite3.SQLITE_INTERRUPT]
        assert (await view.diagnostics())["data"]["report"] is not None

    asyncio.run(run())
