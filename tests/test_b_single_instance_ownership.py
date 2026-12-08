"""Offline acceptance tests for Plan 05 Batch B: Single-instance ownership & recovery."""

from __future__ import annotations

import asyncio
import importlib
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import time
from types import SimpleNamespace

import pytest

from astrbot_plugin_yingying_core import ownership as ownership_mod
from astrbot_plugin_yingying_core.activity_view import build_diagnostic_report, read_activity
from astrbot_plugin_yingying_core.contracts import Actor, ScopeKey
from astrbot_plugin_yingying_core.delivery import SpeechRequest
from astrbot_plugin_yingying_core.ownership import (
    acquire_ownership,
    companion_lock_path,
    is_held_by_any_process,
    probe_owner,
    release_ownership,
)
from astrbot_plugin_yingying_core.store import Repository, StoreError
from test_lifecycle import plugin_class
from test_m3x_qq_native import SCOPE, construct, event, ready, receive
from test_model_invocation import invocation as invocation
from test_plugin_mvp0 import fake_http
from test_runtime_integration import ACTOR as INTEG_ACTOR, SCOPE as INTEG_SCOPE, configured as configured
from test_settings_view import setup_view


def test_batch_b_30s_clock_and_loop_block_survival_without_stale_replay(configured):
    async def run():
        rt = configured.create(lease_ms=500)
        await rt.start(deletion_manifest=(), legacy_writers_stopped=True, background=True)
        initial_gen = rt.generation
        try:
            # Zero runtime:yingying rows in yy_leases
            assert (
                rt.repository.connection.execute(
                    "SELECT count(*) FROM yy_leases WHERE resource_key='runtime:yingying'"
                ).fetchone()[0]
                == 0
            )
            # Enqueue a proactive/group message that expires during the simulated 35s stall
            rt.delivery.enqueue(
                SpeechRequest(
                    command_id="expired-proactive-1",
                    scope=INTEG_SCOPE,
                    purpose="proactive",
                    text="过期主动消息不应补发",
                    cause_id="c-exp-1",
                    expected_conversation_revision=0,
                    evidence_refs=(),
                    expires_at=configured.provider.clock[0] + 5_000,
                )
            )
            # Simulate a 35-second event loop stall / clock jump far exceeding legacy 30s lease
            configured.provider.clock[0] += 35_000
            time.sleep(0.06)

            rt.require_ready()
            assert rt.generation == initial_gen

            # Expired proactive speech must NOT be sent
            await rt.accept(
                directed=True,
                scope=INTEG_SCOPE,
                actor=INTEG_ACTOR,
                external_id="after-35s-stall",
                text="停顿之后新消息",
            )
            deadline = time.monotonic() + 3.0
            while not configured.platform.sent and time.monotonic() < deadline:
                await asyncio.sleep(0.01)
            assert len(configured.platform.sent) == 1
            assert configured.platform.sent[0][1] == "fixture reply"
            exp_row = rt.repository.connection.execute(
                "SELECT state FROM yy_speeches WHERE cause_id='c-exp-1'"
            ).fetchone()
            assert exp_row["state"] != "confirmed"
        finally:
            await rt.close()

    asyncio.run(run())


def test_batch_b_two_process_lock_path_alias_noninheritable_cli_block_and_read_only(
    tmp_path, monkeypatch
):
    db_dir = tmp_path / "TwoProc"
    db_dir.mkdir(parents=True, exist_ok=True)
    db_path = db_dir / "ledger.sqlite3"
    repo = Repository(db_path)
    repo.migrate(now_ms=1_700_000_000_000)
    repo.close()

    src_root = str(Path(__file__).resolve().parents[2])
    env = {**os.environ, "PYTHONPATH": src_root}
    child_code = (
        "import os, sys, time\n"
        "from pathlib import Path\n"
        "from astrbot_plugin_yingying_core.ownership import acquire_ownership, release_ownership\n"
        "h = acquire_ownership(Path(sys.argv[1]), 'proc-holder', now_ms=1_700_000_000_000)\n"
        "print(f'LOCKED:{os.getpid()}', flush=True)\n"
        "sys.stdin.readline()\n"
        "release_ownership(h)\n"
    )
    proc = subprocess.Popen(
        [sys.executable, "-c", child_code, str(db_path)],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        env=env,
    )
    try:
        line = proc.stdout.readline().strip()
        assert line.startswith("LOCKED:"), proc.stderr.read()
        child_pid = int(line.split(":", 1)[1])

        # Windows case/relative path alias points to exact same companion lock
        alias_path = db_dir / "." / "LEDGER.SQLITE3"
        with pytest.raises(StoreError, match="RESOURCE_BUSY"):
            acquire_ownership(alias_path, "contender", now_ms=1_700_000_001_000)

        info = probe_owner(alias_path)
        assert info["busy"] is True
        assert info["in_process"] is False
        assert info["pid"] == child_pid and info["pid"] != os.getpid()
        assert Path(info["lock_path"]) == companion_lock_path(db_path)
        assert is_held_by_any_process(db_path) is True

        # memory_reset CLI must refuse while owner lock is held
        cli = subprocess.run(
            [
                sys.executable,
                "-m",
                "astrbot_plugin_yingying_core.memory_reset",
                "--database",
                str(db_path),
                "--command-id",
                "blocked-reset",
                "--cutoff-seq",
                "0",
            ],
            capture_output=True,
            text=True,
            env=env,
            timeout=15,
        )
        assert cli.returncode != 0
        assert "INSTANCE_STILL_ACTIVE" in (cli.stdout + cli.stderr)

        # Second process runtime with read_only_on_busy=True enters read-only diagnostic mode
        rt_ro, _, deletions_ro, _, plat_ro = construct(
            tmp_path / "ro_wrap" if False else db_dir,
            monkeypatch,
            groups=("group-456",),
            unlimited=True,
        )
        rt_ro.repository.close()
        rt_ro.repository = Repository(db_path)
        asyncio.run(
            rt_ro.start(
                deletion_manifest=deletions_ro,
                legacy_writers_stopped=True,
                read_only_on_busy=True,
            )
        )
        try:
            assert rt_ro.state == "read_only"
            assert rt_ro.read_only_reason == "OWNER_LOCK_HELD"
            assert rt_ro.ownership_status()["mode"] == "read_only"
            with pytest.raises(StoreError, match="RESOURCE_BUSY"):
                with rt_ro.repository.transaction():
                    pass

            p_path = db_dir / "profile.json"
            handlers = {}
            ctx = SimpleNamespace(
                register_web_api=lambda route, handler, methods, _: handlers.update(
                    {(route, methods[0]): handler}
                ),
                get_platform_inst=lambda _: plat_ro,
                get_config=lambda: {},
            )
            core = plugin_class()(ctx, {"mvp0_profile_path": str(p_path), "enabled": True})
            core.runtime = rt_ro
            sv = handlers[("/astrbot_plugin_yingying_core/activity", "GET")].__self__
            act_res = asyncio.run(sv.activity())
            diag_res = asyncio.run(sv.diagnostics())
            assert act_res["data"]["state"] == "read_only"
            assert act_res["data"]["error"] == "OWNER_LOCK_HELD"
            assert act_res["data"]["activity"]["ownership"]["mode"] == "read_only"
            assert "只读诊断模式" in diag_res["data"]["report"]["text"]
        finally:
            asyncio.run(rt_ro.close())
    finally:
        if proc.poll() is None:
            proc.stdin.write("quit\n")
            proc.stdin.flush()
            proc.wait(timeout=5)

    # After holder exits, OS releases companion lock cleanly
    assert is_held_by_any_process(db_path) is False
    h_parent = acquire_ownership(db_path, "parent-after-exit", now_ms=1_700_000_002_000)
    try:
        # Non-inheritable fd test: spawn a background sleeper child process while parent holds lock
        sleeper = subprocess.Popen(
            [sys.executable, "-c", "import time; time.sleep(0.4)"],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        # Release parent ownership BEFORE child sleeper exits -> new process must STILL acquire immediately!
        release_ownership(h_parent)
        probe_after = probe_owner(db_path)
        assert probe_after["busy"] is False
    finally:
        release_ownership(h_parent)
        if "sleeper" in locals():
            sleeper.wait(timeout=5)


def test_batch_b_hot_reload_module_generation_handoff_commit_gate_and_checkpoints(
    configured, tmp_path, monkeypatch
):
    async def run():
        old = configured.create()
        await old.start(deletion_manifest=(), legacy_writers_stopped=True)
        gen1 = old.generation
        await old.accept(
            directed=True, scope=INTEG_SCOPE, actor=INTEG_ACTOR, external_id="m-old", text="hello"
        )
        await old.run_next()
        claimed = old.delivery.claim(old.owner)
        old.delivery.validate_claim(claimed)

        # Simulate AstrBot reloading plugin python modules while host process keeps companion lock + registry
        reloaded = importlib.reload(ownership_mod)
        assert reloaded.probe_owner(old.repository.path)["generation"] == gen1

        new = configured.create()
        await new.start(
            deletion_manifest=(), legacy_writers_stopped=True, take_over=True
        )
        assert new.generation == gen1 + 1
        assert old.state == "superseded"

        # Old generation is immediately fenced at validate_claim, require_writer, and commit boundary
        with pytest.raises(StoreError, match="STALE_EXECUTOR"):
            old.delivery.validate_claim(claimed)
        with pytest.raises(StoreError, match="STALE_EXECUTOR"):
            with old.repository.transaction():
                pass
        # Test mid-transaction takeover / commit-time gate directly
        new_repo_gate_called = []
        with pytest.raises(StoreError, match="STALE_EXECUTOR"):
            with new.repository.transaction() as conn:
                conn.execute(
                    "INSERT INTO yy_audit VALUES(?,?,?,?,?,?,?,?,?,?)",
                    ("a1", "cmd-a1", "runtime", "test", "a", "b", "TEST", "sys", 1, "d"),
                )
                # Force new to be superseded mid-transaction
                new_repo_gate_called.append(1)
                new.quiesce_for_handoff()
        assert new_repo_gate_called == [1]
        assert (
            new.repository.connection.execute(
                "SELECT count(*) FROM yy_audit WHERE id='a1'"
            ).fetchone()[0]
            == 0
        )

        # Old claimed in-flight delivery recovered safely to 'uncertain' (zero dup send)
        assert (
            new.repository.connection.execute(
                "SELECT state FROM yy_outbox WHERE id=?", (claimed["id"],)
            ).fetchone()[0]
            == "uncertain"
        )
        assert configured.platform.sent == []

        await old.close()
        await new.close()

    asyncio.run(run())


def test_batch_b_worker_loop_failure_isolation_recovers_background_without_blocking_direct(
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
        fake_http(monkeypatch)
        sends = []
        bg_attempts = 0
        orig_bg = rt._background_pump

        async def flaky_background():
            nonlocal bg_attempts
            bg_attempts += 1
            if bg_attempts == 1:
                raise RuntimeError("transient_background_boom")
            await orig_bg()

        monkeypatch.setattr(rt, "_background_pump", flaky_background)

        async def scenario():
            rt.background = asyncio.create_task(rt._serve())
            # Wait until background loop fails once and enters recovery
            deadline = time.monotonic() + 2.0
            while bg_attempts < 2 and time.monotonic() < deadline:
                await asyncio.sleep(0.01)
            assert bg_attempts >= 2
            assert rt.state == "ready"
            # Direct message still answered cleanly by isolated _interactive_pump
            await receive(rt, binding, event("msg-isolated", sends))
            deadline2 = time.monotonic() + 3.0
            while not sends and time.monotonic() < deadline2:
                await asyncio.sleep(0.01)
            assert len(sends) == 1
            status = rt.ownership_status()
            assert status["loops"]["background"]["failures"] >= 1
            assert status["loops"]["background"]["last_error"] == "RuntimeError"
            assert status["loops"]["interactive"]["failures"] == 0
            diag = build_diagnostic_report(rt)
            assert "后台工作循环 background 发生异常" in diag["text"]

        asyncio.run(scenario())
    finally:
        asyncio.run(rt.close())


def test_batch_b_memory_reset_cli_holds_owner_lock_across_entire_write_lifecycle(
    tmp_path, monkeypatch
):
    db_dir = tmp_path / "reset_race"
    db_dir.mkdir(parents=True, exist_ok=True)
    rt_init, _, deletions, _, _ = construct(
        db_dir,
        monkeypatch,
        groups=("group-456",),
        unlimited=True,
    )
    db_path = Path(rt_init.repository.path)
    asyncio.run(rt_init.start(deletion_manifest=deletions, legacy_writers_stopped=True))
    asyncio.run(rt_init.close())

    env = dict(os.environ)
    env["PYTHONPATH"] = str(Path(__file__).resolve().parents[2])
    script = (
        "import json, sys\n"
        "from pathlib import Path\n"
        "from astrbot_plugin_yingying_core.memory_reset import run_offline_reset\n"
        "def pause():\n"
        "    print('RESET_HOLDING_LOCK', flush=True)\n"
        "    sys.stdin.readline()\n"
        "res = run_offline_reset(\n"
        "    Path(sys.argv[1]),\n"
        "    command_id='race-reset-cmd',\n"
        "    cutoff_seq=0,\n"
        "    before_commit_hook=pause,\n"
        ")\n"
        "print('DONE:' + json.dumps(res), flush=True)\n"
    )
    proc = subprocess.Popen(
        [sys.executable, "-c", script, str(db_path)],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        env=env,
    )
    try:
        line = proc.stdout.readline().strip()
        assert line == "RESET_HOLDING_LOCK", proc.stderr.read()

        # While reset holds the write connection open, a competing process CANNOT start or take the lock!
        assert is_held_by_any_process(db_path) is True
        info = probe_owner(db_path)
        assert info["busy"] is True and info["in_process"] is False
        with pytest.raises(StoreError, match="RESOURCE_BUSY"):
            acquire_ownership(db_path, "second-proc-start", now_ms=1_700_000_010_000)

        # A second process starting in read_only_on_busy mode is cleanly fenced out to read_only!
        rt_ro, _, del_ro, _, _ = construct(db_dir, monkeypatch, groups=("group-456",), unlimited=True)
        rt_ro.repository.close()
        rt_ro.repository = Repository(db_path)
        asyncio.run(
            rt_ro.start(
                deletion_manifest=del_ro,
                legacy_writers_stopped=True,
                read_only_on_busy=True,
            )
        )
        try:
            assert rt_ro.state == "read_only"
            assert rt_ro.read_only_reason == "OWNER_LOCK_HELD"
        finally:
            asyncio.run(rt_ro.close())

        # Let reset commit, close Repository, and release the lock
        proc.stdin.write("go\n")
        proc.stdin.flush()
        done_line = proc.stdout.readline().strip()
        proc.wait(timeout=10)
        assert proc.returncode == 0, proc.stderr.read()
        assert done_line.startswith("DONE:")
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait(timeout=5)

    # After reset closes and exits, the lock is released and another process can acquire cleanly
    assert is_held_by_any_process(db_path) is False
    recheck = Repository(db_path)
    try:
        row = recheck.connection.execute(
            "SELECT command_id, cutoff_seq FROM yy_memory_reset WHERE id=1"
        ).fetchone()
        assert row is not None and tuple(row) == ("race-reset-cmd", 0)
    finally:
        recheck.close()
    handle = acquire_ownership(db_path, "after-reset", now_ms=1_700_000_011_000)
    release_ownership(handle)
