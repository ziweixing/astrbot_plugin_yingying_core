"""M5 end-to-end offline reminders; no live model or platform."""

import asyncio
from datetime import datetime
from zoneinfo import ZoneInfo

from test_lifecycle import plugin_class
from test_m3x_qq_native import construct, drain, event, ready
from test_plugin_mvp0 import fake_http


async def setup(
    tmp_path, monkeypatch, *, enabled=True, groups=("group-456", "group-789")
):
    runtime, binding, deletions, probe, _ = construct(
        tmp_path, monkeypatch, groups=groups, m5_enabled=enabled
    )
    now = [runtime.clock()]

    def clock():
        return now[0]

    runtime.lease_ms = 300000
    for obj in (
        runtime,
        runtime.scheduler,
        runtime.reminders,
        runtime.delivery,
        runtime.ingress,
        runtime.evidence,
        runtime.payloads,
        runtime.gateway,
        runtime.event_registry,
        runtime.delivery.attention,
    ):
        obj.clock = clock
    await ready(runtime, binding, deletions)
    sent = []

    async def send_message(session, chain):
        sent.append((session, chain))
        return True

    binding.context.send_message = send_message
    runtime.transport.session_factory = lambda scope: (
        scope.conversation_type,
        scope.conversation_id,
    )
    runtime.transport.notice_chain_factory = lambda text, member: (member, text)
    plugin = plugin_class()(None, {"enabled": True})
    plugin.bind_runtime(
        runtime, binding, deletion_manifest=deletions, legacy_writer_probe=probe
    )
    calls = fake_http(monkeypatch)
    return runtime, plugin, now, sent, calls


def advance(runtime, now, milliseconds):
    _ = runtime
    now[0] += milliseconds


async def message(
    runtime,
    plugin,
    identity,
    text,
    *,
    group="group-456",
    private=False,
    sender="user-openid",
    stopped=False,
):
    direct = []
    native = event(identity, direct, group=group, private=private, stopped=stopped)
    native.get_message_str = lambda: text
    native.get_sender_id = lambda: sender
    await plugin.ingress_event(native)
    await drain(runtime)
    result = await runtime.send_next()
    return direct, result


def test_three_scopes_due_once_no_model(tmp_path, monkeypatch):
    async def run():
        runtime, plugin, now, sent, calls = await setup(tmp_path, monkeypatch)
        for ident, group, private in [
            ("a", "group-456", False),
            ("b", "group-789", False),
            ("p", "unused", True),
        ]:
            direct, result = await message(
                runtime,
                plugin,
                ident,
                "10分钟后提醒我喝水",
                group=group,
                private=private,
            )
            assert result["state"] == "submitted" and "已安排提醒" in direct[0][1]
        assert not calls
        db = runtime.repository.connection
        assert (
            db.execute(
                "SELECT count(*) FROM yy_reminders WHERE state='scheduled'"
            ).fetchone()[0]
            == 3
        )
        advance(runtime, now, 600001)
        assert runtime.tick_reminders() == 3
        assert runtime.tick_reminders() == 0
        for _ in range(3):
            assert (await runtime.send_next())["state"] == "submitted"
        assert len(sent) == 3
        targets = {x[0] for x in sent}
        assert targets == {
            ("group", "group-456"),
            ("group", "group-789"),
            ("private", "user-openid"),
        }
        assert all(
            payload[0] == "user-openid"
            for session, payload in sent
            if session[0] == "group"
        )
        assert all(
            payload[0] is None for session, payload in sent if session[0] == "private"
        )
        assert (
            db.execute(
                "SELECT count(*) FROM yy_reminders WHERE state='submitted'"
            ).fetchone()[0]
            == 3
        )
        assert runtime.tick_reminders() == 0 and await runtime.send_next() is None
        await plugin.terminate()

    asyncio.run(run())


def test_query_owner_cancel_and_reschedule(tmp_path, monkeypatch):
    async def run():
        runtime, plugin, now, sent, calls = await setup(tmp_path, monkeypatch)
        _, result = await message(runtime, plugin, "create", "10分钟后提醒我开会")
        assert result["state"] == "submitted"
        row = runtime.repository.connection.execute(
            "SELECT id,due_at FROM yy_reminders"
        ).fetchone()
        ident, old_due = row[0], row[1]
        direct, _ = await message(
            runtime, plugin, "other", "取消提醒 " + ident, sender="other-user"
        )
        assert "没有找到" in direct[0][1]
        assert (
            runtime.repository.connection.execute(
                "SELECT state FROM yy_reminders"
            ).fetchone()[0]
            == "scheduled"
        )
        direct, _ = await message(runtime, plugin, "query", "我的提醒")
        assert ident in direct[0][1] and "开会" in direct[0][1]
        direct, _ = await message(
            runtime, plugin, "change", "改期提醒 " + ident + " 20分钟后"
        )
        assert "已改期" in direct[0][1]
        assert (
            runtime.repository.connection.execute(
                "SELECT due_at FROM yy_reminders"
            ).fetchone()[0]
            > old_due
        )
        advance(runtime, now, 600001)
        assert runtime.tick_reminders() == 0
        direct, _ = await message(runtime, plugin, "cancel", "取消提醒 " + ident)
        assert "已取消" in direct[0][1]
        advance(runtime, now, 600001)
        assert runtime.tick_reminders() == 0 and not sent and not calls
        await plugin.terminate()

    asyncio.run(run())


def test_absolute_time_and_ambiguous_request(tmp_path, monkeypatch):
    async def run():
        runtime, plugin, now, sent, calls = await setup(tmp_path, monkeypatch)
        due = datetime.fromtimestamp(
            (now[0] + 7200000) / 1000, ZoneInfo("Asia/Shanghai")
        ).strftime("%Y-%m-%d %H:%M")
        direct, _ = await message(
            runtime, plugin, "date", due + " 提醒我提交报告", private=True
        )
        assert "已安排提醒" in direct[0][1]
        direct, _ = await message(
            runtime, plugin, "ambiguous", "明天提醒我喝水", private=True
        )
        assert "明确时间" in direct[0][1]
        assert (
            runtime.repository.connection.execute(
                "SELECT count(*) FROM yy_reminders"
            ).fetchone()[0]
            == 1
        )
        assert not calls and not sent
        await plugin.terminate()

    asyncio.run(run())


async def reopen(tmp_path, monkeypatch, now, sent, *, enabled=True):
    runtime, binding, deletions, probe, _ = construct(
        tmp_path, monkeypatch, groups=("group-456", "group-789"), m5_enabled=enabled
    )

    def clock():
        return now[0]

    runtime.lease_ms = 300000
    for obj in (
        runtime,
        runtime.scheduler,
        runtime.reminders,
        runtime.delivery,
        runtime.ingress,
        runtime.evidence,
        runtime.payloads,
        runtime.gateway,
        runtime.event_registry,
        runtime.delivery.attention,
    ):
        obj.clock = clock
    await ready(runtime, binding, deletions)

    async def send_message(session, chain):
        sent.append((session, chain))
        return True

    binding.context.send_message = send_message
    runtime.transport.session_factory = lambda scope: (
        scope.conversation_type,
        scope.conversation_id,
    )
    runtime.transport.notice_chain_factory = lambda text, member: (member, text)
    plugin = plugin_class()(None, {"enabled": True})
    plugin.bind_runtime(
        runtime, binding, deletion_manifest=deletions, legacy_writer_probe=probe
    )
    return runtime, plugin


def test_restart_late_once_and_expired_not_sent(tmp_path, monkeypatch):
    async def run():
        runtime, plugin, now, sent, calls = await setup(tmp_path, monkeypatch)
        # Registration persists even when the event-bound acknowledgement is never sent.
        first = event("late", [])
        first.get_message_str = lambda: "10分钟后提醒我喝水"
        await plugin.ingress_event(first)
        await drain(runtime)
        second = event("expired", [], group="group-789")
        second.get_message_str = lambda: "10分钟后提醒我开会"
        await plugin.ingress_event(second)
        await drain(runtime)
        db = runtime.repository.connection
        db.execute(
            "UPDATE yy_reminders SET due_at=? WHERE body='开会'", (now[0] - 86400001,)
        )
        await plugin.terminate()
        now[0] += 601000
        runtime, plugin = await reopen(tmp_path, monkeypatch, now, sent)
        assert runtime.tick_reminders() == 1
        assert (await runtime.send_next())["state"] == "submitted"
        assert len(sent) == 1 and "已迟到" in sent[0][1][1]
        assert runtime.transport.binding._platform().last_scene == (
            "group-456",
            "group",
        )
        assert (
            runtime.repository.connection.execute(
                "SELECT state FROM yy_reminders WHERE body='开会'"
            ).fetchone()[0]
            == "expired"
        )
        await plugin.terminate()
        runtime, plugin = await reopen(tmp_path, monkeypatch, now, sent)
        assert (
            runtime.tick_reminders() == 0
            and await runtime.send_next() is None
            and len(sent) == 1
        )
        assert not calls
        await plugin.terminate()

    asyncio.run(run())


def test_queued_cancel_does_not_send_and_original_due_audited(tmp_path, monkeypatch):
    async def run():
        runtime, plugin, now, sent, _ = await setup(tmp_path, monkeypatch)
        await message(runtime, plugin, "create", "10分钟后提醒我吃药")
        row = runtime.repository.connection.execute(
            "SELECT id,due_at FROM yy_reminders"
        ).fetchone()
        ident, due = row[0], row[1]
        advance(runtime, now, 600000)
        assert runtime.tick_reminders() == 1
        direct, result = await message(runtime, plugin, "cancel", "取消提醒 " + ident)
        assert result["state"] == "submitted" and "已取消" in direct[0][1]
        assert await runtime.send_next() is None and not sent
        audit = runtime.repository.connection.execute(
            "SELECT action,old_due_at FROM yy_reminder_events WHERE action='cancel'"
        ).fetchone()
        assert tuple(audit) == ("cancel", due)
        await plugin.terminate()

    asyncio.run(run())


def test_unknown_notification_and_duplicate_event_never_replay(tmp_path, monkeypatch):
    async def run():
        runtime, plugin, now, sent, calls = await setup(tmp_path, monkeypatch)
        await message(runtime, plugin, "same", "10分钟后提醒我喝水")
        direct, result = await message(runtime, plugin, "same", "10分钟后提醒我喝水")
        assert result is None and not direct
        assert (
            runtime.repository.connection.execute(
                "SELECT count(*) FROM yy_reminders"
            ).fetchone()[0]
            == 1
        )

        async def failed(session, chain):
            sent.append((session, chain))
            raise TimeoutError("fixture unknown")

        runtime.transport.binding.context.send_message = failed
        advance(runtime, now, 600000)
        assert runtime.tick_reminders() == 1
        assert (await runtime.send_next())["state"] == "uncertain"
        assert (
            runtime.tick_reminders() == 0
            and await runtime.send_next() is None
            and len(sent) == 1
        )
        assert (
            runtime.repository.connection.execute(
                "SELECT state FROM yy_reminders"
            ).fetchone()[0]
            == "uncertain"
        )
        assert not calls
        await plugin.terminate()

    asyncio.run(run())


def test_disabled_and_host_rejected_do_not_register(tmp_path, monkeypatch):
    async def run():
        runtime, plugin, now, sent, calls = await setup(
            tmp_path, monkeypatch, enabled=False
        )
        direct, result = await message(
            runtime, plugin, "disabled", "10分钟后提醒我喝水", stopped=True
        )
        assert result is None and not direct and not calls
        assert not runtime.repository.connection.execute(
            "SELECT 1 FROM yy_reminders"
        ).fetchone()
        assert runtime.tick_reminders() == 0
        await plugin.terminate()

    asyncio.run(run())


def test_specific_query_and_edit_content(tmp_path, monkeypatch):
    async def run():
        runtime, plugin, now, sent, calls = await setup(tmp_path, monkeypatch)
        await message(runtime, plugin, "create", "10分钟后提醒我开会")
        ident = runtime.repository.connection.execute(
            "SELECT id FROM yy_reminders"
        ).fetchone()[0]
        direct, _ = await message(
            runtime, plugin, "edit", "修改提醒 " + ident + " 内容 带上资料"
        )
        assert "已修改" in direct[0][1]
        direct, _ = await message(runtime, plugin, "lookup", "查询提醒 " + ident)
        assert "带上资料" in direct[0][1] and ident in direct[0][1]
        advance(runtime, now, 600000)
        assert runtime.tick_reminders() == 1
        assert (await runtime.send_next())["state"] == "submitted"
        assert "带上资料" in sent[0][1][1] and "开会" not in sent[0][1][1]
        assert not calls
        await plugin.terminate()

    asyncio.run(run())


def test_background_pump_dispatches_due_reminder(tmp_path, monkeypatch):
    async def run():
        runtime, plugin, now, sent, calls = await setup(tmp_path, monkeypatch)
        await message(runtime, plugin, "create", "10分钟后提醒我喝水", private=True)
        runtime.background = asyncio.create_task(runtime._serve())
        advance(runtime, now, 600000)
        runtime.wakeup.set()
        for _ in range(100):
            if sent:
                break
            await asyncio.sleep(0.01)
        assert len(sent) == 1 and sent[0][0] == ("private", "user-openid") and not calls
        await plugin.terminate()

    asyncio.run(run())


def test_deleted_request_redacts_reminder_and_prevents_notice(tmp_path, monkeypatch):
    async def run():
        runtime, plugin, now, sent, _ = await setup(tmp_path, monkeypatch)
        await message(runtime, plugin, "delete-source", "10分钟后提醒我喝水")
        source = runtime.repository.connection.execute(
            "SELECT id,scope,revision FROM yy_evidence WHERE external_id='delete-source'"
        ).fetchone()
        await runtime.evidence.tombstone(
            command_id="erase-reminder-source",
            scope=source["scope"],
            evidence_id=source["id"],
            expected_revision=source["revision"],
        )
        row = runtime.repository.connection.execute(
            "SELECT state,body FROM yy_reminders"
        ).fetchone()
        assert tuple(row) == ("redacted", "")
        advance(runtime, now, 600000)
        assert runtime.tick_reminders() == 0 and not sent
        await plugin.terminate()

    asyncio.run(run())


def test_wrong_group_and_stopped_private_never_create_reminder(tmp_path, monkeypatch):
    async def run():
        runtime, plugin, now, sent, calls = await setup(tmp_path, monkeypatch)
        for ident, group, private, stopped in [
            ("outside", "not-listed", False, False),
            ("stopped", "unused", True, True),
        ]:
            native = event(ident, [], group=group, private=private, stopped=stopped)
            native.get_message_str = lambda: "10分钟后提醒我喝水"
            await plugin.ingress_event(native)
        await drain(runtime)
        assert not runtime.repository.connection.execute(
            "SELECT 1 FROM yy_reminders"
        ).fetchone()
        assert not calls and not sent
        await plugin.terminate()

    asyncio.run(run())


def test_upgrade_from_25_twice(tmp_path):
    import shutil
    from pathlib import Path
    from astrbot_plugin_yingying_core.store import Repository

    old = tmp_path / "old_migrations"
    old.mkdir()
    source = Path(__file__).parents[1] / "migrations"
    migrations = sorted(source.glob("[0-9][0-9][0-9]_*.sql"))
    for path in migrations:
        if int(path.name[:3]) <= 25:
            shutil.copyfile(path, old / path.name)
    repo = Repository(tmp_path / "upgrade.db")
    repo.migrate(now_ms=1, directory=old)
    before = dict(
        repo.connection.execute("SELECT version,checksum FROM yy_schema_migrations")
    )
    repo.migrate(now_ms=2)
    repo.migrate(now_ms=3)
    after = dict(
        repo.connection.execute("SELECT version,checksum FROM yy_schema_migrations")
    )
    assert len(before) == 25
    assert sorted(after) == [int(path.name[:3]) for path in migrations]
    assert all(after[k] == v for k, v in before.items())
    assert repo.connection.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
    assert not repo.connection.execute("PRAGMA foreign_key_check").fetchall()
    repo.close()


def test_m5_disabled_does_not_register_normal_direct_text(tmp_path, monkeypatch):
    async def run():
        runtime, plugin, now, sent, calls = await setup(
            tmp_path, monkeypatch, enabled=False
        )
        direct, result = await message(
            runtime, plugin, "disabled-direct", "10分钟后提醒我喝水"
        )
        assert result["state"] == "submitted" and len(direct) == 1 and len(calls) == 1
        assert not runtime.repository.connection.execute(
            "SELECT 1 FROM yy_reminders"
        ).fetchone()
        assert runtime.tick_reminders() == 0 and not sent
        await plugin.terminate()

    asyncio.run(run())


def test_recipient_acknowledgement_has_own_evidence(tmp_path, monkeypatch):
    async def run():
        runtime, plugin, now, sent, calls = await setup(tmp_path, monkeypatch)
        await message(runtime, plugin, "create", "10分钟后提醒我喝水")
        ident = runtime.repository.connection.execute(
            "SELECT id FROM yy_reminders"
        ).fetchone()[0]
        advance(runtime, now, 600000)
        assert runtime.tick_reminders() == 1
        assert (await runtime.send_next())["state"] == "submitted"
        wrong, _ = await message(
            runtime, plugin, "wrong-ack", "确认收到提醒 " + ident, sender="other-user"
        )
        assert "没有找到" in wrong[0][1]
        direct, _ = await message(runtime, plugin, "ack", "确认收到提醒 " + ident)
        assert "收悉确认" in direct[0][1]
        db = runtime.repository.connection
        assert (
            db.execute("SELECT state FROM yy_reminders").fetchone()[0] == "acknowledged"
        )
        assert (
            db.execute(
                "SELECT count(*) FROM yy_reminder_events WHERE action='acknowledge'"
            ).fetchone()[0]
            == 1
        )
        assert (
            db.execute(
                "SELECT count(*) FROM yy_delivery_receipts WHERE kind='confirmed'"
            ).fetchone()[0]
            == 0
        )
        await plugin.terminate()

    asyncio.run(run())


def test_ambiguous_native_group_target_not_scheduled(tmp_path, monkeypatch):
    async def run():
        runtime, plugin, now, sent, calls = await setup(
            tmp_path, monkeypatch, groups=("group-456", "group_with_underscore")
        )
        direct, result = await message(
            runtime,
            plugin,
            "unsafe-target",
            "10分钟后提醒我喝水",
            group="group_with_underscore",
        )
        assert result["state"] == "submitted" and "没有安排" in direct[0][1]
        assert not runtime.repository.connection.execute(
            "SELECT 1 FROM yy_reminders"
        ).fetchone()
        assert not sent and not calls
        await plugin.terminate()

    asyncio.run(run())


def test_disabled_restart_preserves_pending_until_reenabled(tmp_path, monkeypatch):
    async def run():
        runtime, plugin, now, sent, _ = await setup(tmp_path, monkeypatch)
        await message(runtime, plugin, "persist", "10分钟后提醒我带伞")
        await plugin.terminate()
        now[0] += 600001
        runtime, plugin = await reopen(tmp_path, monkeypatch, now, sent, enabled=False)
        assert runtime.tick_reminders() == 0 and not sent
        assert (
            runtime.repository.connection.execute(
                "SELECT state FROM yy_reminders"
            ).fetchone()[0]
            == "scheduled"
        )
        await plugin.terminate()
        runtime, plugin = await reopen(tmp_path, monkeypatch, now, sent, enabled=True)
        assert (
            runtime.tick_reminders() == 1
            and (await runtime.send_next())["state"] == "submitted"
        )
        assert len(sent) == 1
        await plugin.terminate()

    asyncio.run(run())


def test_active_visible_after_acknowledged_history(tmp_path, monkeypatch):
    async def run():
        runtime, plugin, now, sent, calls = await setup(tmp_path, monkeypatch)
        try:
            await message(runtime, plugin, "old", "1分钟后提醒我旧事项", private=True)
            advance(runtime, now, 60000)
            assert runtime.tick_reminders() == 1
            assert (await runtime.send_next())["state"] == "submitted"
            conn = runtime.repository.connection
            ident = conn.execute("SELECT id FROM yy_reminders").fetchone()[0]
            await message(runtime, plugin, "ack", "确认收到提醒 " + ident, private=True)
            row = dict(conn.execute("SELECT * FROM yy_reminders").fetchone())
            for i in range(9):
                row["id"] = f"abc{i:09x}"
                conn.execute(
                    "INSERT INTO yy_reminders ("
                    + ",".join(row)
                    + ") VALUES ("
                    + ",".join("?" for _ in row)
                    + ")",
                    tuple(row.values()),
                )
            await message(runtime, plugin, "new", "10分钟后提醒我新事项", private=True)
            direct, _ = await message(runtime, plugin, "list", "我的提醒", private=True)
            assert "新事项" in direct[0][1]
            assert direct[0][1].index("新事项") < direct[0][1].index("旧事项")
            direct, _ = await message(
                runtime, plugin, "history", "查询提醒 " + ident, private=True
            )
            assert ident in direct[0][1] and "用户确认收到" in direct[0][1]
            assert not calls
        finally:
            await plugin.terminate()

    asyncio.run(run())


def test_unfinished_reminder_pagination_is_scoped(tmp_path, monkeypatch):
    async def run():
        runtime, plugin, now, sent, calls = await setup(tmp_path, monkeypatch)
        try:
            await message(runtime, plugin, "create-page", "10分钟后提醒我事项0")
            conn = runtime.repository.connection
            row = dict(conn.execute("SELECT * FROM yy_reminders").fetchone())
            for i in range(1, 12):
                row["id"] = f"abc{i:09x}"
                row["body"] = f"事项{i}"
                row["due_at"] += 1
                conn.execute(
                    "INSERT INTO yy_reminders ("
                    + ",".join(row)
                    + ") VALUES ("
                    + ",".join("?" for _ in row)
                    + ")",
                    tuple(row.values()),
                )
            direct, _ = await message(runtime, plugin, "first-page", "我的提醒")
            assert "我的提醒 第2页" in direct[0][1] and "事项11" not in direct[0][1]
            direct, _ = await message(runtime, plugin, "second-page", "我的提醒 第2页")
            assert "事项10" in direct[0][1] and "事项11" in direct[0][1]
            direct, _ = await message(
                runtime, plugin, "other-page", "我的提醒 第2页", sender="other-user"
            )
            assert "事项" not in direct[0][1]
            direct, _ = await message(
                runtime, plugin, "other-group-page", "我的提醒 第2页", group="group-789"
            )
            assert "事项" not in direct[0][1]
            assert not calls and not sent
        finally:
            await plugin.terminate()

    asyncio.run(run())
