"""End-to-end M6 QQ path with fake native transport and fake subtitle reader."""

import asyncio
import hashlib

import pytest

from astrbot_plugin_yingying_core.adapters.bilibili_read import VideoObservation
from astrbot_plugin_yingying_core.adapters.subtitle_executor import SubtitleExecutor
from test_lifecycle import plugin_class
from test_m3x_qq_native import construct, ready
from test_m5_reminders import message
from test_plugin_mvp0 import fake_http


async def make_runtime(tmp_path, monkeypatch, *, m5_enabled=False):
    runtime, binding, deletions, probe, _ = construct(
        tmp_path,
        monkeypatch,
        groups=("group-456", "group-789"),
        m6_enabled=True,
        m5_enabled=m5_enabled,
    )
    calls = []

    class Reader:
        async def read(self, target):
            calls.append(target.resource_id)
            return VideoObservation(
                bvid=target.resource_id,
                cid=1,
                title="示例标题",
                sources=("video_metadata", "subtitles"),
                text="离线字幕",
                text_digest=hashlib.sha256("离线字幕".encode()).hexdigest(),
                truncated=False,
                coverage="selected_subtitle_track",
                subtitle_language="zh-CN",
            )

    async def verify():
        return "123"

    runtime.m6.binding.available = lambda: True
    runtime.m6.binding.executor = SubtitleExecutor(Reader(), verify, "123")
    await ready(runtime, binding, deletions)
    sent = []

    async def send(session, chain):
        sent.append((session, chain))
        return True

    binding.context.send_message = send
    runtime.transport.session_factory = lambda scope: (
        scope.conversation_type,
        scope.conversation_id,
    )
    runtime.transport.notice_chain_factory = lambda text, member: (member, text)
    plugin = plugin_class()(None, {"enabled": True})
    plugin.bind_runtime(
        runtime, binding, deletion_manifest=deletions, legacy_writer_probe=probe
    )
    models = fake_http(monkeypatch)
    return runtime, plugin, calls, sent, models


def test_three_scopes_complete_with_source_and_no_model(tmp_path, monkeypatch):
    async def run():
        runtime, plugin, calls, sent, models = await make_runtime(tmp_path, monkeypatch)
        try:
            for ident, group, private in [
                ("one", "group-456", False),
                ("two", "group-789", False),
                ("three", "unused", True),
            ]:
                direct, _ = await message(
                    runtime,
                    plugin,
                    ident,
                    "读取B站字幕 BV1GJ411x7h7",
                    group=group,
                    private=private,
                )
                assert "已受理字幕任务" in direct[0][1]
                assert await runtime.run_execution_next()
                outcome = await runtime.send_next()
                assert outcome["state"] == "submitted"
            assert len(calls) == len(sent) == 3 and not models
            assert {x[0] for x in sent} == {
                ("group", "group-456"),
                ("group", "group-789"),
                ("private", "user-openid"),
            }
            assert all(
                "离线字幕" in payload[1]
                and "首P" in payload[1]
                and "zh-CN" in payload[1]
                for _, payload in sent
            )
            assert all(
                payload[0] == "user-openid"
                for session, payload in sent
                if session[0] == "group"
            )
            assert not await runtime.run_execution_next()
        finally:
            await plugin.terminate()

    asyncio.run(run())


def test_query_cancel_authorization_and_deleted_source(tmp_path, monkeypatch):
    async def run():
        runtime, plugin, calls, sent, models = await make_runtime(tmp_path, monkeypatch)
        try:
            direct, _ = await message(runtime, plugin, "a", "读取B站字幕 BV1GJ411x7h7")
            ident = direct[0][1].split("任务 ")[1].split("，")[0]
            await runtime.run_execution_next()
            direct, _ = await message(runtime, plugin, "q", "查询任务 " + ident)
            assert "离线字幕" in direct[0][1] and len(calls) == 1
            direct, _ = await message(
                runtime, plugin, "other", "查询任务 " + ident, sender="other-user"
            )
            assert "没有找到" in direct[0][1] and "离线字幕" not in direct[0][1]
            direct, _ = await message(
                runtime, plugin, "other-group", "取消任务 " + ident, group="group-789"
            )
            assert "没有找到" in direct[0][1]
            source = runtime.repository.connection.execute(
                "SELECT source_evidence_id FROM yy_user_task_requests"
            ).fetchone()[0]
            scope = runtime.repository.connection.execute(
                "SELECT scope FROM yy_user_task_requests"
            ).fetchone()[0]
            await runtime.evidence.tombstone(
                command_id="delete-m6",
                evidence_id=source,
                expected_revision=1,
                scope=scope,
            )
            direct, _ = await message(runtime, plugin, "deleted", "查询任务 " + ident)
            assert "没有找到" in direct[0][1] and "离线字幕" not in direct[0][1]
            assert not sent and not models
        finally:
            await plugin.terminate()

    asyncio.run(run())


def test_cancel_during_read_does_not_deliver_result(tmp_path, monkeypatch):
    async def run():
        runtime, plugin, calls, sent, models = await make_runtime(tmp_path, monkeypatch)
        started, release = asyncio.Event(), asyncio.Event()

        class Holding:
            async def read(self, target):
                calls.append(target.resource_id)
                started.set()
                await release.wait()
                return VideoObservation(
                    bvid=target.resource_id,
                    cid=1,
                    title="示例",
                    sources=("video_metadata",),
                    text="示例",
                    text_digest="0" * 64,
                    truncated=False,
                    coverage="metadata_only",
                )

        runtime.m6.binding.executor.reader = Holding()
        try:
            direct, _ = await message(runtime, plugin, "a", "读取B站字幕 BV1GJ411x7h7")
            ident = direct[0][1].split("任务 ")[1].split("，")[0]
            work = asyncio.create_task(runtime.run_execution_next())
            await started.wait()
            direct, _ = await message(runtime, plugin, "cancel", "取消任务 " + ident)
            assert "已请求取消" in direct[0][1]
            release.set()
            await work
            assert len(calls) == 1 and not sent and not models
            assert (
                runtime.repository.connection.execute(
                    "SELECT state FROM yy_user_task_requests"
                ).fetchone()[0]
                == "cancelled"
            )
        finally:
            release.set()
            await plugin.terminate()

    asyncio.run(run())


def test_account_failure_and_bad_input_are_honest(tmp_path, monkeypatch):
    async def run():
        from astrbot_plugin_yingying_core.store import StoreError

        runtime, plugin, calls, sent, models = await make_runtime(tmp_path, monkeypatch)

        async def wrong():
            raise StoreError("ACCOUNT_UNVERIFIED")

        runtime.m6.binding.executor.verify_identity = wrong
        try:
            direct, _ = await message(runtime, plugin, "bad", "读取B站字幕 BVbad")
            assert "没有执行" in direct[0][1]
            direct, _ = await message(
                runtime, plugin, "new", "读取B站字幕 BV1GJ411x7h7"
            )
            assert "已受理" in direct[0][1]
            await runtime.run_execution_next()
            assert (
                runtime.repository.connection.execute(
                    "SELECT state FROM yy_tasks"
                ).fetchone()[0]
                == "failed"
            )
            assert (await runtime.send_next())["state"] == "submitted"
            assert "账号未核验" in sent[0][1][1]
            assert not calls and not models
        finally:
            await plugin.terminate()

    asyncio.run(run())


def test_real_background_pump_and_persisted_query_after_restart(tmp_path, monkeypatch):
    async def run():
        runtime, plugin, calls, sent, models = await make_runtime(tmp_path, monkeypatch)
        direct, _ = await message(
            runtime, plugin, "bg", "读取B站字幕 BV1GJ411x7h7", private=True
        )
        ident = direct[0][1].split("任务 ")[1].split("，")[0]
        runtime.background = asyncio.create_task(runtime._serve())
        try:

            async def wait_sent():
                while not sent:
                    await asyncio.sleep(0.01)

            await asyncio.wait_for(wait_sent(), timeout=3)
            assert len(calls) == 1 and "离线字幕" in sent[0][1][1]
        finally:
            await plugin.terminate()
        restored, plugin2, calls2, sent2, models2 = await make_runtime(
            tmp_path, monkeypatch
        )
        try:
            direct, _ = await message(
                restored, plugin2, "after", "查询任务 " + ident, private=True
            )
            assert (
                "离线字幕" in direct[0][1] and not calls2 and not sent2 and not models2
            )
            assert not await restored.run_execution_next()
        finally:
            await plugin2.terminate()

    asyncio.run(run())


def test_ongoing_unknown_not_retried_after_restart(tmp_path, monkeypatch):
    async def run():
        runtime, plugin, calls, sent, models = await make_runtime(tmp_path, monkeypatch)
        started, release = asyncio.Event(), asyncio.Event()

        class Holding:
            async def read(self, target):
                calls.append(target.resource_id)
                started.set()
                await release.wait()
                raise AssertionError("must not finish")

        runtime.m6.binding.executor.reader = Holding()
        direct, _ = await message(
            runtime, plugin, "unknown", "读取B站字幕 BV1GJ411x7h7", private=True
        )
        ident = direct[0][1].split("任务 ")[1].split("，")[0]
        work = asyncio.create_task(runtime.run_execution_next())
        await started.wait()
        await plugin.terminate()
        assert work.cancelled()
        restored, plugin2, calls2, sent2, models2 = await make_runtime(
            tmp_path, monkeypatch
        )
        try:
            direct, _ = await message(
                restored, plugin2, "query-unknown", "查询任务 " + ident, private=True
            )
            assert "结果不明" in direct[0][1] and "不会自动重读" in direct[0][1]
            assert (
                not await restored.run_execution_next()
                and not calls2
                and not sent2
                and not models2
            )
        finally:
            await plugin2.terminate()

    asyncio.run(run())


def test_task_list_pagination_and_scope(tmp_path, monkeypatch):
    async def run():
        runtime, plugin, calls, sent, models = await make_runtime(tmp_path, monkeypatch)
        runtime.release_profile = runtime.release_profile.model_copy(
            update={"max_send_attempts": 100}
        )
        try:
            for i in range(11):
                direct, _ = await message(
                    runtime,
                    plugin,
                    "many" + str(i),
                    "读取B站字幕 BV1GJ411x7h7",
                    private=True,
                )
                assert "已受理" in direct[0][1]
                assert await runtime.run_execution_next()
            direct, _ = await message(
                runtime, plugin, "active-last", "读取B站字幕 BV1GJ411x7h7", private=True
            )
            active_id = direct[0][1].split("任务 ")[1].split("，")[0]
            direct, _ = await message(
                runtime, plugin, "page1", "我的任务", private=True
            )
            assert "我的任务 第2页" in direct[0][1] and active_id in direct[0][1]
            direct, _ = await message(
                runtime, plugin, "page2", "我的任务 第2页", private=True
            )
            assert "任务" in direct[0][1] and "没有你的任务" not in direct[0][1]
            assert len(calls) == 11 and not models
        finally:
            await plugin.terminate()

    asyncio.run(run())


def test_revoked_grant_blocks_query_result_and_pending_delivery(tmp_path, monkeypatch):
    async def run():
        runtime, plugin, calls, sent, models = await make_runtime(tmp_path, monkeypatch)
        try:
            direct, _ = await message(
                runtime,
                plugin,
                "revoke-create",
                "读取B站字幕 BV1GJ411x7h7",
                private=True,
            )
            ident = direct[0][1].split("任务 ")[1].split("，")[0]
            await runtime.run_execution_next()
            grant = runtime.m6.grant
            runtime.policy.revoke(
                command_id="test-revoke-m6", grant_id=grant["id"], expected_revision=1
            )
            direct, _ = await message(
                runtime, plugin, "revoke-query", "查询任务 " + ident, private=True
            )
            assert "离线字幕" not in direct[0][1]
            assert not sent
            result = await runtime.send_next()
            assert result is None or result["state"] != "submitted"
            assert not sent and not models
        finally:
            await plugin.terminate()

    asyncio.run(run())


def test_duplicate_input_and_m5_continue_while_reading(tmp_path, monkeypatch):
    async def run():
        runtime, plugin, calls, sent, models = await make_runtime(
            tmp_path, monkeypatch, m5_enabled=True
        )
        started, release = asyncio.Event(), asyncio.Event()

        class Holding:
            async def read(self, target):
                calls.append(target.resource_id)
                started.set()
                await release.wait()
                return VideoObservation(
                    bvid=target.resource_id,
                    cid=1,
                    title="示例",
                    sources=("video_metadata",),
                    text="示例",
                    text_digest="0" * 64,
                    truncated=False,
                    coverage="metadata_only",
                )

        runtime.m6.binding.executor.reader = Holding()
        try:
            direct, _ = await message(
                runtime, plugin, "same", "读取B站字幕 BV1GJ411x7h7", private=True
            )
            assert "已受理" in direct[0][1]
            await message(
                runtime, plugin, "same", "读取B站字幕 BV1GJ411x7h7", private=True
            )
            assert (
                runtime.repository.connection.execute(
                    "SELECT count(*) FROM yy_tasks"
                ).fetchone()[0]
                == 1
            )
            work = asyncio.create_task(runtime.run_execution_next())
            await started.wait()
            direct, _ = await message(
                runtime, plugin, "remind", "1分钟后提醒我喝水", private=True
            )
            assert "已安排" in direct[0][1]
            runtime.reminders.clock = lambda: runtime.clock() + 60001
            assert runtime.tick_reminders() == 1
            assert (await runtime.send_next())["state"] == "submitted"
            assert "提醒你" in sent[0][1][1]
            direct, _ = await message(
                runtime, plugin, "chat-while-read", "你好", private=True
            )
            assert direct and len(models) == 1
            release.set()
            assert await work
            assert len(calls) == 1
        finally:
            release.set()
            await plugin.terminate()

    asyncio.run(run())


def test_timeout_missing_config_stop_and_disallowed_group(tmp_path, monkeypatch):
    async def run():
        from test_m3x_qq_native import event

        runtime, plugin, calls, sent, models = await make_runtime(tmp_path, monkeypatch)

        class TimedOut:
            async def read(self, target):
                calls.append(target.resource_id)
                raise TimeoutError("fixture")

        runtime.m6.binding.executor.reader = TimedOut()
        try:
            runtime.m6.binding.available = lambda: False
            direct, _ = await message(
                runtime, plugin, "unavailable", "读取B站字幕 BV1GJ411x7h7", private=True
            )
            assert "没有执行" in direct[0][1]
            runtime.m6.binding.available = lambda: True
            stopped = event("stop", [], private=True, stopped=True)
            stopped.get_message_str = lambda: "读取B站字幕 BV1GJ411x7h7"
            await plugin.ingress_event(stopped)
            foreign = event("foreign", [], group="not-allowed")
            foreign.get_message_str = lambda: "读取B站字幕 BV1GJ411x7h7"
            await plugin.ingress_event(foreign)
            assert (
                runtime.repository.connection.execute(
                    "SELECT count(*) FROM yy_tasks"
                ).fetchone()[0]
                == 0
            )
            direct, _ = await message(
                runtime, plugin, "timeout", "读取B站字幕 BV1GJ411x7h7", private=True
            )
            assert "已受理" in direct[0][1]
            assert await runtime.run_execution_next()
            assert (await runtime.send_next())["state"] == "submitted"
            assert "未能完成" in sent[0][1][1]
            assert len(calls) == 1 and not models
            assert not await runtime.run_execution_next()
        finally:
            await plugin.terminate()

    asyncio.run(run())


def test_assembled_host_binding_with_fake_sdk_and_protected_config(
    tmp_path, monkeypatch
):
    import json
    import sys
    from types import SimpleNamespace

    async def run():
        runtime, binding, deletions, probe, _ = construct(
            tmp_path, monkeypatch, groups=("group-456",), m6_enabled=True
        )
        (tmp_path / "bilibili-config").write_text(
            json.dumps(
                {
                    "bilibili_cookie": {
                        "sessdata": "local-fixture",
                        "bili_jct": "local-fixture",
                    }
                }
            ),
            encoding="utf-8",
        )

        class Credential:
            def __init__(self, **kwargs):
                self.values = kwargs

        class Video:
            def __init__(self, bvid, credential):
                self.bvid = bvid

            async def get_info(self):
                return {"bvid": self.bvid, "cid": 7, "title": "宿主假视频"}

            async def get_subtitle(self, cid):
                assert cid == 7
                return {
                    "subtitles": [
                        {"lan": "zh-CN", "subtitle_url": "https://fixture.hdslb.com/a"}
                    ]
                }

        async def self_info(credential):
            return {"mid": 123, "isLogin": True}

        async def fetch(url, *, allow_redirects, max_bytes):
            assert allow_redirects is False and max_bytes == 1048576
            return {"body": [{"content": "宿主假字幕"}]}

        monkeypatch.setitem(
            sys.modules,
            "bilibili_api",
            SimpleNamespace(
                Credential=Credential,
                user=SimpleNamespace(get_self_info=self_info),
                video=SimpleNamespace(Video=Video),
            ),
        )
        runtime.m6.binding.reader.fetch_json = fetch
        await ready(runtime, binding, deletions)
        sends = []

        async def send(session, chain):
            sends.append((session, chain))
            return True

        binding.context.send_message = send
        runtime.transport.session_factory = lambda scope: (
            scope.conversation_type,
            scope.conversation_id,
        )
        runtime.transport.notice_chain_factory = lambda text, member: (member, text)
        plugin = plugin_class()(None, {"enabled": True})
        plugin.bind_runtime(
            runtime, binding, deletion_manifest=deletions, legacy_writer_probe=probe
        )
        models = fake_http(monkeypatch)
        try:
            direct, _ = await message(
                runtime, plugin, "sdk", "读取B站字幕 BV1GJ411x7h7", private=True
            )
            assert "已受理" in direct[0][1]
            assert await runtime.run_execution_next()
            assert (await runtime.send_next())["state"] == "submitted"
            assert "宿主假字幕" in sends[0][1][1] and not models
        finally:
            await plugin.terminate()

    asyncio.run(run())


@pytest.mark.parametrize("invalidate", ["delete", "revoke", "cancel"])
def test_queued_query_result_rechecks_task_source_and_authority(
    tmp_path, monkeypatch, invalidate
):
    from test_m3x_qq_native import drain, event

    async def run():
        runtime, plugin, calls, sent, models = await make_runtime(tmp_path, monkeypatch)
        try:
            direct, _ = await message(
                runtime,
                plugin,
                "queued-create",
                "读取B站字幕 BV1GJ411x7h7",
                private=True,
            )
            ident = direct[0][1].split("任务 ")[1].split("，")[0]
            await runtime.run_execution_next()
            replies = []
            query = event("queued-query", replies, private=True)
            query.get_message_str = lambda: "查询任务 " + ident
            await plugin.ingress_event(query)
            await drain(runtime)
            assert not replies and not sent
            row = runtime.repository.connection.execute(
                "SELECT source_evidence_id,scope FROM yy_user_task_requests"
            ).fetchone()
            speech = runtime.repository.connection.execute(
                "SELECT id,source_refs_json FROM yy_speeches WHERE purpose='direct' ORDER BY created_at DESC,rowid DESC LIMIT 1"
            ).fetchone()
            assert row[0] in speech[1]
            if invalidate == "delete":
                await runtime.evidence.tombstone(
                    command_id="delete-task-source",
                    evidence_id=row[0],
                    expected_revision=1,
                    scope=row[1],
                )
            elif invalidate == "revoke":
                runtime.policy.revoke(
                    command_id="revoke-task",
                    grant_id=runtime.m6.grant["id"],
                    expected_revision=1,
                )
            else:
                cancel = event("cancel-after-query", [], private=True)
                cancel.get_message_str = lambda: "取消任务 " + ident
                await plugin.ingress_event(cancel)
                await drain(runtime)
            for _ in range(3):
                await runtime.send_next()
            assert all("离线字幕" not in text for _, text in replies)
            assert all("离线字幕" not in payload[1] for _, payload in sent)
            assert len(calls) == 1 and not models
        finally:
            await plugin.terminate()

    asyncio.run(run())
