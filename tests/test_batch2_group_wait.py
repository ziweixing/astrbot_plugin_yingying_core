"""Offline contract tests for Batch 2: group batch observation and single wait."""

import asyncio
import json
from pathlib import Path

from PIL import Image
import pytest
from pydantic import ValidationError

from astrbot_plugin_yingying_core.activity_view import read_activity, read_turn_waterfall
from astrbot_plugin_yingying_core.m4 import (
    M4_INSTRUCTION,
    M4_REEVAL_INSTRUCTION,
    M4_WAIT_INSTRUCTION,
    Participation,
    WaitChoice,
    parse_decision,
)
from astrbot_plugin_yingying_core.memory_reset import reset as reset_memory
from astrbot_plugin_yingying_core.mvp0 import MVP0Profile
from astrbot_plugin_yingying_core.store import Repository, StoreError
from baseline_replay import (
    ReplayHarness,
    _inspect_entry_handler,
    load_fixture,
    make_official_event,
    make_onebot_event,
)
from test_m2_plugin_memory import profile as m2_profile
from test_settings_view import setup_view


def _wait_json(*, expected_kind="image", wait_seconds=30, topic_hint="报错截图"):
    return json.dumps(
        {
            "speak": False,
            "text": "",
            "wait": {
                "expected_kind": expected_kind,
                "wait_seconds": wait_seconds,
                "topic_hint": topic_hint,
            },
        },
        ensure_ascii=False,
    )


def _m4_json(*, speak=False, text=""):
    return json.dumps({"speak": speak, "text": text}, ensure_ascii=False)


def _db_table_snapshot(runtime):
    conn = runtime.repository.connection
    batches = [
        dict(row)
        for row in conn.execute(
            "SELECT * FROM yy_group_batches ORDER BY created_at ASC, id ASC"
        ).fetchall()
    ]
    waits = [
        dict(row)
        for row in conn.execute(
            "SELECT * FROM yy_group_waits ORDER BY created_at ASC, id ASC"
        ).fetchall()
    ]
    return batches, waits


def test_wait_choice_and_profile_validation(tmp_path):
    valid = parse_decision(_wait_json(expected_kind="image", wait_seconds=30, topic_hint="看图"))
    assert valid.speak is False
    assert valid.text == ""
    assert valid.wait == WaitChoice(expected_kind="image", wait_seconds=30, topic_hint="看图")

    with pytest.raises(StoreError, match="M4_INVALID_DECISION"):
        parse_decision(
            json.dumps(
                {
                    "speak": True,
                    "text": "我现在说一句",
                    "wait": {"expected_kind": "any", "wait_seconds": 15},
                },
                ensure_ascii=False,
            )
        )

    with pytest.raises(ValidationError, match="M4_WAIT_CANNOT_SPEAK"):
        Participation(
            speak=True,
            text="冲突",
            wait=WaitChoice(expected_kind="any", wait_seconds=15),
        )

    with pytest.raises(ValidationError, match="M4_WAIT_CANNOT_SHARE"):
        Participation(
            speak=False,
            text="",
            share_action="share",
            wait=WaitChoice(expected_kind="any", wait_seconds=15),
        )

    with pytest.raises(StoreError, match="M4_INVALID_DECISION"):
        parse_decision(
            json.dumps(
                {
                    "speak": False,
                    "text": "",
                    "wait": {"expected_kind": "video", "wait_seconds": 15},
                }
            )
        )

    with pytest.raises(StoreError, match="M4_INVALID_DECISION"):
        parse_decision(
            json.dumps(
                {
                    "speak": False,
                    "text": "",
                    "wait": {"expected_kind": "any", "wait_seconds": 3},
                }
            )
        )

    defaults = m2_profile(tmp_path, version="mvp0-plugin-qq-v1")
    assert defaults.m4_batch_enabled is False
    assert defaults.m4_wait_enabled is False
    assert defaults.m4_batch_window_ms == 1500
    assert defaults.m4_batch_max_messages == 12
    assert defaults.m4_wait_max_ms == 90000
    assert defaults.m4_background_pending_limit == 8

    with pytest.raises(ValidationError, match="M4_BATCH_REQUIRES_M4"):
        m2_profile(
            tmp_path,
            version="mvp0-plugin-qq-v1",
            m4_enabled=False,
            m4_batch_enabled=True,
        )

    with pytest.raises(ValidationError, match="M4_WAIT_REQUIRES_BATCH"):
        m2_profile(
            tmp_path,
            version="mvp0-plugin-qq-v1",
            qq_group_allowlist=("group-456",),
            m4_enabled=True,
            m4_groups=("group-456",),
            m4_batch_enabled=False,
            m4_wait_enabled=True,
        )

    with pytest.raises(ValidationError):
        m2_profile(
            tmp_path,
            version="mvp0-plugin-qq-v1",
            m4_batch_window_ms=100,
        )

    assert "wait" in M4_WAIT_INSTRUCTION
    assert "wait 必须为 null" in M4_REEVAL_INSTRUCTION
    assert "speak" in M4_INSTRUCTION


def test_migration_042_to_043_upgrade_and_settings_view_rollback(tmp_path):
    migrations_dir = (
        Path(__file__).resolve().parent.parent / "migrations"
    )
    all_sql = sorted(migrations_dir.glob("*.sql"))
    assert len(all_sql) == 70
    pre_043 = tmp_path / "pre_043"
    pre_043.mkdir()
    for sql_file in all_sql[:42]:
        (pre_043 / sql_file.name).write_text(sql_file.read_text(encoding="utf-8"), encoding="utf-8")

    db_path = tmp_path / "upgrade.db"
    repo = Repository(db_path)
    try:
        repo.migrate(now_ms=1000, directory=pre_043)
        tables_before = {
            r[0]
            for r in repo.connection.execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
            ).fetchall()
        }
        assert "yy_group_batches" not in tables_before
        assert "yy_group_waits" not in tables_before

        # Upgrade 042 -> 043
        repo.migrate(now_ms=2000, directory=migrations_dir)
        tables_after = {
            r[0]
            for r in repo.connection.execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
            ).fetchall()
        }
        assert {"yy_group_batches", "yy_group_waits"} <= tables_after
        assert repo.connection.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
        assert repo.connection.execute("PRAGMA foreign_key_check").fetchall() == []
    finally:
        repo.close()

    # Visual settings export, old-profile compatibility, saved-vs-loaded separation, cascade disable
    profile_path = tmp_path / "profile.json"
    base_profile = json.loads(
        m2_profile(
            tmp_path,
            version="mvp0-plugin-qq-v1",
            qq_group_allowlist=("group-456",),
        ).model_dump_json()
    )
    for k in (
        "m4_batch_enabled",
        "m4_wait_enabled",
        "m4_batch_window_ms",
        "m4_batch_max_messages",
        "m4_wait_max_ms",
        "m4_background_pending_limit",
    ):
        base_profile.pop(k, None)
    profile_path.write_text(json.dumps(base_profile), encoding="utf-8")

    core, load, save = setup_view(profile_path, enabled=True)
    snap = load()
    schema = snap["group_observation_schema"]
    assert set(schema) == {
        "m4_batch_enabled",
        "m4_wait_enabled",
        "m4_batch_window_ms",
        "m4_batch_max_messages",
        "m4_wait_max_ms",
        "m4_background_pending_limit",
    }
    assert schema["m4_batch_enabled"]["default"] is False
    assert schema["m4_batch_enabled"]["label"]
    assert schema["m4_wait_enabled"]["rollback"]
    status = snap["group_observation_status"]
    assert status["saved"]["batch_enabled"] is False
    assert status["saved"]["wait_enabled"] is False

    # Invalid dependency: m4_wait_enabled without m4_batch_enabled
    bad_dep = save(
        {
            "revision": snap["revision"],
            "m4_enabled": True,
            "m4_groups": ["group-456"],
            "m4_batch_enabled": False,
            "m4_wait_enabled": True,
        }
    )
    assert bad_dep["status"] == "error"
    assert "M4_WAIT_REQUIRES_BATCH" in bad_dep["message"]

    # Invalid range
    bad_range = save({"revision": snap["revision"], "m4_batch_window_ms": 100})
    assert bad_range["status"] == "error"
    assert "m4_batch_window_ms" in bad_range["fields"]

    # Valid save writes new config while active/loaded stays distinct before plugin reload
    ok = save(
        {
            "revision": snap["revision"],
            "m4_enabled": True,
            "m4_groups": ["group-456"],
            "m4_batch_enabled": True,
            "m4_wait_enabled": True,
            "m4_batch_window_ms": 1200,
        }
    )
    assert ok["status"] == "success"
    saved_status = ok["data"]["group_observation_status"]["saved"]
    assert saved_status["batch_enabled"] is True
    assert saved_status["wait_enabled"] is True
    assert saved_status["batch_window_ms"] == 1200

    # Disabling m4_enabled cascades disable onto m4_batch_enabled and m4_wait_enabled
    snap2 = load()
    cascaded = save({"revision": snap2["revision"], "m4_enabled": False})
    assert cascaded["status"] == "success"
    disk = json.loads(profile_path.read_text(encoding="utf-8"))
    assert disk["m4_enabled"] is False
    assert disk["m4_batch_enabled"] is False
    assert disk["m4_wait_enabled"] is False


def test_30_nondirected_burst_and_directed_priority_and_single_admission(tmp_path):
    async def scenario():
        fixture = load_fixture()
        harness = ReplayHarness(tmp_path / "burst", fixture)
        try:
            runtime, plugin = await harness.start(
                enable_napcat=True,
                napcat_m4_groups=("group-456",),
                unlimited=True,
                m4_batch_enabled=True,
                m4_wait_enabled=False,
                m4_batch_window_ms=1500,
                m4_batch_max_messages=35,
            )
            # Push expected order: directed reply runs FIRST before batch M4 decision
            harness.http.push_text("你好，我在的，直接问吧。")
            harness.http.push_text(_m4_json(speak=False, text=""))

            for idx in range(15):
                harness.clock.advance(20)
                await plugin.ingress_event(
                    make_onebot_event(
                        f"ob-burst-{idx}",
                        harness.event_sends,
                        client=harness.onebot_client,
                        text=f"群友闲聊第{idx}条",
                        actor=f"member-{idx % 4}",
                        sender_name=f"成员{idx % 4}",
                        directed=False,
                        clock=harness.clock,
                    )
                )

            # Directed Q&A inserted in the middle
            harness.clock.advance(20)
            await plugin.ingress_event(
                make_onebot_event(
                    "ob-direct-mid",
                    harness.event_sends,
                    client=harness.onebot_client,
                    text="@盈盈 现在能帮我看看吗？",
                    actor="member-vip",
                    sender_name="提问成员",
                    directed=True,
                    clock=harness.clock,
                )
            )

            for idx in range(15, 30):
                harness.clock.advance(20)
                await plugin.ingress_event(
                    make_onebot_event(
                        f"ob-burst-{idx}",
                        harness.event_sends,
                        client=harness.onebot_client,
                        text=f"群友后续闲聊第{idx}条",
                        actor=f"member-{idx % 4}",
                        sender_name=f"成员{idx % 4}",
                        directed=False,
                        clock=harness.clock,
                    )
                )

            await harness.drain()
            while await runtime.send_next():
                pass
            batches, waits = _db_table_snapshot(runtime)
            assert waits == []
            # Mid-burst directed Q&A runs FIRST (priority=10) while all 30 ordinary messages coalesce cleanly into 1 batch
            assert len(batches) == 1
            assert batches[0]["message_count"] == 30
            assert batches[0]["state"] == "silent"
            assert batches[0]["reason_code"] == "PROACTIVE_SILENT"
            assert len(harness.http.requests) == 2
            # Request 0 is the directed Q&A (priority=10 ran BEFORE batch priority=50)
            assert "现在能帮我看看吗" in json.dumps(
                harness.http.requests[0], ensure_ascii=False
            )
            assert len(harness.event_sends) == 1
            assert "你好，我在的" in harness.event_sends[0]["text"]

            coalesced = runtime.repository.connection.execute(
                "SELECT COUNT(*) FROM yy_jobs WHERE reason_code='BATCH_COALESCED'"
            ).fetchone()[0]
            assert coalesced >= 29

            # Calling run_next again does not re-admit any already-admitted batch
            while await runtime.run_next():
                pass
            assert len(_db_table_snapshot(runtime)[0]) == 1
            assert len(harness.http.requests) == 2
        finally:
            await harness.close()

    asyncio.run(scenario())


def test_30_messages_respect_default_max_batch_size(tmp_path):
    async def scenario():
        fixture = load_fixture()
        harness = ReplayHarness(tmp_path / "max12", fixture)
        try:
            runtime, plugin = await harness.start(
                enable_napcat=True,
                napcat_m4_groups=("group-456",),
                unlimited=True,
                m4_batch_enabled=True,
                m4_wait_enabled=False,
                m4_batch_window_ms=1500,
                m4_batch_max_messages=12,
            )
            for _ in range(3):
                harness.http.push_text(_m4_json(speak=False, text=""))

            for idx in range(30):
                harness.clock.advance(20)
                await plugin.ingress_event(
                    make_onebot_event(
                        f"ob-cap-{idx}",
                        harness.event_sends,
                        client=harness.onebot_client,
                        text=f"连续讨论第{idx}条内容",
                        actor=f"member-{idx % 3}",
                        sender_name=f"成员{idx % 3}",
                        directed=False,
                        clock=harness.clock,
                    )
                )
                while await runtime.run_next():
                    pass

            await harness.drain()
            batches, _ = _db_table_snapshot(runtime)
            assert len(batches) == 3
            assert [b["message_count"] for b in batches] == [12, 12, 6]
            assert len(harness.http.requests) == 3
        finally:
            await harness.close()

    asyncio.run(scenario())


@pytest.mark.parametrize("platform_mode", ["official", "onebot"])
def test_wait_material_arrival_and_cooldown_cross_platform(tmp_path, platform_mode):
    # Control clock step-by-step rather than fast-forwarding drain() past wait deadline
    async def stepped_scenario():
        fixture = load_fixture()
        harness = ReplayHarness(tmp_path / f"wait-step-{platform_mode}", fixture)
        harness.install_local_media_resolver({"image"})
        img_path = tmp_path / f"err-step-{platform_mode}.png"
        Image.new("RGB", (8, 8), (200, 40, 40)).save(img_path)
        PartImage = type("Image", (), {"file": str(img_path), "url": None})

        try:
            if platform_mode == "official":
                runtime, plugin = await harness.start(
                    m4_groups=("group-456",),
                    vision=True,
                    unlimited=False,
                    m4_batch_enabled=True,
                    m4_wait_enabled=True,
                    m4_batch_window_ms=600,
                )
            else:
                runtime, plugin = await harness.start(
                    enable_napcat=True,
                    napcat_m4_groups=("group-456",),
                    vision=True,
                    unlimited=False,
                    m4_batch_enabled=True,
                    m4_wait_enabled=True,
                    m4_batch_window_ms=600,
                )

            def make_ev(msg_id, *, text="", actor="actor-a", parts=None, directed=False):
                if platform_mode == "official":
                    return make_official_event(
                        msg_id,
                        harness.event_sends,
                        client=harness.official_client,
                        text=text,
                        group="group-456",
                        actor=actor,
                        directed=directed,
                        parts=parts,
                        clock=harness.clock,
                    )
                return make_onebot_event(
                    msg_id,
                    harness.event_sends,
                    client=harness.onebot_client,
                    text=text,
                    group="group-456",
                    actor=actor,
                    sender_name=actor,
                    directed=directed,
                    parts=parts,
                    clock=harness.clock,
                )

            # 1. Anchor batch -> WAIT_PENDING_MATERIAL (30s wait)
            harness.http.push_text(
                _wait_json(expected_kind="image", wait_seconds=30, topic_hint="报错截图")
            )
            await plugin.ingress_event(make_ev("anchor-1", text="等一下，我截张报错截图发过来", actor="actor-a"))
            harness.clock.advance(700)
            while await runtime.run_next():
                pass

            _, waits = _db_table_snapshot(runtime)
            assert len(waits) == 1
            assert waits[0]["state"] == "waiting"
            assert waits[0]["reason_code"] == "WAIT_PENDING_MATERIAL"
            assert len(harness.http.requests) == 1

            # 2. Unrelated chatter and filler are evaluated as ordinary messages.
            harness.clock.advance(1000)
            harness.http.push_text(_m4_json(speak=False, text=""))
            await plugin.ingress_event(make_ev("other-1", text="今天太阳不错", actor="actor-b"))
            await plugin.ingress_event(make_ev("filler-1", text="在传了", actor="actor-a"))
            harness.clock.advance(800)
            while await runtime.run_next():
                pass

            batches, waits = _db_table_snapshot(runtime)
            assert waits[0]["state"] == "waiting"
            assert waits[0]["reevaluated"] == 0
            assert len(harness.http.requests) == 2
            assert "今天太阳不错" in json.dumps(harness.http.requests[-1], ensure_ascii=False)
            assert "[等待复判上下文]" not in json.dumps(harness.http.requests[-1], ensure_ascii=False)
            assert any(b["state"] == "silent" for b in batches)

            # 3. Target actor sends matching image -> on-demand inspect_image + single wait re-eval
            harness.http.push_handler(_inspect_entry_handler(-1, call_id="wait-inspect-1"))
            harness.http.push_text("红色错误提示弹窗截图", model=harness.cfg["vision_model"])
            harness.http.push_text(_m4_json(speak=True, text="看到截图里的红框报错了，像是配置路径不对。"))
            harness.clock.advance(1000)
            await plugin.ingress_event(
                make_ev("img-msg-1", text="报错截图来了", actor="actor-a", parts=[PartImage()])
            )
            await harness.drain()
            while await runtime.send_next():
                pass

            _, waits = _db_table_snapshot(runtime)
            assert waits[0]["state"] == "completed_spoke"
            assert waits[0]["reason_code"] == "WAIT_REEVALUATED_SPOKE"
            assert waits[0]["reevaluated"] == 1
            assert waits[0]["trigger_evidence_id"] is not None

            wait = waits[0]
            origin, = read_turn_waterfall(runtime, job_id=wait["origin_job_id"])
            recheck, = read_turn_waterfall(runtime, job_id=wait["reeval_job_id"])
            arrivals = read_turn_waterfall(runtime, scope=wait["scope"])
            trigger = next(row for row in arrivals if row["stages"]["ingress"]["external_id"] == "img-msg-1")
            assert origin["stages"]["decision_and_model"]["decision"] == "wait"
            assert origin["stages"]["batch_sampling"]["wait_job_id"] == recheck["job_id"]
            assert trigger["outcome"] == "wait_merged"
            assert trigger["stages"]["batch_sampling"]["wait_job_id"] == recheck["job_id"]
            assert recheck["stages"]["ingress"]["entry_kind"] == "wait_recheck"
            assert recheck["stages"]["decision_and_model"]["decision"] == "speak"
            assert recheck["stages"]["delivery"]["receipts"]

            # Verify re-eval prompt explicitly includes [等待复判上下文] and arriving image context
            reeval_req = json.dumps(harness.http.requests[-1], ensure_ascii=False)
            assert "[等待复判上下文]" in reeval_req
            assert "触发原因：新补充材料已到达。" in reeval_req
            assert "红色错误提示弹窗截图" in reeval_req

            # Verify platform-appropriate proactive delivery on original anchor
            if platform_mode == "official":
                assert len(harness.context_sends) == 1
                assert "配置路径不对" in str(harness.context_sends[0]["chain"])
            else:
                assert len(harness.event_sends) == 1
                assert "配置路径不对" in harness.event_sends[0]["text"]
                assert "anchor-1" in json.dumps(harness.event_sends[0], ensure_ascii=False)

            # 4. Subsequent non-directed chatter is evaluated normally without social cooldown (model chooses silence)
            reqs_after_reply = len(harness.http.requests)
            harness.http.push_text(_m4_json(speak=False, text=""))
            harness.clock.advance(5000)
            await plugin.ingress_event(make_ev("after-chat", text="刚解决一个问题", actor="actor-c"))
            await harness.drain()
            batches, _ = _db_table_snapshot(runtime)
            assert any(
                b["state"] == "silent" and b["reason_code"] == "PROACTIVE_SILENT"
                for b in batches
            )
            assert len(harness.http.requests) == reqs_after_reply + 1
        finally:
            await harness.close()

    asyncio.run(stepped_scenario())


def test_wait_timeout_and_second_wait_denied(tmp_path):
    async def scenario():
        fixture = load_fixture()
        # Subcase A: normal timeout -> silence
        harness_a = ReplayHarness(tmp_path / "timeout-silent", fixture)
        try:
            runtime, plugin = await harness_a.start(
                m4_groups=("group-456",),
                unlimited=True,
                m4_batch_enabled=True,
                m4_wait_enabled=True,
                m4_batch_window_ms=500,
            )
            harness_a.http.push_text(
                _wait_json(expected_kind="link", wait_seconds=10, topic_hint="日志链接")
            )
            harness_a.http.push_text(_m4_json(speak=False, text=""))
            await plugin.ingress_event(
                make_official_event(
                    "off-t1",
                    harness_a.event_sends,
                    client=harness_a.official_client,
                    text="稍等我贴个日志链接",
                    group="group-456",
                    actor="user-a",
                    directed=False,
                    clock=harness_a.clock,
                )
            )
            await harness_a.drain()
            _, waits = _db_table_snapshot(runtime)
            assert len(waits) == 1
            assert waits[0]["state"] == "completed_silent"
            assert waits[0]["reason_code"] == "WAIT_TIMEOUT_SILENT"
            assert waits[0]["reevaluated"] == 1
            reeval_req = json.dumps(harness_a.http.requests[-1], ensure_ascii=False)
            assert "触发原因：等待已到期，未收到预期补充材料。" in reeval_req
            assert len(harness_a.context_sends) == 0
        finally:
            await harness_a.close()

        # Subcase B: adversarial model tries a second wait on re-evaluation -> denied & capped at 1
        harness_b = ReplayHarness(tmp_path / "second-wait", fixture)
        try:
            runtime, plugin = await harness_b.start(
                m4_groups=("group-456",),
                unlimited=True,
                m4_batch_enabled=True,
                m4_wait_enabled=True,
                m4_batch_window_ms=500,
            )
            harness_b.http.push_text(
                _wait_json(expected_kind="followup_text", wait_seconds=10, topic_hint="补充描述")
            )
            harness_b.http.push_text(
                _wait_json(expected_kind="any", wait_seconds=20, topic_hint="还想再等一次")
            )
            await plugin.ingress_event(
                make_official_event(
                    "off-t2",
                    harness_b.event_sends,
                    client=harness_b.official_client,
                    text="等我打字说明一下情况",
                    group="group-456",
                    actor="user-a",
                    directed=False,
                    clock=harness_b.clock,
                )
            )
            await harness_b.drain()
            _, waits = _db_table_snapshot(runtime)
            assert len(waits) == 1
            assert waits[0]["state"] == "completed_silent"
            assert waits[0]["reason_code"] == "WAIT_SECOND_WAIT_DENIED"
            assert waits[0]["reevaluated"] == 1
            assert len(harness_b.http.requests) == 2
        finally:
            await harness_b.close()

    asyncio.run(scenario())


def test_only_explicit_cancel_ends_wait_during_unrelated_chatter(tmp_path):
    async def scenario():
        fixture = load_fixture()
        # Case 1: explicit cancel phrase
        harness1 = ReplayHarness(tmp_path / "topic-cancel", fixture)
        try:
            runtime, plugin = await harness1.start(
                m4_groups=("group-456",),
                unlimited=True,
                m4_batch_enabled=True,
                m4_wait_enabled=True,
                m4_batch_window_ms=500,
            )
            harness1.http.push_text(
                _wait_json(expected_kind="image", wait_seconds=60, topic_hint="安装报错")
            )
            await plugin.ingress_event(
                make_official_event(
                    "tc-anchor",
                    harness1.event_sends,
                    client=harness1.official_client,
                    text="等我截个安装报错图",
                    group="group-456",
                    actor="user-a",
                    directed=False,
                    clock=harness1.clock,
                )
            )
            harness1.clock.advance(600)
            while await runtime.run_next():
                pass
            assert _db_table_snapshot(runtime)[1][0]["state"] == "waiting"

            harness1.http.push_text(_m4_json(speak=False, text=""))
            harness1.clock.advance(1000)
            await plugin.ingress_event(
                make_official_event(
                    "tc-cancel",
                    harness1.event_sends,
                    client=harness1.official_client,
                    text="算了不发了，已经自己搞定了",
                    group="group-456",
                    actor="user-a",
                    directed=False,
                    clock=harness1.clock,
                )
            )
            await harness1.drain()
            while await runtime.send_next():
                pass
            _, waits = _db_table_snapshot(runtime)
            assert len(waits) == 1
            assert waits[0]["state"] == "topic_changed"
            assert waits[0]["reason_code"] == "WAIT_TOPIC_CHANGED"
            assert waits[0]["reevaluated"] == 0
            assert len(harness1.context_sends) == 0
        finally:
            await harness1.close()

        # Case 2: four unrelated messages have their own batches; the wait remains open.
        harness2 = ReplayHarness(tmp_path / "topic-drift", fixture)
        try:
            runtime, plugin = await harness2.start(
                m4_groups=("group-456",),
                unlimited=True,
                m4_batch_enabled=True,
                m4_wait_enabled=True,
                m4_batch_window_ms=500,
            )
            harness2.http.push_text(
                _wait_json(expected_kind="image", wait_seconds=60, topic_hint="编译失败")
            )
            await plugin.ingress_event(
                make_official_event(
                    "td-anchor",
                    harness2.event_sends,
                    client=harness2.official_client,
                    text="等等，我传一张编译失败截图",
                    group="group-456",
                    actor="user-a",
                    directed=False,
                    clock=harness2.clock,
                )
            )
            harness2.clock.advance(600)
            while await runtime.run_next():
                pass

            for idx in range(4):
                harness2.http.push_text(_m4_json(speak=False, text=""))
                await plugin.ingress_event(
                    make_official_event(
                        f"td-chatter-{idx}",
                        harness2.event_sends,
                        client=harness2.official_client,
                        text=f"晚饭吃火锅还是烤肉第{idx}轮投票",
                        group="group-456",
                        actor=f"other-{idx}",
                        directed=False,
                        clock=harness2.clock,
                    )
                )
                harness2.clock.advance(500)
                while await runtime.run_next():
                    pass

            batches, waits = _db_table_snapshot(runtime)
            assert len(waits) == 1
            assert waits[0]["state"] == "waiting"
            assert waits[0]["reason_code"] == "WAIT_PENDING_MATERIAL"
            assert waits[0]["reevaluated"] == 0
            assert len(harness2.http.requests) == 5
            assert sum(batch["state"] == "silent" for batch in batches) == 4
        finally:
            await harness2.close()

    asyncio.run(scenario())


def test_wait_direct_interruption_same_vs_unrelated_topic(tmp_path):
    async def scenario():
        fixture = load_fixture()
        harness = ReplayHarness(tmp_path / "direct-interrupt", fixture)
        harness.install_local_media_resolver({"image"})
        img_path = tmp_path / "interrupt-img.png"
        Image.new("RGB", (6, 6), (20, 120, 220)).save(img_path)
        PartImage = type("Image", (), {"file": str(img_path), "url": None})

        try:
            runtime, plugin = await harness.start(
                m4_groups=("group-456",),
                vision=True,
                unlimited=True,
                m4_batch_enabled=True,
                m4_wait_enabled=True,
                m4_batch_window_ms=500,
            )
            # 1. Start wait for actor-a (topic_hint="报错截图")
            harness.http.push_text(
                _wait_json(expected_kind="image", wait_seconds=45, topic_hint="报错截图")
            )
            await plugin.ingress_event(
                make_official_event(
                    "di-anchor",
                    harness.event_sends,
                    client=harness.official_client,
                    text="等我发一张报错截图",
                    group="group-456",
                    actor="actor-a",
                    directed=False,
                    clock=harness.clock,
                )
            )
            harness.clock.advance(600)
            while await runtime.run_next():
                pass
            assert _db_table_snapshot(runtime)[1][0]["state"] == "waiting"

            # 2. Unrelated member asks an unrelated @bot question -> Q&A completes, wait stays active!
            harness.http.push_text("明天晴天，记得带水杯。")
            harness.clock.advance(500)
            await plugin.ingress_event(
                make_official_event(
                    "di-unrelated-q",
                    harness.event_sends,
                    client=harness.official_client,
                    text="@盈盈 明天什么天气适合出门散步吗",
                    group="group-456",
                    actor="actor-c",
                    directed=True,
                    clock=harness.clock,
                )
            )
            # Only advance slightly so wait deadline (45s) has NOT expired
            harness.clock.advance(500)
            while await runtime.run_next():
                pass
            while await runtime.send_next():
                pass
            assert len(harness.event_sends) == 1
            assert "明天晴天" in harness.event_sends[0]["text"]
            assert _db_table_snapshot(runtime)[1][0]["state"] == "waiting"

            # 3. actor-a directly @bot with same-topic image -> consumes wait cleanly (only 1 reply!)
            harness.http.push_handler(_inspect_entry_handler(-1, call_id="direct-inspect-1"))
            harness.http.push_text("报错弹窗", model=harness.cfg["vision_model"])
            harness.http.push_text("直接帮你看了图，把路径改对就行。")
            At = type("At", (), {"qq": "qq_official"})
            PlainDirect = type("Plain", (), {"text": "@盈盈 我把报错截图发过来啦，快看"})
            harness.clock.advance(1000)
            await plugin.ingress_event(
                make_official_event(
                    "di-same-direct",
                    harness.event_sends,
                    client=harness.official_client,
                    text="@盈盈 我把报错截图发过来啦，快看",
                    group="group-456",
                    actor="actor-a",
                    directed=True,
                    parts=[At(), PlainDirect(), PartImage()],
                    clock=harness.clock,
                )
            )
            await harness.drain()
            while await runtime.send_next():
                pass

            waits = _db_table_snapshot(runtime)[1]
            assert len(waits) == 1
            assert waits[0]["state"] == "consumed_direct"
            assert waits[0]["reason_code"] == "WAIT_CONSUMED_BY_DIRECT"
            assert waits[0]["reevaluated"] == 0
            # Only 2 event_sends total (unrelated direct + consumed direct), zero duplicate proactive push!
            assert len(harness.event_sends) == 2
            assert len(harness.context_sends) == 0
        finally:
            await harness.close()

    asyncio.run(scenario())


def test_wait_restart_recovery_official_vs_onebot_passive_window(tmp_path):
    async def scenario():
        fixture = load_fixture()

        # Official group survives restart because context.send_message can push after reopen
        off_dir = tmp_path / "restart-official"
        h1 = ReplayHarness(off_dir, fixture)
        try:
            r1, p1 = await h1.start(
                m4_groups=("group-456",),
                unlimited=True,
                m4_batch_enabled=True,
                m4_wait_enabled=True,
                m4_batch_window_ms=500,
            )
            h1.http.push_text(
                _wait_json(expected_kind="followup_text", wait_seconds=20, topic_hint="补充信息")
            )
            await p1.ingress_event(
                make_official_event(
                    "rs-off-1",
                    h1.event_sends,
                    client=h1.official_client,
                    text="等我补两句情况",
                    group="group-456",
                    actor="user-a",
                    directed=False,
                    clock=h1.clock,
                )
            )
            h1.clock.advance(600)
            while await r1.run_next():
                pass
            saved_ms = h1.clock.now_ms()
            assert _db_table_snapshot(r1)[1][0]["state"] == "waiting"
        finally:
            await h1.close()

        h2 = ReplayHarness(off_dir, fixture)
        try:
            delta = saved_ms - h2.clock.now_ms()
            if delta > 0:
                h2.clock.advance(delta + 500)
            r2, _ = await h2.start(
                m4_groups=("group-456",),
                unlimited=True,
                m4_batch_enabled=True,
                m4_wait_enabled=True,
                m4_batch_window_ms=500,
            )
            h2.http.push_text(_m4_json(speak=True, text="官方群重启后超时复判成功完成一次。"))
            await h2.drain()
            while await r2.send_next():
                pass
            waits = _db_table_snapshot(r2)[1]
            assert len(waits) == 1
            assert waits[0]["state"] == "completed_spoke"
            assert waits[0]["reason_code"] == "WAIT_TIMEOUT_SPOKE"
            assert waits[0]["reevaluated"] == 1
            assert len(h2.context_sends) == 1
        finally:
            await h2.close()

        # OneBot group loses passive event channel on restart -> PASSIVE_WINDOW_EXPIRED, 0 model calls
        ob_dir = tmp_path / "restart-onebot"
        o1 = ReplayHarness(ob_dir, fixture)
        try:
            r1, p1 = await o1.start(
                enable_napcat=True,
                napcat_m4_groups=("group-456",),
                unlimited=True,
                m4_batch_enabled=True,
                m4_wait_enabled=True,
                m4_batch_window_ms=500,
            )
            o1.http.push_text(
                _wait_json(expected_kind="followup_text", wait_seconds=20, topic_hint="补充信息")
            )
            await p1.ingress_event(
                make_onebot_event(
                    "rs-ob-1",
                    o1.event_sends,
                    client=o1.onebot_client,
                    text="等我补两句情况",
                    group="group-456",
                    actor="member-a",
                    sender_name="成员甲",
                    directed=False,
                    clock=o1.clock,
                )
            )
            o1.clock.advance(600)
            while await r1.run_next():
                pass
            ob_saved_ms = o1.clock.now_ms()
            assert _db_table_snapshot(r1)[1][0]["state"] == "waiting"
        finally:
            await o1.close()

        o2 = ReplayHarness(ob_dir, fixture)
        try:
            delta = ob_saved_ms - o2.clock.now_ms()
            if delta > 0:
                o2.clock.advance(delta + 500)
            r2, _ = await o2.start(
                enable_napcat=True,
                napcat_m4_groups=("group-456",),
                unlimited=True,
                m4_batch_enabled=True,
                m4_wait_enabled=True,
                m4_batch_window_ms=500,
            )
            await o2.drain()
            waits = _db_table_snapshot(r2)[1]
            assert len(waits) == 1
            assert waits[0]["state"] == "window_expired"
            assert waits[0]["reason_code"] == "PASSIVE_WINDOW_EXPIRED"
            assert len(o2.http.requests) == 0
            assert len(o2.event_sends) == 0
            assert len(o2.context_sends) == 0
        finally:
            await o2.close()

    asyncio.run(scenario())


def test_wait_anchor_deletion_and_duplicate_idempotency_and_rollback(tmp_path):
    async def scenario():
        fixture = load_fixture()
        harness = ReplayHarness(tmp_path / "del-dup", fixture)
        try:
            runtime, plugin = await harness.start(
                m4_groups=("group-456",),
                unlimited=True,
                m4_batch_enabled=True,
                m4_wait_enabled=True,
                m4_batch_window_ms=500,
            )
            harness.http.push_text(
                _wait_json(expected_kind="image", wait_seconds=30, topic_hint="删证测试")
            )
            anchor_ev = make_official_event(
                "dup-anchor-1",
                harness.event_sends,
                client=harness.official_client,
                text="等我发删证测试截图",
                group="group-456",
                actor="user-a",
                directed=False,
                clock=harness.clock,
            )
            await plugin.ingress_event(anchor_ev)
            # Duplicate identical external_id ingress is deduplicated
            await plugin.ingress_event(
                make_official_event(
                    "dup-anchor-1",
                    harness.event_sends,
                    client=harness.official_client,
                    text="等我发删证测试截图",
                    group="group-456",
                    actor="user-a",
                    directed=False,
                    clock=harness.clock,
                )
            )
            harness.clock.advance(600)
            while await runtime.run_next():
                pass
            batches, waits = _db_table_snapshot(runtime)
            assert len(batches) == 1
            assert len(waits) == 1
            assert waits[0]["state"] == "waiting"

            # Tombstone the anchor evidence -> invalidates wait immediately, 0 extra model calls
            ev_row = runtime.repository.connection.execute(
                "SELECT id, revision, scope FROM yy_evidence WHERE id=?",
                (waits[0]["anchor_evidence_id"],),
            ).fetchone()
            await runtime.evidence.tombstone(
                command_id="del-anchor-1",
                evidence_id=ev_row["id"],
                scope=ev_row["scope"],
                expected_revision=ev_row["revision"],
            )
            await harness.drain()
            waits_after = _db_table_snapshot(runtime)[1]
            assert waits_after[0]["state"] == "source_invalidated"
            assert waits_after[0]["reason_code"] == "SOURCE_DELETED"
            assert waits_after[0]["reevaluated"] == 0
            assert len(harness.http.requests) == 1
            assert len(harness.context_sends) == 0
        finally:
            await harness.close()

        # Disabling m4_wait_enabled or m4_batch_enabled rolls back cleanly
        rb_dir = tmp_path / "rollback"
        h1 = ReplayHarness(rb_dir, fixture)
        try:
            r1, p1 = await h1.start(
                m4_groups=("group-456",),
                unlimited=True,
                m4_batch_enabled=True,
                m4_wait_enabled=True,
                m4_batch_window_ms=500,
            )
            h1.http.push_text(
                _wait_json(expected_kind="image", wait_seconds=40, topic_hint="关闭开关测试")
            )
            await p1.ingress_event(
                make_official_event(
                    "rb-1",
                    h1.event_sends,
                    client=h1.official_client,
                    text="等我发关闭开关测试图",
                    group="group-456",
                    actor="user-a",
                    directed=False,
                    clock=h1.clock,
                )
            )
            h1.clock.advance(600)
            while await r1.run_next():
                pass
            saved_ms = h1.clock.now_ms()
            assert _db_table_snapshot(r1)[1][0]["state"] == "waiting"
        finally:
            await h1.close()

        h2 = ReplayHarness(rb_dir, fixture)
        try:
            delta = saved_ms - h2.clock.now_ms()
            if delta > 0:
                h2.clock.advance(delta + 200)
            r2, p2 = await h2.start(
                m4_groups=("group-456",),
                unlimited=True,
                m4_batch_enabled=False,
                m4_wait_enabled=False,
            )
            await h2.drain()
            waits = _db_table_snapshot(r2)[1]
            assert waits[0]["state"] == "cancelled"
            assert waits[0]["reason_code"] in {"WAIT_DISABLED", "BATCH_DISABLED"}

            # Original 250ms debounce M4 path works normally after rollback
            h2.http.push_text(_m4_json(speak=True, text="关闭批看后退回原路径回复成功。"))
            await p2.ingress_event(
                make_official_event(
                    "rb-after-off",
                    h2.event_sends,
                    client=h2.official_client,
                    text="测试退回原有逻辑",
                    group="group-456",
                    actor="user-b",
                    directed=False,
                    clock=h2.clock,
                )
            )
            await h2.drain()
            while await r2.send_next():
                pass
            batches_after, waits_after = _db_table_snapshot(r2)
            assert len(waits_after) == 1
            assert waits_after[0]["state"] == "cancelled"
            assert len(batches_after) == 1
            assert len(h2.context_sends) == 1
        finally:
            await h2.close()

    asyncio.run(scenario())


def test_cross_scope_isolation_load_shedding_and_activity_read_only_summary(tmp_path):
    async def scenario():
        fixture = load_fixture()
        harness = ReplayHarness(tmp_path / "isolation", fixture)
        try:
            runtime, plugin = await harness.start(
                enable_napcat=True,
                m4_groups=("group-456", "group-789"),
                napcat_m4_groups=("group-456",),
                unlimited=True,
                m4_batch_enabled=True,
                m4_wait_enabled=True,
                m4_batch_window_ms=500,
                m4_background_pending_limit=2,
            )
            # 1. Start wait in group-456 (occupies slot 1)
            harness.http.push_text(
                _wait_json(expected_kind="image", wait_seconds=45, topic_hint="456群截图")
            )
            await plugin.ingress_event(
                make_official_event(
                    "iso-456",
                    harness.event_sends,
                    client=harness.official_client,
                    text="等我发456群截图",
                    group="group-456",
                    actor="user-a",
                    directed=False,
                    clock=harness.clock,
                )
            )
            harness.clock.advance(600)
            while await runtime.run_next():
                pass
            assert len(_db_table_snapshot(runtime)[1]) == 1

            # 2. Independent group-789 is NOT blocked by group-456 wait -> creates second wait (slot 2)
            harness.http.push_text(
                _wait_json(expected_kind="link", wait_seconds=45, topic_hint="789群链接")
            )
            await plugin.ingress_event(
                make_official_event(
                    "iso-789",
                    harness.event_sends,
                    client=harness.official_client,
                    text="等我发789群链接",
                    group="group-789",
                    actor="user-b",
                    directed=False,
                    clock=harness.clock,
                )
            )
            harness.clock.advance(600)
            while await runtime.run_next():
                pass
            assert len(_db_table_snapshot(runtime)[1]) == 2

            # 3. With 2 active waits hitting m4_background_pending_limit=2, third scope (napcat/group-456) sheds load!
            await plugin.ingress_event(
                make_onebot_event(
                    "iso-999",
                    harness.event_sends,
                    client=harness.onebot_client,
                    text="第三个作用域消息照常入账但不新开观测作业",
                    group="group-456",
                    actor="user-c",
                    sender_name="成员丙",
                    directed=False,
                    clock=harness.clock,
                )
            )
            batches, waits = _db_table_snapshot(runtime)
            assert len(waits) == 2
            skipped_load = [b for b in batches if b["reason_code"] == "BATCH_SKIPPED_LOAD"]
            assert len(skipped_load) == 1 and skipped_load[0]["state"] == "skipped"
            # Evidence for group-999 was still archived intact
            ev_999 = runtime.repository.connection.execute(
                "SELECT COUNT(*) FROM yy_evidence WHERE external_id='iso-999' AND status='active'"
            ).fetchone()[0]
            assert ev_999 == 1

            # 4. read_activity exports read-only group_observation without side effects
            before_audit = runtime.repository.connection.execute(
                "SELECT COUNT(*) FROM yy_audit"
            ).fetchone()[0]
            activity = read_activity(runtime)
            after_audit = runtime.repository.connection.execute(
                "SELECT COUNT(*) FROM yy_audit"
            ).fetchone()[0]
            assert before_audit == after_audit

            obs = activity["group_observation"]
            assert obs["batch_enabled"] is True
            assert obs["wait_enabled"] is True
            assert obs["active_waits"] == 2
            assert set(obs["reason_counts"]) == {
                "coalesced",
                "skipped",
                "silent",
                "waiting",
                "reevaluated",
                "source_invalidated",
                "preempted",
                "rate_limited",
            }
            assert obs["reason_counts"]["waiting"] == 2
            assert obs["reason_counts"]["skipped"] >= 1

            # Clean memory reset also invalidates active waits safely
            max_seq = runtime.repository.connection.execute(
                "SELECT COALESCE(MAX(ingest_seq), 0) FROM yy_evidence"
            ).fetchone()[0]
            reset_memory(
                runtime.repository,
                command_id="reset-iso",
                cutoff_seq=max_seq,
                now=harness.clock.now_ms(),
            )
            waits_after_reset = _db_table_snapshot(runtime)[1]
            assert all(
                w["state"] == "cancelled" and w["reason_code"] == "MEMORY_RESET"
                for w in waits_after_reset
            )
        finally:
            await harness.close()

    asyncio.run(scenario())


def test_wait_duplicate_material_trigger_runs_reeval_at_most_once(tmp_path):
    async def scenario():
        fixture = load_fixture()
        harness = ReplayHarness(tmp_path / "dup-trig", fixture)
        harness.install_local_media_resolver({"image"})
        img1 = tmp_path / "d1.png"
        img2 = tmp_path / "d2.png"
        Image.new("RGB", (6, 6), (255, 0, 0)).save(img1)
        Image.new("RGB", (6, 6), (0, 255, 0)).save(img2)
        PartImg1 = type("Image", (), {"file": str(img1), "url": None})
        PartImg2 = type("Image", (), {"file": str(img2), "url": None})

        try:
            runtime, plugin = await harness.start(
                m4_groups=("group-456",),
                vision=True,
                unlimited=True,
                m4_batch_enabled=True,
                m4_wait_enabled=True,
                m4_batch_window_ms=500,
            )
            harness.http.push_text(
                _wait_json(expected_kind="image", wait_seconds=30, topic_hint="多张截图")
            )
            await plugin.ingress_event(
                make_official_event(
                    "dt-anchor",
                    harness.event_sends,
                    client=harness.official_client,
                    text="等我发两张图",
                    group="group-456",
                    actor="user-a",
                    directed=False,
                    clock=harness.clock,
                )
            )
            harness.clock.advance(600)
            while await runtime.run_next():
                pass

            # Two back-to-back matching images arrive from user-a before re-eval finishes
            harness.http.push_handler(_inspect_entry_handler(0, call_id="dup-trig-inspect"))
            harness.http.push_text("第一张红图", model=harness.cfg["vision_model"])
            harness.http.push_text(_m4_json(speak=True, text="看到第一张图了。"))
            harness.http.push_text(_m4_json(speak=False, text=""))
            harness.clock.advance(200)
            await plugin.ingress_event(
                make_official_event(
                    "dt-img-1",
                    harness.event_sends,
                    client=harness.official_client,
                    text="",
                    group="group-456",
                    actor="user-a",
                    directed=False,
                    parts=[PartImg1()],
                    clock=harness.clock,
                )
            )
            harness.clock.advance(100)
            await plugin.ingress_event(
                make_official_event(
                    "dt-img-2",
                    harness.event_sends,
                    client=harness.official_client,
                    text="",
                    group="group-456",
                    actor="user-a",
                    directed=False,
                    parts=[PartImg2()],
                    clock=harness.clock,
                )
            )
            await harness.drain()
            while await runtime.send_next():
                pass

            waits = _db_table_snapshot(runtime)[1]
            assert len(waits) == 1
            assert waits[0]["reevaluated"] == 1
            assert waits[0]["state"] == "completed_spoke"
            assert len(harness.context_sends) == 1
            assert len(harness.http.requests) == 5
            non_vision_requests = [
                req
                for req in harness.http.requests
                if req.get("model") != harness.cfg["vision_model"]
            ]
            assert len(non_vision_requests) == 4
            assert "[等待复判上下文]" not in json.dumps(non_vision_requests[-1], ensure_ascii=False)
        finally:
            await harness.close()

    asyncio.run(scenario())
