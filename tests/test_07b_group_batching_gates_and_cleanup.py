"""Tests for 07 Batch B: multi-turn group continuity, short-batching without preemption, technical breakers, and sampling cleanup."""

from __future__ import annotations

import asyncio
import json
from pathlib import Path

from astrbot_plugin_yingying_core.delivery import Receipt
from astrbot_plugin_yingying_core.mvp0 import MVP0Profile
from astrbot_plugin_yingying_core.settings_view import (
    CONFIG_PRESETS,
    HOT_CONFIG_FIELDS,
    W5_OPTIMIZATION_FIELDS,
)
from baseline_replay import (
    ReplayHarness,
    load_fixture,
    make_official_event,
    make_onebot_event,
)
from test_m2_plugin_memory import profile as make_m2_profile
from test_settings_view import setup_view


def _m4_json(*, speak: bool = False, text: str = "") -> str:
    return json.dumps({"speak": speak, "text": text}, ensure_ascii=False)


def test_consecutive_multi_turn_group_chat_without_social_throttles(tmp_path: Path):
    """3 consecutive same-topic turns (same or different speakers) execute with 0 social cooldown/cap blocks."""

    async def scenario():
        fixture = load_fixture()
        harness = ReplayHarness(tmp_path / "multi-turn", fixture)
        try:
            runtime, plugin = await harness.start(
                m4_groups=("group-456",),
                unlimited=True,
                m4_batch_enabled=True,
                m4_wait_enabled=False,
                m4_batch_window_ms=1500,
                m4_batch_max_messages=12,
            )
            runtime.release_profile = runtime.release_profile.model_copy(
                update={"proactive_circuit_breaker_enabled": True}
            )
            runtime.delivery.set_proactive_breaker_enabled(True)

            # 3 proactive speaks within ~2 minutes (even consecutively across/same speakers)
            for idx, (actor, text, reply) in enumerate(
                [
                    ("alice", "周末想去露营，有人知道郊区哪家营地不踩雷吗？", "东边山谷那家营地草坪挺平整的。"),
                    ("bob", "那个营地晚上能生火煮茶吗？", "可以带卡式炉，明火区要提前问管理员。"),
                    ("alice", "顺便带什么小零食比较合适？", "带点坚果和热红茶包就很舒服啦。"),
                ],
                start=1,
            ):
                harness.http.push_text(_m4_json(speak=True, text=reply))
                await plugin.ingress_event(
                    make_official_event(
                        f"turn-{idx}",
                        harness.event_sends,
                        client=harness.official_client,
                        text=text,
                        actor=actor,
                        directed=False,
                        clock=harness.clock,
                    )
                )
                harness.clock.advance(2000)
                await harness.drain()
                while await runtime.send_next():
                    pass
                harness.clock.advance(20_000)

            assert len(harness.context_sends) == 3
            assert [s["chain"] for s in harness.context_sends] == [
                "东边山谷那家营地草坪挺平整的。",
                "可以带卡式炉，明火区要提前问管理员。",
                "带点坚果和热红茶包就很舒服啦。",
            ]
            rate_limited = runtime.repository.connection.execute(
                "SELECT COUNT(*) FROM yy_group_batches WHERE state='rate_limited'"
            ).fetchone()[0]
            assert rate_limited == 0
        finally:
            await harness.close()

    asyncio.run(scenario())


def test_flood_short_batching_and_in_flight_non_loss(tmp_path: Path):
    """Flood collapses into 1 batch, while new messages arriving mid-flight form the next pending batch."""

    async def scenario():
        fixture = load_fixture()
        harness = ReplayHarness(tmp_path / "flood-inflight", fixture)
        try:
            runtime, plugin = await harness.start(
                enable_napcat=True,
                napcat_m4_groups=("group-456",),
                unlimited=True,
                m4_batch_enabled=True,
                m4_wait_enabled=False,
                m4_batch_window_ms=1500,
                m4_batch_max_messages=25,
            )
            # 1. Burst of 20 ordinary messages -> coalesced into 1 batch evaluation
            harness.http.push_text(_m4_json(speak=False))
            for idx in range(1, 21):
                harness.clock.advance(20)
                await plugin.ingress_event(
                    make_onebot_event(
                        f"burst-{idx}",
                        harness.event_sends,
                        client=harness.onebot_client,
                        text=f"刷屏闲聊{idx}",
                        actor=f"u-{idx % 4}",
                        sender_name=f"群友{idx % 4}",
                        directed=False,
                        clock=harness.clock,
                    )
                )
            await harness.drain()
            assert len(harness.http.requests) == 1
            batch_rows = runtime.repository.connection.execute(
                "SELECT message_count, state, reason_code FROM yy_group_batches ORDER BY created_at"
            ).fetchall()
            assert len(batch_rows) == 1
            assert batch_rows[0]["message_count"] == 20
            assert batch_rows[0]["state"] == "silent"

            # 2. Hold an admitted proactive turn in-flight while new ordinary messages arrive
            entered = asyncio.Event()
            release = asyncio.Event()
            original_runner = runtime.runner

            async def paused_runner(request, gateway, *, admission_check=None):
                entered.set()
                await release.wait()
                return await original_runner(request, gateway, admission_check=admission_check)

            runtime.runner = paused_runner
            harness.http.push_text(_m4_json(speak=True, text="周末活动可以一起商量。"))

            await plugin.ingress_event(
                make_onebot_event(
                    "inflight-1",
                    harness.event_sends,
                    client=harness.onebot_client,
                    text="先讨论一下周末活动吧",
                    actor="u-1",
                    sender_name="群友1",
                    directed=False,
                    clock=harness.clock,
                )
            )
            harness.clock.advance(2000)
            task = asyncio.create_task(runtime.run_next())
            await entered.wait()

            # Arrivals during model execution form the next batch.
            harness.clock.advance(100)
            await plugin.ingress_event(
                make_onebot_event(
                    "after-1",
                    harness.event_sends,
                    client=harness.onebot_client,
                    text="补充一条活动时间备选",
                    actor="u-2",
                    sender_name="群友2",
                    directed=False,
                    clock=harness.clock,
                )
            )
            states_midflight = runtime.repository.connection.execute(
                "SELECT state FROM yy_group_batches ORDER BY created_at"
            ).fetchall()
            assert [r["state"] for r in states_midflight] == ["silent", "admitted", "pending"]

            release.set()
            assert await task
            runtime.runner = original_runner
            harness.http.push_text(_m4_json(speak=True, text="周日下午两点我记下了。"))

            harness.clock.advance(100)
            await plugin.ingress_event(
                make_onebot_event(
                    "after-2",
                    harness.event_sends,
                    client=harness.onebot_client,
                    text="周日下午两点大家方便吗？",
                    actor="u-3",
                    sender_name="群友3",
                    directed=False,
                    clock=harness.clock,
                )
            )
            await harness.drain()
            while await runtime.send_next():
                pass
            assert [s["text"] for s in harness.event_sends] == [
                "周末活动可以一起商量。", "周日下午两点我记下了。"
            ]
            assert len(harness.http.requests) == 3
            first, second = [json.dumps(req, ensure_ascii=False) for req in harness.http.requests[1:]]
            assert "补充一条活动时间备选" not in first
            assert second.index("补充一条活动时间备选") < second.index("周日下午两点大家方便吗？")
            final_batches = runtime.repository.connection.execute(
                "SELECT message_count, state FROM yy_group_batches ORDER BY created_at"
            ).fetchall()
            assert len(final_batches) == 3
            assert final_batches[1]["state"] == "spoke"
            assert final_batches[2]["message_count"] == 2
            assert final_batches[2]["state"] == "spoke"
        finally:
            await harness.close()

    asyncio.run(scenario())


def test_mixed_direct_and_ordinary_batch_preserves_both_without_preemption(tmp_path: Path):
    """Directed @盈盈 runs first without wiping pending ordinary messages; neither turns into double replies."""

    async def scenario():
        fixture = load_fixture()
        harness = ReplayHarness(tmp_path / "mixed-batch", fixture)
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
            # Queue 1: Direct reply (runs FIRST at priority 10)
            harness.http.push_text("我在呢，马上看看。")
            # Queue 2: Ordinary batch (preserved and evaluated AFTER direct at priority 50)
            harness.http.push_text(_m4_json(speak=True, text="大家说的那家店我也去过。"))

            await plugin.ingress_event(
                make_onebot_event(
                    "ord-1",
                    harness.event_sends,
                    client=harness.onebot_client,
                    text="今天那家新开的拉面馆怎么样",
                    actor="member-a",
                    sender_name="成员A",
                    directed=False,
                    clock=harness.clock,
                )
            )
            harness.clock.advance(200)
            await plugin.ingress_event(
                make_onebot_event(
                    "ord-2",
                    harness.event_sends,
                    client=harness.onebot_client,
                    text="听说汤底挺浓的",
                    actor="member-b",
                    sender_name="成员B",
                    directed=False,
                    clock=harness.clock,
                )
            )
            harness.clock.advance(200)
            await plugin.ingress_event(
                make_onebot_event(
                    "dir-1",
                    harness.event_sends,
                    client=harness.onebot_client,
                    text="@盈盈 在不在？",
                    actor="member-c",
                    sender_name="成员C",
                    directed=True,
                    clock=harness.clock,
                )
            )

            # Before running: ordinary batch must remain pending (NOT cancelled as DIRECT_INPUT_SUPERSEDED)
            preempted = runtime.repository.connection.execute(
                "SELECT COUNT(*) FROM yy_group_batches WHERE reason_code='DIRECT_INPUT_SUPERSEDED'"
            ).fetchone()[0]
            assert preempted == 0
            harness.clock.advance(1600)
            assert await runtime.run_next(kinds=("proactive",))
            assert not harness.http.requests
            assert await runtime.run_next(kinds=("ingress",))
            assert len(harness.http.requests) == 1

            await harness.drain()
            while await runtime.send_next():
                pass

            assert len(harness.http.requests) == 2
            assert "@盈盈 在不在？" in json.dumps(harness.http.requests[0], ensure_ascii=False)
            assert [s["text"] for s in harness.event_sends] == [
                "我在呢，马上看看。",
                "大家说的那家店我也去过。",
            ]
            batches = runtime.repository.connection.execute(
                "SELECT message_count, state, reason_code FROM yy_group_batches ORDER BY created_at"
            ).fetchall()
            assert len(batches) == 1
            assert batches[0]["message_count"] == 2
            assert batches[0]["state"] == "spoke"
            assert batches[0]["reason_code"] == "PROACTIVE_SPOKE"
        finally:
            await harness.close()

    asyncio.run(scenario())


def test_legacy_sampling_profile_compatibility_and_cleanup(tmp_path: Path):
    """Legacy group_view_sampling_enabled / group_view_frequency_pct are stripped on load and save."""
    assert "group_view_sampling_enabled" not in W5_OPTIMIZATION_FIELDS
    assert "group_view_frequency_pct" not in W5_OPTIMIZATION_FIELDS
    assert "group_view_sampling_enabled" not in HOT_CONFIG_FIELDS
    assert "group_view_frequency_pct" not in HOT_CONFIG_FIELDS
    for preset in CONFIG_PRESETS.values():
        assert "group_view_sampling_enabled" not in preset["values"]
        assert "group_view_frequency_pct" not in preset["values"]

    prof_obj = make_m2_profile(
        tmp_path,
        version="mvp0-plugin-qq-v1",
        owned_scope="official/app-123/group/group-456",
        isolation="existing_instance",
        qq_group_allowlist=("group-456",),
        m4_enabled=True,
        m4_groups=("group-456",),
    )
    legacy_doc = {
        **prof_obj.model_dump(mode="json"),
        "group_view_sampling_enabled": True,
        "group_view_frequency_pct": 40,
    }
    loaded_json = MVP0Profile.model_validate_json(json.dumps(legacy_doc, ensure_ascii=False))
    loaded_dict = MVP0Profile.model_validate(
        {
            **prof_obj.model_dump(mode="python"),
            "group_view_sampling_enabled": True,
            "group_view_frequency_pct": 40,
        }
    )
    for loaded in (loaded_json, loaded_dict):
        assert not hasattr(loaded, "group_view_sampling_enabled")
        assert not hasattr(loaded, "group_view_frequency_pct")

    profile_path = tmp_path / "legacy_profile.json"
    profile_path.write_text(json.dumps(legacy_doc, ensure_ascii=False), encoding="utf-8")
    _, load_fn, save_fn = setup_view(profile_path, enabled=True)
    snap = load_fn()
    assert "group_view_sampling_enabled" not in snap["w5_optimization_schema"]
    assert "group_view_frequency_pct" not in snap["w5_optimization_schema"]
    assert "group_view_sampling_enabled" not in snap["w5_optimization_status"]["saved"]
    assert "group_view_frequency_pct" not in snap["w5_optimization_status"]["saved"]

    res = save_fn(
        {
            "revision": snap["revision"],
            "expression_fast_path_enabled": True,
        }
    )
    assert res["status"] == "success"
    rewritten = json.loads(profile_path.read_text(encoding="utf-8"))
    assert "group_view_sampling_enabled" not in rewritten
    assert "group_view_frequency_pct" not in rewritten
    assert rewritten["expression_fast_path_enabled"] is True


def test_technical_circuit_breaker_revocation_and_uncertain_restart(tmp_path: Path):
    """Retained technical circuit breaker, scope revocation, and uncertain proactive non-replay still hold."""

    async def scenario():
        fixture = load_fixture()
        workdir = tmp_path / "guards"
        h1 = ReplayHarness(workdir, fixture)
        try:
            runtime, plugin = await h1.start(
                m4_groups=("group-456",),
                unlimited=True,
                m4_batch_enabled=True,
                m4_wait_enabled=False,
                m4_batch_window_ms=1500,
            )
            scope = "official/app-123/group/group-456"
            # 1. Uncertain proactive delivery does NOT replay across restart
            h1.http.push_text(_m4_json(speak=True, text="先提一句方案"))
            await plugin.ingress_event(
                make_official_event(
                    "g-uncertain",
                    h1.event_sends,
                    client=h1.official_client,
                    text="大家怎么选技术栈",
                    actor="user-a",
                    directed=False,
                    clock=h1.clock,
                )
            )
            h1.clock.advance(2000)
            await h1.drain()
            claim = runtime.delivery.claim("official", scope=scope)
            assert claim is not None
            await runtime.delivery.record_receipt(
                Receipt(
                    command_id="rcpt-uncertain",
                    attempt_id=claim["attempt_id"],
                    scope=scope,
                    kind="unknown",
                    occurred_at=runtime.clock(),
                )
            )
            saved_ms = h1.clock.now_ms()
        finally:
            await h1.close()

        h2 = ReplayHarness(workdir, fixture)
        try:
            delta = saved_ms - h2.clock.now_ms()
            if delta > 0:
                h2.clock.advance(delta + 200)
            runtime, plugin = await h2.start(
                m4_groups=("group-456",),
                unlimited=True,
                m4_batch_enabled=True,
                m4_wait_enabled=False,
                m4_batch_window_ms=1500,
            )
            runtime.release_profile = runtime.release_profile.model_copy(
                update={"proactive_circuit_breaker_enabled": True}
            )
            runtime.delivery.set_proactive_breaker_enabled(True)
            assert await runtime.send_next() is None
            await h2.drain()
            assert len(h2.http.requests) == 0
            assert await runtime.send_next() is None
            speech_rows = runtime.repository.connection.execute(
                "SELECT state FROM yy_speeches WHERE scope=?", (scope,)
            ).fetchall()
            assert [r["state"] for r in speech_rows] == ["uncertain"]

            # 2. Proactive circuit breaker opens after 3 rejections -> blocks proactive, allows direct
            for _ in range(3):
                h2.clock.advance(1000)
                runtime.delivery.record_proactive_outcome(
                    scope,
                    succeeded=False,
                    reason="PROACTIVE_REJECTED",
                )
            assert runtime.delivery.attention.reason(scope, "proactive") == "PROACTIVE_CIRCUIT_OPEN"
            assert runtime.delivery.attention.reason(scope, "direct") is None

            reqs_before = len(h2.http.requests)
            await plugin.ingress_event(
                make_official_event(
                    "g-blocked-by-breaker",
                    h2.event_sends,
                    client=h2.official_client,
                    text="还有人在吗",
                    actor="user-b",
                    directed=False,
                    clock=h2.clock,
                )
            )
            h2.clock.advance(2000)
            await h2.drain()
            assert len(h2.http.requests) == reqs_before
            latest_batch = runtime.repository.connection.execute(
                "SELECT state, reason_code FROM yy_group_batches ORDER BY created_at DESC LIMIT 1"
            ).fetchone()
            assert latest_batch["state"] == "rate_limited"
            assert latest_batch["reason_code"] == "PROACTIVE_CIRCUIT_OPEN"

            # Direct reply is NOT blocked by proactive breaker
            h2.http.push_text("在的，怎么了？")
            await plugin.ingress_event(
                make_official_event(
                    "g-direct-allowed",
                    h2.event_sends,
                    client=h2.official_client,
                    text="@盈盈 在吗",
                    actor="user-b",
                    directed=True,
                    clock=h2.clock,
                )
            )
            await h2.drain()
            while await runtime.send_next():
                pass
            assert any("在的，怎么了？" in s["text"] for s in h2.event_sends)

            # 3. Group authorization revocation blocks subsequent proactive evaluation
            runtime.release_profile = runtime.release_profile.model_copy(
                update={"m4_groups": ()}
            )
            reqs_before_revoke = len(h2.http.requests)
            await plugin.ingress_event(
                make_official_event(
                    "g-after-revoke",
                    h2.event_sends,
                    client=h2.official_client,
                    text="撤销群权限后的闲聊",
                    actor="user-c",
                    directed=False,
                    clock=h2.clock,
                )
            )
            h2.clock.advance(2000)
            await h2.drain()
            assert len(h2.http.requests) == reqs_before_revoke
        finally:
            await h2.close()

    asyncio.run(scenario())
