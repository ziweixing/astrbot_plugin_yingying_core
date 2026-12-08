"""Benchmark Gate 2: Group short-window batching token savings & zero missed @-directed turns."""

from __future__ import annotations

import asyncio
import json
import sys
from pathlib import Path

TESTS_DIR = Path(__file__).resolve().parents[1]
if str(TESTS_DIR) not in sys.path:
    sys.path.insert(0, str(TESTS_DIR))

from baseline_replay import ReplayHarness, load_fixture, make_onebot_event


def run_group_scheduling_benchmark(tmp_path: Path) -> dict:
    """Simulate a 20-message group flood interleaved with 4 directed @ pings under short-window batching."""

    async def scenario() -> dict:
        fixture = load_fixture()
        harness = ReplayHarness(tmp_path / "bench_sched", fixture)
        try:
            runtime, plugin = await harness.start(
                enable_napcat=True,
                napcat_groups=("group-456", "group-bench"),
                napcat_m4_groups=("group-bench",),
                unlimited=True,
                m4_batch_enabled=True,
                m4_wait_enabled=False,
                m4_batch_window_ms=1500,
                m4_batch_max_messages=25,
            )
            scope = "napcat/bot-2/group/group-bench"
            conn = runtime.repository.connection

            ambient_total = 20
            direct_total = 4
            for d_idx in range(direct_total):
                harness.http.push_text(f"收到第{d_idx + 1}条@提问。")
            harness.http.push_text(json.dumps({"speak": False, "text": ""}, ensure_ascii=False))

            for idx in range(ambient_total):
                harness.clock.advance(20)
                await plugin.ingress_event(
                    make_onebot_event(
                        f"bench-amb-{idx}",
                        harness.event_sends,
                        client=harness.onebot_client,
                        group="group-bench",
                        text=f"群友刷屏消息{idx}",
                        actor=f"u-{idx % 4}",
                        sender_name=f"成员{idx % 4}",
                        directed=False,
                        clock=harness.clock,
                    )
                )
                if (idx + 1) % 5 == 0:
                    harness.clock.advance(20)
                    await plugin.ingress_event(
                        make_onebot_event(
                            f"bench-dir-{idx}",
                            harness.event_sends,
                            client=harness.onebot_client,
                            group="group-bench",
                            text="@盈盈 在吗，看一下这个问题",
                            actor="u-vip",
                            sender_name="提问者",
                            directed=True,
                            clock=harness.clock,
                        )
                    )

            await harness.drain()
            while await runtime.send_next():
                pass

            batch_rows = conn.execute(
                "SELECT COUNT(*) FROM yy_group_batches WHERE scope=?",
                (scope,),
            ).fetchone()[0]
            coalesced_count = conn.execute(
                "SELECT COUNT(*) FROM yy_jobs WHERE scope=? AND kind='proactive' AND state='cancelled' AND reason_code='BATCH_COALESCED'",
                (scope,),
            ).fetchone()[0]
            direct_answered = len(harness.event_sends)
            direct_at_miss_count = direct_total - direct_answered
            reduction_ratio = round(coalesced_count / ambient_total, 4)
            return {
                "benchmark": "group_scheduling",
                "ambient_total": ambient_total,
                "ambient_admitted": int(batch_rows),
                "ambient_skipped": int(coalesced_count),
                "proactive_call_reduction_ratio": reduction_ratio,
                "direct_total": direct_total,
                "direct_answered": direct_answered,
                "direct_at_miss_count": direct_at_miss_count,
                "passed": (
                    reduction_ratio >= 0.4
                    and direct_at_miss_count == 0
                    and batch_rows >= 1
                ),
            }
        finally:
            await harness.close()

    return asyncio.run(scenario())
