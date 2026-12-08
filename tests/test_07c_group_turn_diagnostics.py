"""Replay group ingress through the normal plugin and read the resulting diagnostic ledger."""

import asyncio
import json

import pytest

from astrbot_plugin_yingying_core.activity_view import read_turn_waterfall
from astrbot_plugin_yingying_core.delivery import Receipt
from baseline_replay import ReplayHarness, load_fixture, make_onebot_event


@pytest.mark.parametrize(
    ("receipt_kind", "expected_outcome"),
    [("submitted", "submitted"), ("confirmed", "confirmed"),
     ("unknown", "uncertain"), ("not_applied", "not_applied")],
)
def test_group_batch_routes_and_delivery_receipts(tmp_path, receipt_kind, expected_outcome):
    async def scenario():
        harness = ReplayHarness(tmp_path / "group-diagnostics", load_fixture())
        options = {
            "enable_napcat": True,
            "napcat_m4_groups": ("group-456",),
            "unlimited": True,
            "m4_batch_enabled": True,
            "m4_wait_enabled": False,
            "m4_batch_window_ms": 1500,
        }
        try:
            runtime, plugin = await harness.start(**options)

            async def ingest(message_id, text, *, directed=False):
                await plugin.ingress_event(
                    make_onebot_event(
                        message_id, harness.event_sends, client=harness.onebot_client,
                        text=text, actor="member-a", directed=directed, clock=harness.clock,
                    )
                )
                harness.clock.advance(100)

            harness.http.push_text("在呢。")
            harness.http.push_text(json.dumps({"speak": True, "text": "那家店的汤底我也喜欢。"}))
            await ingest("batch-first", "今天去了新开的拉面馆")
            await ingest("direct-at", "@盈盈 在吗？", directed=True)
            await ingest("batch-last", "那家店的汤底特别浓")
            harness.clock.advance(1600)
            assert await runtime.run_next(kinds=("ingress",))
            assert await runtime.send_next()
            assert await runtime.run_next(kinds=("proactive",))

            rows = read_turn_waterfall(runtime, limit=10)
            rows_by_message = {row["stages"]["ingress"]["external_id"]: row for row in rows}
            merged = rows_by_message["batch-first"]
            anchor = rows_by_message["batch-last"]
            directed = rows_by_message["direct-at"]
            assert directed["stages"]["ingress"]["entry_kind"] == "direct_at"
            assert directed["stages"]["batch_sampling"]["batch_id"] is None
            assert merged["outcome"] == "batch_merged"
            assert merged["stages"]["decision_and_model"]["decision"] is None
            assert merged["stages"]["delivery"] is None
            merged_batch = merged["stages"]["batch_sampling"]
            anchor_batch = anchor["stages"]["batch_sampling"]
            assert merged_batch["member_role"] == "merged"
            assert merged_batch["batch_id"] == anchor_batch["batch_id"]
            assert merged_batch["batch_job_id"] == anchor["job_id"]
            assert anchor_batch["member_role"] == "anchor"
            assert anchor_batch["message_count"] == 2
            assert [item["external_id"] for item in anchor_batch["members"]] == ["batch-first", "batch-last"]
            assert anchor["stages"]["decision_and_model"]["decision"] == "speak"
            assert anchor["stages"]["decision_and_model"]["queue_ms"] >= 1500

            claim = runtime.delivery.claim("onebot", scope=anchor["scope"])
            assert claim is not None
            platform_message_id = "42007" if receipt_kind in {"submitted", "confirmed"} else None
            await runtime.delivery.record_receipt(Receipt(
                command_id="mock-platform-result", attempt_id=claim["attempt_id"], scope=anchor["scope"],
                kind=receipt_kind, occurred_at=runtime.clock(), platform_message_id=platform_message_id,
            ))
            result, = read_turn_waterfall(runtime, job_id=anchor["job_id"])
            assert result["outcome"] == expected_outcome
            delivery = result["stages"]["delivery"]
            assert delivery["receipts"] == [{
                "kind": receipt_kind, "at": runtime.clock(), "attempt_id": claim["attempt_id"],
                "segment_no": 0, "platform_message_id": platform_message_id,
            }]
            assert (delivery["first_send_latency_ms"] is None) == (receipt_kind == "not_applied")
            assert "特别浓" not in json.dumps(result, ensure_ascii=False)
            assert "汤底我也喜欢" not in json.dumps(result, ensure_ascii=False)

            harness.http.push_text(json.dumps({"speak": False, "text": ""}))
            await ingest("silent-input", "车站换了新的指示牌")
            harness.clock.advance(1600)
            assert await runtime.run_next(kinds=("proactive",))
            silent = read_turn_waterfall(runtime, scope=anchor["scope"], limit=1)[0]
            assert silent["stages"]["ingress"]["external_id"] == "silent-input"
            assert silent["outcome"] == "proactive_silent"
            assert silent["stages"]["decision_and_model"]["decision"] == "silent"
            assert silent["stages"]["delivery"] is None
            assert len(harness.event_sends) == 1
        finally:
            await harness.close()

    asyncio.run(scenario())


def test_group_reply_keeps_provenance_past_former_48_reference_limit(tmp_path):
    async def scenario():
        harness = ReplayHarness(tmp_path / "long-provenance", load_fixture())
        try:
            runtime, plugin = await harness.start(
                enable_napcat=True, napcat_m4_groups=("group-456",),
                unlimited=True, m4_batch_enabled=True,
            )

            async def ingest(message_id, text, *, directed=False, parts=None):
                await plugin.ingress_event(make_onebot_event(
                    message_id, harness.event_sends, client=harness.onebot_client,
                    text=text, directed=directed, parts=parts, clock=harness.clock,
                ))
                harness.clock.advance(100)

            await ingest("quoted-message", "这是一条更早被引用的消息")
            for index in range(45):
                await ingest(f"earlier-{index}", f"先前聊天记录 {index}")
            harness.http.push_text("知道了。")
            await ingest("previous-turn", "@盈盈 先记录这一轮", directed=True)
            assert await runtime.run_next(kinds=("ingress",))
            assert await runtime.send_next()

            # Recreate the dependency footprint of a historical reply that used many sources.
            with runtime.repository.transaction() as conn:
                historical_refs = [dict(row) for row in conn.execute(
                    "SELECT id,revision FROM yy_evidence WHERE kind='message' "
                    "AND (external_id LIKE 'earlier-%' OR external_id='previous-turn')"
                )]
                assert len(historical_refs) == 46
                conn.execute("UPDATE yy_speeches SET source_refs_json=?", (json.dumps(historical_refs),))

            for index in range(5):
                await ingest(f"recent-{index}", f"新到的群聊消息 {index}")
            harness.http.push_text("可以接着说。")
            question = "现在能接着聊吗？"
            plain = type("Plain", (), {"text": question})()
            mention = type("At", (), {"qq": "bot-2"})()
            quote = type("Reply", (), {"id": "quoted-message", "sender_id": "member-a"})()
            await ingest("new-at", question, directed=True, parts=[quote, mention, plain])
            conn = runtime.repository.connection
            while await runtime.run_next(kinds=("ingress",)):
                pass
            row = conn.execute(
                "SELECT j.state, j.reason_code, r.request_json FROM yy_jobs j "
                "JOIN yy_evidence e ON e.id=j.payload_ref "
                "LEFT JOIN yy_run_requests r ON r.job_id=j.id "
                "WHERE j.kind='ingress' AND e.external_id='new-at'"
            ).fetchone()
            assert row is not None
            assert row["state"] == "completed", row["reason_code"]
            assert row["request_json"] is not None
            request = json.loads(row["request_json"])
            refs = request["packet"]["evidence_refs"]
            assert len(refs) > 48
            reference_ids = {ref["id"] for ref in refs}
            assert {ref["id"] for ref in historical_refs} <= reference_ids
            quote_id, = conn.execute(
                "SELECT id FROM yy_evidence WHERE kind='message' AND external_id='quoted-message'"
            ).fetchone()
            assert quote_id in reference_ids
            assert "这是一条更早被引用的消息" in request["packet"]["messages"][-1]["content"]
            assert await runtime.send_next()
            assert [item["text"] for item in harness.event_sends] == ["知道了。", "可以接着说。"]
        finally:
            await harness.close()

    asyncio.run(scenario())
