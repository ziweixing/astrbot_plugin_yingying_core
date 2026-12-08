"""Event-backed mood and revisable views through normal consolidation."""

import asyncio
import json

from astrbot_plugin_yingying_core.context import Context, ContextRequest
from test_maintenance_runtime import seed
from test_runtime_integration import ACTOR, SCOPE
from test_runtime_integration import configured as configured
from test_model_invocation import invocation as invocation


def extraction(source, quote, *, mood=None, view=None):
    reflections = []
    for category, text in [("mood", mood), ("view", view)]:
        if text:
            reflections.append(
                {
                    "category": category,
                    "topic": "雁门关",
                    "text": text,
                    "support": [{"evidence_id": source, "quote": quote}],
                }
            )
    return json.dumps(
        {
            "claims": [],
            "episodes": [],
            "desire_candidates": [],
            "reflections": reflections,
        },
        ensure_ascii=False,
    )


def test_experience_changes_context_decays_and_view_is_corrected(configured):
    async def run():
        runtime = configured.create(maintenance_limit=10000)
        await runtime.start(deletion_manifest=(), legacy_writers_stopped=True)

        def packet(clock):
            req = ContextRequest(
                purpose="chat",
                scope=SCOPE,
                actor=ACTOR,
                topic="雁门关",
                input_cap=None,
                persona_version="test",
                system_prompt=runtime.persona_text,
                state_revision=0,
                current_message={"role": "user", "content": "雁门关怎么样？"},
            )
            return Context(runtime.repository, lambda: clock).build(
                req, include_memory=False, include_cards=True
            )

        now = runtime.clock()
        assert "有些振奋" not in json.dumps(packet(now).messages, ensure_ascii=False)
        first = await seed(
            runtime, "first-experience", text="记住：雁门关的故事让我振奋"
        )
        configured.provider.completion_class.completion_text = extraction(
            first,
            "雁门关的故事让我振奋",
            mood="听到雁门关的故事，有些振奋",
            view="我原本觉得雁门关的故事只有战争",
        )
        assert runtime.schedule_maintenance() and await runtime.run_maintenance_next()
        assert "trusted fixture persona" in json.dumps(
            configured.provider.requests[-1], ensure_ascii=False
        )
        after = packet(now)
        assert "有些振奋" in json.dumps(after.messages, ensure_ascii=False)
        assert first in [ref.id for ref in after.evidence_refs]
        assert after.messages[0]["content"] == "trusted fixture persona"
        configured.provider.completion_class.completion_text = "这个故事让我有些振奋。"
        await runtime.accept(
            scope=SCOPE,
            actor=ACTOR,
            external_id="next-chat",
            text="雁门关怎么样？",
            directed=True,
        )
        assert await runtime.run_next()
        assert "有些振奋" in json.dumps(
            configured.provider.requests[-1], ensure_ascii=False
        )
        assert (
            runtime.repository.connection.execute(
                "SELECT text FROM yy_speech_segments"
            ).fetchone()[0]
            == "这个故事让我有些振奋。"
        )
        middle = json.dumps(packet(now + 4 * 3600000).messages, ensure_ascii=False)
        assert "有余韵" in middle and "有些振奋" in middle
        faded = json.dumps(packet(now + 7 * 3600000).messages, ensure_ascii=False)
        assert "有些振奋" not in faded and "只有战争" in faded
        assert not runtime.repository.connection.execute(
            "SELECT 1 FROM yy_projections WHERE kind='diary'"
        ).fetchone()
        assert not runtime.repository.connection.execute(
            "SELECT 1 FROM yy_claims"
        ).fetchone()
        second = await seed(
            runtime, "second-experience", text="记住：雁门关也有商贸往来"
        )
        configured.provider.completion_class.completion_text = extraction(
            second,
            "雁门关也有商贸往来",
            view="新资料让我修正看法：雁门关也有商贸往来，还想知道更多",
        )
        assert runtime.schedule_maintenance() and await runtime.run_maintenance_next()
        assert "只有战争" in json.dumps(
            configured.provider.requests[-1], ensure_ascii=False
        )
        changed = packet(now)
        rendered = json.dumps(changed.messages, ensure_ascii=False)
        assert "修正看法" in rendered and "只有战争" not in rendered
        assert {first, second} <= {ref.id for ref in changed.evidence_refs}
        assert not runtime.repository.connection.execute(
            "SELECT 1 FROM yy_claims"
        ).fetchone()
        await runtime.evidence.tombstone(
            command_id="delete-reflection-root",
            scope=SCOPE,
            evidence_id=first,
            expected_revision=1,
        )
        assert "修正看法" not in json.dumps(packet(now).messages, ensure_ascii=False)
        await runtime.close()

    asyncio.run(run())


def test_no_experience_no_reflection_and_bad_source_does_not_become_fact(configured):
    async def run():
        runtime = configured.create(maintenance_limit=10000)
        await runtime.start(deletion_manifest=(), legacy_writers_stopped=True)
        assert runtime.schedule_maintenance() is None
        assert not runtime.repository.connection.execute(
            "SELECT 1 FROM yy_projections WHERE kind='diary'"
        ).fetchone()
        source = await seed(runtime, "bad-source", text="记住：这里是一段普通材料")
        configured.provider.completion_class.completion_text = extraction(
            source, "不存在的原话", view="未经支持的看法"
        )
        assert runtime.schedule_maintenance() and await runtime.run_maintenance_next()
        assert not runtime.repository.connection.execute(
            "SELECT 1 FROM yy_reflection_details"
        ).fetchone()
        assert not runtime.repository.connection.execute(
            "SELECT 1 FROM yy_claims"
        ).fetchone()
        await runtime.close()

    asyncio.run(run())


def test_deleted_previous_view_cannot_be_reused_by_inflight_reflection(configured):
    from types import SimpleNamespace
    import pytest
    from astrbot_plugin_yingying_core.store import StoreError

    async def run():
        runtime = configured.create(maintenance_limit=10000)
        await runtime.start(deletion_manifest=(), legacy_writers_stopped=True)
        first = await seed(runtime, "prior-root", text="记住：雁门关有战争故事")
        configured.provider.completion_class.completion_text = extraction(
            first, "雁门关有战争故事", view="我原本只知道战争故事"
        )
        assert runtime.schedule_maintenance() and await runtime.run_maintenance_next()
        second = await seed(runtime, "new-root", text="记住：雁门关还有商贸往来")
        window = runtime.consolidation.next_window()
        prepared = runtime.consolidation.prepare(
            window,
            payloads=runtime.payloads,
            command_id="racing-reflection",
            root_task="racing-reflection",
            provider_id=runtime.provider_id,
            model=runtime.model,
            deadline=runtime.clock() + 60000,
            persona_text=runtime.persona_text,
        )
        assert prepared.reflection_versions

        class Gateway:
            async def invoke(self, request):
                await runtime.evidence.tombstone(
                    command_id="delete-before-reflection",
                    scope=SCOPE,
                    evidence_id=first,
                    expected_revision=1,
                )
                return SimpleNamespace(
                    tool_calls=(),
                    content=extraction(
                        second, "雁门关还有商贸往来", view="修正后的看法"
                    ),
                )

        with pytest.raises(StoreError, match="STALE_CONTEXT"):
            await runtime.consolidation.run_prepared(
                prepared, gateway=Gateway(), payloads=runtime.payloads
            )
        assert not runtime.repository.connection.execute(
            "SELECT 1 FROM yy_projections WHERE status='active' AND text='修正后的看法'"
        ).fetchone()
        await runtime.close()

    asyncio.run(run())


def test_cross_account_state_correction_and_deletion(configured):
    from astrbot_plugin_yingying_core.contracts import Actor

    async def run():
        runtime = configured.create(maintenance_limit=10000)
        await runtime.start(deletion_manifest=(), legacy_writers_stopped=True)
        first = await seed(runtime, "global-a", text="记住：雁门关有战争故事")
        configured.provider.completion_class.completion_text = extraction(
            first,
            "雁门关有战争故事",
            mood="听到故事，有些振奋",
            view="我以为雁门关只有战争",
        )
        assert runtime.schedule_maintenance() and await runtime.run_maintenance_next()
        scope_b = "other/bot2/group/B"
        actor_b = Actor(
            platform_instance="other", account_id="different-user", kind="member"
        )
        req = ContextRequest(
            purpose="chat",
            scope=scope_b,
            actor=actor_b,
            topic="雁门关",
            input_cap=None,
            persona_version="test",
            system_prompt=runtime.persona_text,
            state_revision=0,
            current_message={"role": "user", "content": "雁门关怎么样？"},
        )
        packet = runtime.context.build(req, include_memory=False, include_cards=True)
        assert "有些振奋" in json.dumps(packet.messages, ensure_ascii=False)
        assert "只有战争" in json.dumps(packet.messages, ensure_ascii=False)
        assert (
            first in {ref.id for ref in packet.evidence_refs} and packet.reflection_refs
        )
        configured.provider.completion_class.completion_text = (
            "我想到一些以前读过的故事。"
        )
        await runtime.accept(
            scope=scope_b,
            actor=actor_b,
            external_id="global-b-chat",
            text="雁门关怎么样？",
            directed=True,
        )
        assert await runtime.run_next()
        assert (
            runtime.repository.connection.execute(
                "SELECT count(*) FROM yy_speech_reflections"
            ).fetchone()[0]
            == 2
        )
        assert (await runtime.send_next())["state"] == "confirmed"
        second = await runtime.accept(
            scope=scope_b,
            actor=actor_b,
            external_id="global-b-correction",
            text="记住：雁门关还有商贸往来",
            directed=False,
        )
        configured.provider.completion_class.completion_text = extraction(
            second["evidence_id"],
            "雁门关还有商贸往来",
            view="我修正了看法：雁门关还有商贸往来",
        )
        assert runtime.schedule_maintenance() and await runtime.run_maintenance_next()
        assert "只有战争" in json.dumps(
            configured.provider.requests[-1], ensure_ascii=False
        )
        for scope, actor in [(SCOPE, ACTOR), (scope_b, actor_b)]:
            query = req.model_copy(update={"scope": scope, "actor": actor})
            result = runtime.context.build(
                query, include_memory=False, include_cards=True
            )
            data = json.dumps(result.messages, ensure_ascii=False)
            assert "修正了看法" in data and "只有战争" not in data
            assert {first, second["evidence_id"]} <= {
                ref.id for ref in result.evidence_refs
            }
        historical_request = req.model_copy(
            update={
                "history": (
                    {"role": "user", "content": "之前怎么想"},
                    {"role": "assistant", "content": "当时我以为只有战争"},
                ),
                "history_evidence_refs": packet.evidence_refs,
                "history_reflection_refs": packet.reflection_refs,
            }
        )
        historical = runtime.context.build(
            historical_request, include_memory=False, include_cards=True
        )
        assert "当时我以为只有战争" in json.dumps(
            historical.messages, ensure_ascii=False
        )
        assert historical.history_reflection_refs
        await runtime.evidence.tombstone(
            command_id="delete-global-root",
            scope=SCOPE,
            evidence_id=first,
            expected_revision=1,
        )
        assert "修正了看法" not in json.dumps(
            runtime.context.build(
                req, include_memory=False, include_cards=True
            ).messages,
            ensure_ascii=False,
        )
        assert (
            runtime.repository.connection.execute(
                "SELECT text FROM yy_speech_segments"
            ).fetchone()[0]
            == ""
        )
        assert (
            runtime.repository.connection.execute(
                "SELECT count(*) FROM yy_model_calls WHERE result_redacted=1"
            ).fetchone()[0]
            >= 1
        )
        await runtime.close()

    asyncio.run(run())


def test_cross_scope_deletion_stops_queued_speech(configured):
    from astrbot_plugin_yingying_core.contracts import Actor

    async def run():
        runtime = configured.create(maintenance_limit=10000)
        await runtime.start(deletion_manifest=(), legacy_writers_stopped=True)
        first = await seed(runtime, "queued-root", text="记住：雁门关有战争故事")
        configured.provider.completion_class.completion_text = extraction(
            first, "雁门关有战争故事", view="我在想雁门关的故事"
        )
        assert runtime.schedule_maintenance() and await runtime.run_maintenance_next()
        actor_b = Actor(platform_instance="other", account_id="member-b", kind="member")
        configured.provider.completion_class.completion_text = "我想到那个故事。"
        await runtime.accept(
            scope="other/bot2/group/B",
            actor=actor_b,
            external_id="queued-b",
            text="雁门关怎么样",
            directed=True,
        )
        assert await runtime.run_next()
        assert (
            runtime.repository.connection.execute(
                "SELECT state FROM yy_speeches"
            ).fetchone()[0]
            == "queued"
        )
        await runtime.evidence.tombstone(
            command_id="delete-queued-root",
            scope=SCOPE,
            evidence_id=first,
            expected_revision=1,
        )
        assert await runtime.send_next() is None and not configured.platform.sent
        assert (
            runtime.repository.connection.execute(
                "SELECT state FROM yy_speeches"
            ).fetchone()[0]
            == "stale"
        )
        await runtime.close()

    asyncio.run(run())


def test_official_and_napcat_share_same_reflection(tmp_path, monkeypatch):
    from astrbot_plugin_yingying_core.memory.claims import (
        Claims,
        ConsolidationBatch,
        ReflectionCandidate,
        Support,
    )
    from test_f3_native_kb import configured as plugin_setup
    from test_f1_accounts import onebot
    from test_f2_memory_tool import scripted_http
    from test_m3x_qq_native import drain, event

    async def run():
        runtime, plugin, _, _ = await plugin_setup(
            tmp_path, monkeypatch, memory=True, two_accounts=True
        )
        sent_a, sent_b = [], []
        source_event = event("official-reflection", sent_a)
        source_event.get_message_str = lambda: "雁门关让我好奇"
        await plugin.ingress_event(source_event)
        source = runtime.repository.connection.execute(
            "SELECT * FROM yy_evidence WHERE external_id='official-reflection'"
        ).fetchone()
        await Claims(
            runtime.repository,
            runtime.clock,
            runtime.payloads.read,
            emit_proposal_jobs=False,
        ).consolidate(
            ConsolidationBatch(
                command_id="cross-account-reflection",
                expected_revision=0,
                scope=source["scope"],
                evidence_ids=(source["id"],),
                reflections=(
                    ReflectionCandidate(
                        category="view",
                        topic="雁门关",
                        text="我觉得雁门关的故事值得继续了解",
                        support=(
                            Support(evidence_id=source["id"], quote="雁门关让我好奇"),
                        ),
                    ),
                ),
            )
        )
        calls = scripted_http(
            monkeypatch,
            [
                {"role": "assistant", "content": "我也想了解。"},
                {"role": "assistant", "content": "我仍然很好奇。"},
            ],
        )
        assert (
            await runtime.run_next()
            and (await runtime.send_next())["state"] == "submitted"
        )
        await plugin.ingress_event(
            onebot("napcat-reflection", sent_b, text="雁门关有什么故事？")
        )
        await drain(runtime)
        assert (await runtime.send_next())["state"] == "submitted"
        assert "值得继续了解" in json.dumps(calls[1]["messages"], ensure_ascii=False)
        assert (
            len(sent_a) == 1
            and len(sent_b) == 1
            and sent_b[0][0] == "napcat-reflection"
        )
        await runtime.evidence.tombstone(
            command_id="delete-cross-account",
            scope=source["scope"],
            evidence_id=source["id"],
            expected_revision=source["revision"],
        )
        assert not runtime.repository.connection.execute(
            "SELECT 1 FROM yy_speech_segments WHERE text='我仍然很好奇。'"
        ).fetchone()
        await plugin.terminate()

    asyncio.run(run())
