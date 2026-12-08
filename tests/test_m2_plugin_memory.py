"""Offline M2 integration through real plugin services and fake HTTP."""

import asyncio
import hashlib
import json

import pytest
from pydantic import ValidationError
from astrbot_plugin_yingying_core.adapters.plugin_http import (
    HTTPBinding,
    PluginHTTPAdapter,
)
from astrbot_plugin_yingying_core.adapters.plugin_runner import (
    DurableEventRegistry,
    PluginConversationRunner,
)
from astrbot_plugin_yingying_core.mvp0 import MVP0Profile
from astrbot_plugin_yingying_core.store import StoreError
from astrbot_plugin_yingying_core.memory.recall import Recall
from test_model_invocation import invocation as invocation
from test_plugin_mvp0 import configured as configured, fake_http, plugin_runtime
from test_runtime_integration import ACTOR, SCOPE


def profile(tmp_path, **updates):
    args = dict(
        version="mvp0-plugin-m2-v1",
        owned_scope=SCOPE,
        database_path=str(tmp_path / "runtime.db"),
        provider_id="provider",
        model="deepseek-flash",
        persona_path=str(tmp_path / "persona"),
        persona_sha256=hashlib.sha256(b"trusted fixture persona").hexdigest(),
        deletion_manifest_path=str(tmp_path / "delete"),
        cutover_manifest_path=str(tmp_path / "cutover"),
        connection_path=str(tmp_path / "connection"),
        daily_limit=20000,
    )
    args.update(updates)
    return MVP0Profile(**args)


def create(configured, tmp_path, *, enabled=True, budget=10000):
    p = profile(
        tmp_path,
        memory_enabled=enabled,
        memory_maintenance_limit=budget if enabled else 0,
    )
    model = PluginHTTPAdapter(
        HTTPBinding(
            "provider",
            "deepseek-flash",
            "https://fixture.example/v1/chat/completions",
            "fixture-key",
            10,
        ),
        memory_enabled=enabled,
    )
    return configured.create(
        model_adapter=model,
        conversation_runner=PluginConversationRunner(p.max_http_attempts),
        release_profile=p,
        maintenance_limit=p.memory_maintenance_limit,
        segment_size=4096,
        event_registry=DurableEventRegistry(),
    )


def output(source):
    return json.dumps(
        {
            "claims": [
                {
                    "subject_id": ACTOR.key,
                    "aspect": "甜食偏好",
                    "value": "糖",
                    "support": [{"evidence_id": source, "quote": "喜欢糖"}],
                }
            ],
            "episodes": [],
            "desire_candidates": [],
        },
        ensure_ascii=False,
    )


def test_m2_is_explicit_and_budgeted(tmp_path):
    assert profile(tmp_path).memory_enabled is False
    with pytest.raises(ValidationError, match="M2_MEMORY_BUDGET_REQUIRED"):
        profile(tmp_path, memory_enabled=True)
    with pytest.raises(ValidationError, match="M2_MEMORY_BUDGET_REQUIRED"):
        profile(
            tmp_path,
            version="mvp0-plugin-v1",
            memory_enabled=True,
            memory_maintenance_limit=1000,
        )
    with pytest.raises(ValidationError, match="M2_MEMORY_DISABLED"):
        profile(tmp_path, memory_maintenance_limit=1000)


def test_m2_disabled_no_extraction_or_budget(configured, tmp_path, monkeypatch):
    async def run():
        calls = fake_http(monkeypatch)
        runtime = create(configured, tmp_path, enabled=False)
        await runtime.start(deletion_manifest=(), legacy_writers_stopped=True)
        await runtime.accept(
            scope=SCOPE,
            actor=ACTOR,
            external_id="source",
            text="记住：我喜欢糖",
            directed=True,
        )
        assert runtime.schedule_maintenance() is None
        assert not await runtime.run_maintenance_next()
        assert not calls
        assert not runtime.repository.connection.execute(
            "SELECT 1 FROM yy_budget_buckets WHERE category='purpose:consolidate'"
        ).fetchone()
        await runtime.close()

    asyncio.run(run())


def test_m2_expired_reply_source_extracts_and_recalls_in_real_plugin_payload(
    configured, tmp_path, monkeypatch
):
    async def run():
        old = create(configured, tmp_path)
        await old.start(deletion_manifest=(), legacy_writers_stopped=True)
        source = await old.accept(
            scope=SCOPE,
            actor=ACTOR,
            external_id="source",
            text="记住：我喜欢糖",
            directed=True,
        )
        await old.close()
        configured.provider.clock[0] += 300001
        runtime = create(configured, tmp_path)
        await runtime.start(deletion_manifest=(), legacy_writers_stopped=True)
        extract_calls = fake_http(
            monkeypatch, response_content=output(source["evidence_id"])
        )
        assert runtime.schedule_maintenance()
        assert await runtime.run_maintenance_next()
        db = runtime.repository.connection
        assert len(extract_calls) == 1 and not configured.platform.sent
        assert (
            db.execute("SELECT through_id FROM yy_memory_watermarks").fetchone()[0]
            == source["evidence_id"]
        )
        assert (
            db.execute(
                "SELECT settled FROM yy_budget_buckets WHERE category='purpose:consolidate'"
            ).fetchone()[0]
            == 25
        )
        assert runtime.schedule_maintenance() is None
        fts = Recall(runtime.repository, clock=runtime.clock).recall(
            scope=SCOPE, subject_ids=(ACTOR.key,), query="甜食偏好"
        )
        assert fts["backend"] == "fts5" and len(fts["items"]) == 1
        chat_calls = fake_http(monkeypatch)
        await runtime.accept(
            scope=SCOPE,
            actor=ACTOR,
            external_id="query",
            text="甜食偏好",
            directed=True,
        )
        while await runtime.run_next():
            pass
        assert (
            db.execute(
                "SELECT state FROM yy_jobs WHERE id=?", (source["job_id"],)
            ).fetchone()[0]
            == "expired"
        )
        assert len(chat_calls) == 1
        messages = chat_calls[0]["messages"]
        assert any(
            "Scoped memory notes" in m["content"] and "糖" in m["content"]
            for m in messages
        )
        assert not any("记住：我喜欢糖" == m["content"] for m in messages)
        await runtime.evidence.tombstone_roots(
            command_id="delete-roots", scope=SCOPE, roots=((source["evidence_id"], 1),)
        )
        assert (
            Recall(runtime.repository, clock=runtime.clock).recall(
                scope=SCOPE, subject_ids=(ACTOR.key,), query="糖"
            )["items"]
            == []
        )
        assert not db.execute(
            "SELECT 1 FROM yy_claims WHERE status='active'"
        ).fetchone()
        await runtime.close()

    asyncio.run(run())


def test_m2_unknown_extraction_keeps_budget_and_is_not_retried(
    configured, tmp_path, monkeypatch
):
    async def run():
        calls = fake_http(monkeypatch, timeout=True)
        runtime = create(configured, tmp_path)
        await runtime.start(deletion_manifest=(), legacy_writers_stopped=True)
        await runtime.accept(
            scope=SCOPE,
            actor=ACTOR,
            external_id="x",
            text="记住：我喜欢糖",
            directed=True,
        )
        job = runtime.schedule_maintenance()
        assert job
        with pytest.raises((StoreError, TimeoutError)):
            await runtime.run_maintenance_next()
        assert len(calls) == 1
        db = runtime.repository.connection
        assert (
            db.execute("SELECT state FROM yy_call_attempts").fetchone()[0] == "unknown"
        )
        assert (
            db.execute("SELECT state FROM yy_reservations").fetchone()[0] == "unknown"
        )
        assert (
            db.execute("SELECT state FROM yy_jobs WHERE id=?", (job["id"],)).fetchone()[
                0
            ]
            == "failed"
        )
        assert not db.execute("SELECT 1 FROM yy_memory_watermarks").fetchone()
        assert runtime.schedule_maintenance() is None
        assert not await runtime.run_maintenance_next() and len(calls) == 1
        await runtime.accept(
            scope=SCOPE,
            actor=ACTOR,
            external_id="new",
            text="记住：另一条",
            directed=True,
        )
        assert runtime.schedule_maintenance() is None
        assert not await runtime.run_maintenance_next() and len(calls) == 1
        await runtime.close()

    asyncio.run(run())


def test_m2_multi_root_delete_is_atomic_and_candidate_jobs_disabled(
    configured, tmp_path, monkeypatch
):
    async def run():
        runtime = create(configured, tmp_path)
        await runtime.start(deletion_manifest=(), legacy_writers_stopped=True)
        one = await runtime.accept(
            scope=SCOPE,
            actor=ACTOR,
            external_id="one",
            text="记住：我喜欢糖",
            directed=True,
        )
        two = await runtime.accept(
            scope=SCOPE, actor=ACTOR, external_id="two", text="我喜欢糖", directed=True
        )
        ids = [one["evidence_id"], two["evidence_id"]]
        data = {
            "claims": [
                {
                    "subject_id": ACTOR.key,
                    "aspect": "偏好",
                    "value": "糖",
                    "support": [{"evidence_id": x, "quote": "喜欢糖"} for x in ids],
                }
            ],
            "episodes": [],
            "desire_candidates": [
                {
                    "text": "候选",
                    "support": [{"evidence_id": ids[0], "quote": "喜欢糖"}],
                }
            ],
        }
        calls = fake_http(
            monkeypatch, response_content=json.dumps(data, ensure_ascii=False)
        )
        assert runtime.schedule_maintenance() and await runtime.run_maintenance_next()
        db = runtime.repository.connection
        assert (
            len(calls) == 1
            and db.execute(
                "SELECT count(*) FROM yy_memory_proposals WHERE state='candidate'"
            ).fetchone()[0]
            == 1
        )
        assert (
            db.execute(
                "SELECT count(*) FROM yy_jobs WHERE kind IN ('episode_candidate','desire_candidate')"
            ).fetchone()[0]
            == 0
        )
        with pytest.raises(StoreError, match="REVISION_CONFLICT"):
            await runtime.evidence.tombstone_roots(
                command_id="bad-delete", scope=SCOPE, roots=((ids[0], 1), (ids[1], 999))
            )
        assert (
            db.execute(
                "SELECT count(*) FROM yy_evidence WHERE id IN (?,?) AND status='active'",
                ids,
            ).fetchone()[0]
            == 2
        )
        roots = ((ids[0], 1), (ids[1], 1))
        result = await runtime.evidence.tombstone_roots(
            command_id="delete", scope=SCOPE, roots=roots
        )
        assert len(result["deleted"]) == 2
        assert (
            await runtime.evidence.tombstone_roots(
                command_id="delete", scope=SCOPE, roots=roots
            )
            == result
        )
        assert (
            db.execute(
                "SELECT count(*) FROM yy_evidence WHERE id IN (?,?) AND status='deleted'",
                ids,
            ).fetchone()[0]
            == 2
        )
        assert (
            db.execute(
                "SELECT count(*) FROM yy_claims WHERE status IN ('active','disputed')"
            ).fetchone()[0]
            == 0
        )
        assert (
            db.execute(
                "SELECT count(*) FROM yy_memory_proposals WHERE state='candidate'"
            ).fetchone()[0]
            == 0
        )
        assert runtime.schedule_maintenance() is None
        await runtime.close()

    asyncio.run(run())


def test_m2_payload_filters_scope_and_actor_before_fts(
    configured, tmp_path, monkeypatch
):
    from astrbot_plugin_yingying_core.contracts import Actor, InputEvent
    from astrbot_plugin_yingying_core.memory.claims import (
        Claims,
        ClaimCandidate,
        ConsolidationBatch,
        Support,
    )

    async def run():
        runtime = create(configured, tmp_path)
        await runtime.start(deletion_manifest=(), legacy_writers_stopped=True)
        other = Actor(platform_instance="fixture", account_id="other", kind="member")
        a = await runtime.accept(
            scope=SCOPE, actor=ACTOR, external_id="a", text="own-canary", directed=True
        )
        b = await runtime.accept(
            scope=SCOPE,
            actor=other,
            external_id="b",
            text="unauth-canary",
            directed=True,
        )
        foreign_scope = "fixture/bot/group/B"
        body = "foreign-canary"
        ref = runtime.payloads.stage(scope=foreign_scope, text=body)
        foreign = await runtime.ingress.accept(
            InputEvent(
                command_id="foreign",
                scope=foreign_scope,
                actor=ACTOR,
                kind="message",
                occurred_at=runtime.clock(),
                payload_ref=ref,
                digest=hashlib.sha256(body.encode()).hexdigest(),
                external_message_id="foreign",
            ),
            directed=True,
        )
        claims = Claims(runtime.repository, runtime.clock, runtime.payloads.read)

        def item(actor, eid, value):
            return ClaimCandidate(
                subject_id=actor.key,
                aspect="糖",
                value=value,
                support=(Support(evidence_id=eid, quote=value),),
            )

        await claims.consolidate(
            ConsolidationBatch(
                command_id="same-scope",
                scope=SCOPE,
                expected_revision=0,
                evidence_ids=(a["evidence_id"], b["evidence_id"]),
                claims=(
                    item(ACTOR, a["evidence_id"], "own-canary"),
                    item(other, b["evidence_id"], "unauth-canary"),
                ),
            )
        )
        await claims.consolidate(
            ConsolidationBatch(
                command_id="foreign-scope",
                scope=foreign_scope,
                expected_revision=0,
                evidence_ids=(foreign.evidence_id,),
                claims=(item(ACTOR, foreign.evidence_id, "foreign-canary"),),
            )
        )
        await runtime.close()
        configured.provider.clock[0] += 300001
        runtime = create(configured, tmp_path)
        await runtime.start(deletion_manifest=(), legacy_writers_stopped=True)
        calls = fake_http(monkeypatch)
        await runtime.accept(
            scope=SCOPE, actor=ACTOR, external_id="q", text="糖", directed=True
        )
        while await runtime.run_next():
            pass
        assert len(calls) == 1
        payload = json.dumps(calls[0], ensure_ascii=False)
        assert "own-canary" in payload
        assert "unauth-canary" not in payload and "foreign-canary" not in payload
        db = runtime.repository.connection
        if db.execute(
            "SELECT 1 FROM sqlite_temp_master WHERE name='yy_claim_fts'"
        ).fetchone():
            content = " ".join(
                row[0] for row in db.execute("SELECT body FROM temp.yy_claim_fts")
            )
            assert "unauth-canary" not in content and "foreign-canary" not in content
        await runtime.close()

    asyncio.run(run())


def test_m2_empty_result_advances_once_and_idle_makes_no_call(
    configured, tmp_path, monkeypatch
):
    async def run():
        calls = fake_http(
            monkeypatch,
            response_content='{"claims":[],"episodes":[],"desire_candidates":[]}',
        )
        runtime = create(configured, tmp_path)
        await runtime.start(deletion_manifest=(), legacy_writers_stopped=True)
        assert runtime.schedule_maintenance() is None and not calls
        source = await runtime.accept(
            scope=SCOPE,
            actor=ACTOR,
            external_id="empty",
            text="记住：无明显事实",
            directed=True,
        )
        job = runtime.schedule_maintenance()
        assert job and await runtime.run_maintenance_next()
        assert (
            runtime.repository.connection.execute(
                "SELECT through_id FROM yy_memory_watermarks"
            ).fetchone()[0]
            == source["evidence_id"]
        )
        assert (
            runtime.schedule_maintenance() is None
            and not await runtime.run_maintenance_next()
        )
        assert len(calls) == 1
        await runtime.close()

    asyncio.run(run())


def test_m2_extraction_token_budget_denial_has_zero_http(
    configured, tmp_path, monkeypatch
):
    async def run():
        calls = fake_http(monkeypatch)
        runtime = create(configured, tmp_path, budget=1)
        await runtime.start(deletion_manifest=(), legacy_writers_stopped=True)
        await runtime.accept(
            scope=SCOPE,
            actor=ACTOR,
            external_id="budget",
            text="记住：我喜欢糖",
            directed=True,
        )
        assert runtime.schedule_maintenance()
        with pytest.raises(StoreError, match="BUDGET_DENIED"):
            await runtime.run_maintenance_next()
        db = runtime.repository.connection
        assert not calls and not configured.platform.sent
        assert not db.execute("SELECT 1 FROM yy_call_attempts").fetchone()
        assert not db.execute("SELECT 1 FROM yy_reservations").fetchone()
        assert not db.execute("SELECT 1 FROM yy_memory_watermarks").fetchone()
        await runtime.close()

    asyncio.run(run())


def test_m2_http_extraction_correction_then_context_uses_current_claim(
    configured, tmp_path, monkeypatch
):
    async def run():
        runtime = create(configured, tmp_path)
        await runtime.start(deletion_manifest=(), legacy_writers_stopped=True)
        one = await runtime.accept(
            scope=SCOPE,
            actor=ACTOR,
            external_id="one",
            text="记住：我不吃辣",
            directed=True,
        )

        def response(eid, value, quote):
            return json.dumps(
                {
                    "claims": [
                        {
                            "subject_id": ACTOR.key,
                            "aspect": "饮食",
                            "value": value,
                            "support": [{"evidence_id": eid, "quote": quote}],
                        }
                    ],
                    "episodes": [],
                    "desire_candidates": [],
                },
                ensure_ascii=False,
            )

        first_calls = fake_http(
            monkeypatch,
            response_content=response(one["evidence_id"], "不吃辣", "不吃辣"),
        )
        assert runtime.schedule_maintenance() and await runtime.run_maintenance_next()
        configured.provider.clock[0] += 1
        two = await runtime.accept(
            scope=SCOPE,
            actor=ACTOR,
            external_id="two",
            text="更正：我现在吃辣",
            directed=True,
        )
        second_calls = fake_http(
            monkeypatch,
            response_content=response(
                two["evidence_id"], "我现在吃辣", "更正：我现在吃辣"
            ),
        )
        assert runtime.schedule_maintenance() and await runtime.run_maintenance_next()
        db = runtime.repository.connection
        rows = db.execute(
            "SELECT id,status,valid_to,supersedes_id FROM yy_claims ORDER BY rowid"
        ).fetchall()
        assert (
            len(rows) == 2
            and rows[0]["status"] == "superseded"
            and rows[0]["valid_to"] is not None
        )
        assert (
            rows[1]["status"] == "active" and rows[1]["supersedes_id"] == rows[0]["id"]
        )
        assert len(first_calls) == len(second_calls) == 1
        await runtime.close()
        configured.provider.clock[0] += 300001
        runtime = create(configured, tmp_path)
        await runtime.start(deletion_manifest=(), legacy_writers_stopped=True)
        chat = fake_http(monkeypatch)
        await runtime.accept(
            scope=SCOPE, actor=ACTOR, external_id="query", text="饮食", directed=True
        )
        while await runtime.run_next():
            pass
        assert len(chat) == 1
        payload = json.dumps(chat[0], ensure_ascii=False)
        assert "我现在吃辣" in payload and "不吃辣" not in payload
        await runtime.close()

    asyncio.run(run())


def test_m2_attempt_cap_is_separate_from_legacy_probe_counter(
    configured, tmp_path, monkeypatch
):
    async def run():
        calls = fake_http(monkeypatch)
        adapter = PluginHTTPAdapter(
            HTTPBinding(
                "provider",
                "deepseek-flash",
                "https://fixture.example/v1/chat/completions",
                "fixture-key",
                10,
            )
        )
        old = plugin_runtime(configured, tmp_path, adapter)
        await old.start(deletion_manifest=(), legacy_writers_stopped=True)
        for i in range(5):
            await old.accept(
                scope=SCOPE,
                actor=ACTOR,
                external_id=f"old-{i}",
                text="记住：旧证据",
                directed=True,
            )
            assert await old.run_next()
        assert len(calls) == 5
        await old.close()
        runtime = create(configured, tmp_path)
        await runtime.start(deletion_manifest=(), legacy_writers_stopped=True)
        new_calls = fake_http(
            monkeypatch,
            response_content='{"claims":[],"episodes":[],"desire_candidates":[]}',
        )
        assert runtime.schedule_maintenance() and await runtime.run_maintenance_next()
        db = runtime.repository.connection
        assert len(new_calls) == 1
        assert db.execute("SELECT count(*) FROM yy_call_attempts").fetchone()[0] == 6
        assert (
            db.execute(
                "SELECT count(*) FROM yy_call_attempts a JOIN yy_model_calls c ON c.id=a.call_id WHERE c.profile='m2-consolidate-v1'"
            ).fetchone()[0]
            == 1
        )
        await runtime.close()

    asyncio.run(run())


def test_m2_paid_result_reused_after_atomic_claim_failure(
    configured, tmp_path, monkeypatch
):
    import sqlite3

    async def run():
        runtime = create(configured, tmp_path)
        await runtime.start(deletion_manifest=(), legacy_writers_stopped=True)
        source = await runtime.accept(
            scope=SCOPE,
            actor=ACTOR,
            external_id="atomic",
            text="记住：我喜欢糖",
            directed=True,
        )
        calls = fake_http(monkeypatch, response_content=output(source["evidence_id"]))
        job = runtime.schedule_maintenance()
        db = runtime.repository.connection
        db.execute(
            "CREATE TEMP TRIGGER fixture_fail_claim BEFORE INSERT ON main.yy_claims BEGIN SELECT RAISE(ABORT,'fixture failure'); END"
        )
        with pytest.raises(sqlite3.IntegrityError, match="fixture failure"):
            await runtime.run_maintenance_next()
        assert (
            len(calls) == 1
            and not db.execute("SELECT 1 FROM yy_memory_watermarks").fetchone()
        )
        assert (
            db.execute("SELECT state FROM yy_jobs WHERE id=?", (job["id"],)).fetchone()[
                0
            ]
            == "pending"
        )
        db.execute("DROP TRIGGER fixture_fail_claim")
        configured.provider.clock[0] += 501
        assert await runtime.run_maintenance_next()
        assert (
            len(calls) == 1
            and db.execute("SELECT count(*) FROM yy_call_attempts").fetchone()[0] == 1
        )
        assert db.execute("SELECT count(*) FROM yy_claims").fetchone()[0] == 1
        assert (
            db.execute("SELECT through_id FROM yy_memory_watermarks").fetchone()[0]
            == source["evidence_id"]
        )
        await runtime.close()

    asyncio.run(run())


def test_m2_delete_during_real_http_boundary_cannot_restore_claim(
    configured, tmp_path, monkeypatch
):
    from astrbot_plugin_yingying_core.adapters import plugin_http

    async def run():
        entered, release = asyncio.Event(), asyncio.Event()
        calls = []
        runtime = create(configured, tmp_path)
        await runtime.start(deletion_manifest=(), legacy_writers_stopped=True)
        source = await runtime.accept(
            scope=SCOPE,
            actor=ACTOR,
            external_id="delete-inflight",
            text="记住：我喜欢糖",
            directed=True,
        )

        class Response:
            status = 200
            content = None

            def __init__(self):
                self.content = self

            async def __aenter__(self):
                entered.set()
                await release.wait()
                return self

            async def __aexit__(self, *_):
                return False

            async def read(self, _):
                return json.dumps(
                    {
                        "model": "deepseek-flash",
                        "usage": {"total_tokens": 25},
                        "choices": [
                            {
                                "message": {
                                    "role": "assistant",
                                    "content": output(source["evidence_id"]),
                                }
                            }
                        ],
                    }
                ).encode()

        class Client:
            def __init__(self, **kwargs):
                pass

            async def __aenter__(self):
                return self

            async def __aexit__(self, *_):
                return False

            def post(self, *args, **kwargs):
                calls.append(1)
                return Response()

        monkeypatch.setattr(plugin_http.aiohttp, "ClientSession", Client)
        job = runtime.schedule_maintenance()
        task = asyncio.create_task(runtime.run_maintenance_next())
        await entered.wait()
        await runtime.evidence.tombstone_roots(
            command_id="delete-inflight",
            scope=SCOPE,
            roots=((source["evidence_id"], 1),),
        )
        release.set()
        with pytest.raises(StoreError):
            await task
        db = runtime.repository.connection
        assert calls == [1]
        assert not db.execute(
            "SELECT 1 FROM yy_claims WHERE status IN ('active','disputed')"
        ).fetchone()
        assert not db.execute("SELECT 1 FROM yy_memory_watermarks").fetchone()
        assert (
            db.execute("SELECT result_redacted FROM yy_model_calls").fetchone()[0] == 1
        )
        assert (
            db.execute("SELECT state FROM yy_jobs WHERE id=?", (job["id"],)).fetchone()[
                0
            ]
            == "cancelled"
        )
        assert runtime.schedule_maintenance() is None
        await runtime.close()

    asyncio.run(run())


@pytest.mark.parametrize("malformed", [False, True])
def test_m2_fake_extractor_rejects_unprovided_sources_and_bad_json(
    configured, tmp_path, monkeypatch, malformed
):
    async def run():
        runtime = create(configured, tmp_path)
        await runtime.start(deletion_manifest=(), legacy_writers_stopped=True)
        source = await runtime.accept(
            scope=SCOPE,
            actor=ACTOR,
            external_id="fake-ref",
            text="记住：我喜欢糖",
            directed=True,
        )
        if malformed:
            content = "not valid json"
        else:
            content = json.dumps(
                {
                    "claims": [
                        {
                            "subject_id": ACTOR.key,
                            "aspect": "偏好",
                            "value": "糖",
                            "support": [
                                {"evidence_id": "foreign-forged", "quote": "喜欢糖"}
                            ],
                        }
                    ],
                    "episodes": [],
                    "desire_candidates": [],
                },
                ensure_ascii=False,
            )
        calls = fake_http(monkeypatch, response_content=content)
        assert runtime.schedule_maintenance()
        if malformed:
            with pytest.raises(StoreError, match="INVALID_MODEL_OUTPUT"):
                await runtime.run_maintenance_next()
        else:
            assert await runtime.run_maintenance_next()
        db = runtime.repository.connection
        assert len(calls) == 1 and not db.execute("SELECT 1 FROM yy_claims").fetchone()
        if malformed:
            assert not db.execute("SELECT 1 FROM yy_memory_watermarks").fetchone()
        else:
            assert db.execute(
                "SELECT reason_code FROM yy_audit WHERE reason_code='UNPROVIDED_EVIDENCE'"
            ).fetchone()
            assert (
                db.execute("SELECT through_id FROM yy_memory_watermarks").fetchone()[0]
                == source["evidence_id"]
            )
        await runtime.close()

    asyncio.run(run())


def test_m2_actual_plugin_assembly_runs_budgeted_extraction(tmp_path, monkeypatch):
    import time
    from types import SimpleNamespace
    from astrbot_plugin_yingying_core.assembly_plugin import assemble_plugin_mvp0
    from astrbot_plugin_yingying_core.adapters.plugin_transport import (
        PluginTextTransport,
    )
    from astrbot_plugin_yingying_core.contracts import Actor

    async def run():
        scope = "fixture/123/group/456"
        persona = tmp_path / "persona"
        persona.write_text("trusted fixture persona", encoding="utf-8")
        (tmp_path / "delete").write_text("[]", encoding="utf-8")
        (tmp_path / "connection").write_text(
            json.dumps(
                {
                    "provider_id": "provider",
                    "model": "deepseek-flash",
                    "endpoint": "https://fixture.example/v1/chat/completions",
                    "api_key": "fixture-key",
                    "timeout_seconds": 10,
                }
            ),
            encoding="utf-8",
        )
        inventory = tmp_path / "inventory"
        inventory.write_text("{}", encoding="utf-8")
        (tmp_path / "cutover").write_text(
            json.dumps(
                {
                    "scope": scope,
                    "isolation": "existing_instance",
                    "handoff_complete": True,
                    "checked_at_ms": time.time_ns() // 1000000,
                    "inventory_path": str(inventory),
                    "inventory_sha256": hashlib.sha256(
                        inventory.read_bytes()
                    ).hexdigest(),
                }
            ),
            encoding="utf-8",
        )
        candidate = profile(
            tmp_path,
            owned_scope=scope,
            isolation="existing_instance",
            memory_enabled=True,
            memory_maintenance_limit=10000,
        )
        path = tmp_path / "profile.json"
        path.write_text(candidate.model_dump_json(), encoding="utf-8")
        context = SimpleNamespace(
            get_all_stars=lambda: [],
            get_all_providers=lambda: [],
            get_config=lambda **_: {
                "provider_settings": {"enable": False},
                "provider_ltm_settings": {"group_message_history_enable": False},
            },
        )
        monkeypatch.setattr(
            PluginTextTransport, "verify_account", lambda *_, **__: asyncio.sleep(0)
        )
        runtime, binding, manifest, probe = assemble_plugin_mvp0(context, path)
        assert await probe() and binding.scopes == frozenset({scope})
        assert (
            runtime.release_profile.memory_enabled
            and runtime.maintenance_limit == 10000
            and runtime.gateway.adapter.memory_enabled
        )
        await runtime.start(deletion_manifest=manifest, legacy_writers_stopped=True)
        actor = Actor(platform_instance="fixture", account_id="member", kind="member")
        source = await runtime.accept(
            scope=scope,
            actor=actor,
            external_id="source",
            text="记住：事实",
            directed=True,
        )
        calls = fake_http(
            monkeypatch,
            response_content='{"claims":[],"episodes":[],"desire_candidates":[]}',
        )
        assert runtime.schedule_maintenance() and await runtime.run_maintenance_next()
        assert (
            len(calls) == 1
            and runtime.repository.connection.execute(
                "SELECT through_id FROM yy_memory_watermarks"
            ).fetchone()[0]
            == source["evidence_id"]
        )
        await runtime.close()

    asyncio.run(run())
