"""Large original/quoted text progresses without invented roots or skipped spans."""

import asyncio
import hashlib
import json
import sqlite3

import pytest
from astrbot_plugin_yingying_core.contracts import (
    Actor,
    InputEvent,
    QuotedSource,
    ScopeKey,
)
from astrbot_plugin_yingying_core.ingress import Ingress
from astrbot_plugin_yingying_core.memory.consolidation import (
    ConsolidationPlanner,
    PreparedConsolidation,
)
from astrbot_plugin_yingying_core.memory.payloads import Payloads
from astrbot_plugin_yingying_core.model_gateway import ModelGateway
from astrbot_plugin_yingying_core.store import Repository
from test_model_invocation import invocation as invocation

SCOPE = str(ScopeKey("fixture", "bot", "group", "A"))


def test_large_message_fragments_restore_commit_failure_and_late_promise(invocation):
    state = invocation
    main = ("喜欢糖，建筑与屋檐。" * 350) + "我答应明天发图"
    quoted = ("喜欢盐，帖子与游戏。" * 240) + "我答应下周发帖"
    clock = state.clock
    repo = state.repo
    payloads = Payloads(repo, lambda: clock[0])
    ref = payloads.stage(scope=SCOPE, text=main)
    quote_ref = payloads.stage(scope=SCOPE, text=quoted)
    event = InputEvent(
        command_id="large",
        scope=SCOPE,
        actor=Actor(platform_instance="fixture", account_id="member", kind="member"),
        kind="message",
        occurred_at=clock[0],
        payload_ref=ref,
        digest=hashlib.sha256(main.encode()).hexdigest(),
        external_message_id="large",
        quoted_sources=(
            QuotedSource(
                actor=Actor(
                    platform_instance="fixture", account_id="quoted", kind="member"
                ),
                payload_ref=quote_ref,
            ),
        ),
    )
    source = asyncio.run(
        Ingress(repo, lambda: clock[0], payloads=payloads).accept(event)
    )
    following_text = "更正：后面的信息也要处理"
    following_ref = payloads.stage(scope=SCOPE, text=following_text)
    following = event.model_copy(
        update={
            "command_id": "next",
            "external_message_id": "next",
            "payload_ref": following_ref,
            "digest": hashlib.sha256(following_text.encode()).hexdigest(),
            "quoted_sources": (),
        }
    )
    later = asyncio.run(
        Ingress(repo, lambda: clock[0], payloads=payloads).accept(following)
    )
    day = repo.connection.execute(
        "SELECT period_key FROM yy_budget_buckets WHERE category='total'"
    ).fetchone()[0]
    state.gateway.configure_bucket(
        period=day, category="purpose:consolidate", limit=20000
    )
    state.completion_class.tools_call_name = []
    state.completion_class.tools_call_args = []
    state.completion_class.tools_call_ids = []
    seen = {-1: [], 0: []}

    async def extract():
        record = json.loads(state.requests[-1]["messages"][-1]["content"])[0]
        component = record["quoted"][0]["quote_index"] if record["quoted"] else -1
        entry = record["quoted"][0] if component >= 0 else record
        author = entry["author_id"]
        text = entry["text"]

        def support(span):
            return {
                "evidence_id": record["evidence_id"],
                "quote_index": component if component >= 0 else None,
                "quote": span,
            }

        value = "喜欢盐" if component >= 0 else "喜欢糖"
        claims = (
            [
                {
                    "subject_id": author,
                    "aspect": "偏好",
                    "value": value,
                    "support": [support(value)],
                }
            ]
            if value in text
            else []
        )
        promises = [
            promise
            for promise in ("我答应明天发图", "我答应下周发帖")
            if promise in text
        ]
        state.completion_class.completion_text = json.dumps(
            {
                "claims": claims,
                "episodes": [
                    {"text": promise, "support": [support(promise)]}
                    for promise in promises
                ],
                "desire_candidates": [],
            },
            ensure_ascii=False,
        )

    gateway = state.gateway
    planner = ConsolidationPlanner(repo, lambda: clock[0])
    deadline = clock[0] + 60000
    fragments = 0
    reopened = None
    try:
        while fragments < 40:
            window = planner.next_window()
            assert window is not None and window.evidence_ids[0] == source.evidence_id
            prepared = planner.prepare(
                window,
                payloads=payloads,
                command_id="large-job",
                root_task="task",
                provider_id="provider",
                model="deepseek-flash",
                deadline=deadline,
            )
            fragment = prepared.window.fragment
            assert fragment is not None
            assert prepared.request.packet.token_estimate <= 4000
            if fragments == 1:
                repo.connection.execute(
                    "CREATE TABLE bad_parent(id INTEGER PRIMARY KEY)"
                )
                repo.connection.execute(
                    "CREATE TABLE bad_child(id INTEGER REFERENCES bad_parent(id) DEFERRABLE INITIALLY DEFERRED)"
                )
                repo.connection.execute(
                    "CREATE TRIGGER fail_fragment AFTER UPDATE ON yy_fragment_progress BEGIN INSERT INTO bad_child VALUES(1); END"
                )
                previous = repo.connection.execute(
                    "SELECT revision,component,offset FROM yy_fragment_progress"
                ).fetchone()[:]
                state.outcomes.append(extract)
                with pytest.raises(sqlite3.IntegrityError):
                    asyncio.run(
                        planner.run_prepared(
                            prepared, gateway=gateway, payloads=payloads
                        )
                    )
                assert (
                    repo.connection.execute(
                        "SELECT revision,component,offset FROM yy_fragment_progress"
                    ).fetchone()[:]
                    == previous
                )
                count = len(state.requests)
                repo.connection.execute("DROP TRIGGER fail_fragment")
                reopened = Repository(repo.path)
                reopened.migrate(now_ms=clock[0])
                repo = reopened
                payloads = Payloads(repo, lambda: clock[0])
                planner = ConsolidationPlanner(repo, lambda: clock[0])
                gateway = ModelGateway(
                    repo,
                    lambda: clock[0],
                    max_pending_tokens=30000,
                    adapter=state.adapter,
                )
                restored = PreparedConsolidation.model_validate_json(
                    prepared.model_dump_json()
                )
                result = asyncio.run(
                    planner.run_prepared(restored, gateway=gateway, payloads=payloads)
                )
                assert (
                    len(state.requests) == count
                )  # Reuse paid response after storage failure.
            else:
                state.outcomes.append(extract)
                result = asyncio.run(
                    planner.run_prepared(prepared, gateway=gateway, payloads=payloads)
                )
            seen[fragment.component].append((fragment.start, fragment.end))
            fragments += 1
            if result["fragment_complete"]:
                break
            assert (
                repo.connection.execute(
                    "SELECT count(*) FROM yy_memory_watermarks"
                ).fetchone()[0]
                == 0
            )
        assert 2 < fragments < 40
        for component, text in ((-1, main), (0, quoted)):
            assert seen[component][0][0] == 0 and seen[component][-1][1] == len(text)
            assert all(
                previous[1] == next_part[0]
                for previous, next_part in zip(seen[component], seen[component][1:])
            )
        claims = list(
            repo.connection.execute(
                "SELECT subject_id,value_json,root_support_count FROM yy_claims"
            )
        )
        assert len(claims) == 2
        assert {row["subject_id"]: row["root_support_count"] for row in claims} == {
            "fixture/member": 1,
            "fixture/quoted": 0,
        }
        assert {row["subject_id"] for row in claims} == {
            "fixture/member",
            "fixture/quoted",
        }
        proposals = {
            row["text"]: json.loads(row["actor_keys_json"])
            for row in repo.connection.execute(
                "SELECT text,actor_keys_json FROM yy_memory_proposals"
            )
        }
        assert proposals == {
            "我答应明天发图": ["fixture/member"],
            "我答应下周发帖": ["fixture/quoted"],
        }
        assert (
            repo.connection.execute(
                "SELECT count(*) FROM yy_evidence WHERE kind='message'"
            ).fetchone()[0]
            == 2
        )
        assert planner.next_window().evidence_ids[0] == later.evidence_id
        assert (
            repo.connection.execute(
                "SELECT through_seq FROM yy_memory_watermarks"
            ).fetchone()[0]
            == 1
        )
    finally:
        if reopened:
            reopened.close()
