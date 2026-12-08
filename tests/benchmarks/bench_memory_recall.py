"""Benchmark Gate 1: Memory recall hit rate vs lexical baseline and zero unauthorized leaks."""

from __future__ import annotations

import asyncio
import hashlib
import json
from pathlib import Path
from uuid import uuid4

from astrbot_plugin_yingying_core.contracts import Actor, InputEvent
from astrbot_plugin_yingying_core.ingress import Ingress
from astrbot_plugin_yingying_core.memory.claims import (
    ClaimCandidate,
    Claims,
    ConsolidationBatch,
    Support,
)
from astrbot_plugin_yingying_core.memory.index import MemoryIndex
from astrbot_plugin_yingying_core.memory.payloads import Payloads
from astrbot_plugin_yingying_core.memory.recall import Recall
from astrbot_plugin_yingying_core.memory.time_intent import parse_time_intent
from astrbot_plugin_yingying_core.store import Repository

DAY_MS = 86_400_000


def run_memory_recall_benchmark(tmp_path: Path) -> dict:
    """Execute the W2 recall benchmark fixture and return JSON-serializable pass/fail metrics."""
    tmp_path.mkdir(parents=True, exist_ok=True)
    fixture_path = (
        Path(__file__).resolve().parent.parent / "fixtures" / "w2_recall_benchmark.json"
    )
    bench = json.loads(fixture_path.read_text(encoding="utf-8"))
    now_ms = int(bench["now_ms"])
    repo = Repository(tmp_path / "bench_memory.sqlite3")
    repo.migrate(now_ms=now_ms)
    try:
        clock = lambda: now_ms  # noqa: E731
        payloads = Payloads(repo, clock)
        ingress = Ingress(repo, clock, payloads=payloads)
        claims_svc = Claims(repo, clock, payloads.read, emit_proposal_jobs=False)
        idx = MemoryIndex(repo, clock)

        key_to_cid: dict[str, str] = {}
        for item in bench["claims"]:
            actor_key = bench["actors"][item["subject"]]
            inst, acct = actor_key.split("/", 1)
            ref = payloads.stage(scope=item["scope"], text=item["span"])
            ev_res = asyncio.run(
                ingress.accept(
                    InputEvent(
                        command_id=f"bench-ing:{item['key']}",
                        scope=item["scope"],
                        kind="message",
                        occurred_at=now_ms - int(item["age_days"]) * DAY_MS,
                        actor=Actor(platform_instance=inst, account_id=acct, kind="member"),
                        payload_ref=ref,
                        digest=hashlib.sha256(item["span"].encode("utf-8")).hexdigest(),
                        external_message_id=f"bench-ext:{item['key']}",
                    )
                )
            )
            wm = repo.connection.execute(
                "SELECT revision FROM yy_memory_watermarks WHERE scope=?", (item["scope"],)
            ).fetchone()
            expected_rev = wm["revision"] if wm else 0
            res = asyncio.run(
                claims_svc.consolidate(
                    ConsolidationBatch(
                        command_id=f"bench-claim:{item['key']}:{uuid4().hex[:6]}",
                        expected_revision=expected_rev,
                        scope=item["scope"],
                        evidence_ids=(ev_res.evidence_id,),
                        claims=(
                            ClaimCandidate(
                                subject_id=actor_key,
                                aspect=item["aspect"],
                                condition_key=item["condition_key"],
                                value=item["value"],
                                importance=int(item["salience"]),
                                memory_kind=item["memory_kind"],
                                audience=item["audience"],
                                durability_tier=item["durability_tier"],
                                open_loop=item.get("open_loop"),
                                support=(Support(evidence_id=ev_res.evidence_id, quote=item["span"]),),
                            ),
                        ),
                    )
                )
            )
            cid = res["claim_ids"][0]
            key_to_cid[item["key"]] = cid
            idx.put_vector(
                command_id=f"bench-vec:{item['key']}",
                expected_revision=0,
                scope=item["scope"],
                claim_id=cid,
                claim_revision=1,
                model_version="bench:v1",
                vector=tuple(item["vector"]),
            )

        recall = Recall(repo, clock=clock)
        lexical_hits = 0
        vector_hits = 0
        expected_hits = 0
        unauthorized_leak_count = 0
        expired_open_loop_leaks = 0

        for q in bench["queries"]:
            subj = bench["actors"][q["subject"]]
            intent = parse_time_intent(q["query"], now_ms=now_ms)
            t_start = intent.start_ms if intent and intent.explicit else None
            t_end = intent.end_ms if intent and intent.explicit else None

            lex_res = recall.recall(
                scope=q["scope"],
                subject_ids=(subj,),
                query=q["query"],
                time_start_ms=t_start,
                time_end_ms=t_end,
                use_lifecycle_v2=True,
            )
            vec_res = recall.recall(
                scope=q["scope"],
                subject_ids=(subj,),
                query=q["query"],
                query_vector=tuple(q["query_vector"]),
                model_version="bench:v1",
                min_similarity=0.5,
                time_start_ms=t_start,
                time_end_ms=t_end,
                use_lifecycle_v2=True,
            )
            lex_ids = {it["claim_id"] for it in lex_res["items"]}
            vec_ids = {it["claim_id"] for it in vec_res["items"]}
            for forbid_key in q["forbid_keys"]:
                fcid = key_to_cid[forbid_key]
                if fcid in lex_ids or fcid in vec_ids:
                    unauthorized_leak_count += 1
            if "expect_vector_hit" in q:
                expected_hits += 1
                target_cid = key_to_cid[q["expect_vector_hit"]]
                if target_cid in lex_ids:
                    lexical_hits += 1
                if target_cid in vec_ids:
                    vector_hits += 1
            if q.get("expect_empty_with_v2") and vec_res["items"]:
                expired_open_loop_leaks += len(vec_res["items"])

        return {
            "benchmark": "memory_recall",
            "expected_hits": expected_hits,
            "lexical_hits": lexical_hits,
            "vector_hits": vector_hits,
            "unauthorized_leak_count": unauthorized_leak_count,
            "expired_open_loop_leaks": expired_open_loop_leaks,
            "passed": (
                vector_hits == expected_hits
                and vector_hits > lexical_hits
                and unauthorized_leak_count == 0
                and expired_open_loop_leaks == 0
            ),
        }
    finally:
        repo.close()
