"""One-time application-memory reset for a stopped, explicitly selected database."""

import argparse
import json
import os
import sqlite3
import time
from contextlib import closing
from pathlib import Path
from uuid import uuid4

from .store import Repository, StoreError


def reset(repo, *, command_id, cutoff_seq, now):
    """Retire old derived memory without deleting source or obligation ledgers."""
    with repo.transaction() as conn:
        previous = conn.execute(
            "SELECT command_id,cutoff_seq FROM yy_memory_reset WHERE id=1"
        ).fetchone()
        if previous:
            if (previous["command_id"], previous["cutoff_seq"]) != (
                command_id,
                cutoff_seq,
            ):
                raise StoreError("MEMORY_RESET_ALREADY_COMPLETED")
            return {"duplicate": True, "cutoff_seq": cutoff_seq}
        maximum = conn.execute(
            "SELECT COALESCE(max(ingest_seq),0) FROM yy_evidence"
        ).fetchone()[0]
        if cutoff_seq != maximum:
            raise StoreError("MEMORY_RESET_CUTOFF_CHANGED")
        if conn.execute(
            "SELECT 1 FROM yy_jobs j JOIN yy_evidence e ON e.id=j.payload_ref JOIN yy_input_routes r ON r.evidence_id=e.id WHERE j.kind='ingress' AND j.state IN ('pending','claimed') AND e.kind='message' AND e.ingest_seq<=? AND r.directed=1 LIMIT 1",
            (cutoff_seq,),
        ).fetchone():
            raise StoreError("PENDING_DIRECT_INPUT_REQUIRES_REVIEW")
        counts = {}
        counts["claims"] = conn.execute(
            "UPDATE yy_claims SET status='archived',revision=revision+1,updated_at=? WHERE status IN ('active','disputed')",
            (now,),
        ).rowcount
        counts["vectors"] = conn.execute("DELETE FROM yy_embeddings").rowcount
        if conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='yy_claim_lifecycle'"
        ).fetchone():
            conn.execute("DELETE FROM yy_claim_lifecycle")
        if conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='yy_person_weights'"
        ).fetchone():
            conn.execute(
                "UPDATE yy_person_weights SET score=CASE WHEN manual_score IS NOT NULL THEN manual_score ELSE 0.0 END, "
                "band=CASE WHEN manual_score IS NOT NULL THEN band ELSE 'stranger' END, "
                "stats_json='{}', revision=revision+1, updated_at=?",
                (now,),
            )
        if conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='yy_person_impressions'"
        ).fetchone():
            reset_ev_ids = [
                row[0]
                for row in conn.execute(
                    "SELECT id FROM yy_evidence WHERE ingest_seq<=?", (cutoff_seq,)
                ).fetchall()
            ]
            from .memory.person_impressions import invalidate_impressions_for_evidence

            invalidate_impressions_for_evidence(conn, reset_ev_ids, now_ms=now)
            conn.execute(
                "UPDATE yy_person_impressions SET revision=revision+1, status='source_invalidated', "
                "summary='', topics_json='[]', source_evidence_ids_json='[]', updated_at=? "
                "WHERE status='active'",
                (now,),
            )
            conn.execute("DELETE FROM yy_person_impression_sources")
        if (
            conn.execute(
                "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name IN ('yy_self_experiences','yy_self_experience_deps')"
            ).fetchone()[0]
            == 2
        ):
            from .memory.self_experience import invalidate_self_experiences_for_evidence

            reset_ev_ids = [
                row[0]
                for row in conn.execute(
                    "SELECT id FROM yy_evidence WHERE ingest_seq<=?", (cutoff_seq,)
                ).fetchall()
            ]
            counts["self_experiences"] = invalidate_self_experiences_for_evidence(
                conn, reset_ev_ids, now=now, status="redacted"
            )
        from .image_search import remove_image_index_through_seq

        remove_image_index_through_seq(conn, cutoff_seq)
        conn.execute(
            "DELETE FROM yy_images WHERE evidence_id IN (SELECT id FROM yy_evidence WHERE ingest_seq<=?)",
            (cutoff_seq,),
        )
        if conn.execute(
            "SELECT 1 FROM sqlite_master WHERE name='yy_turn_tool_events'"
        ).fetchone():
            conn.execute(
                "DELETE FROM yy_turn_tool_events WHERE job_id IN "
                "(SELECT id FROM yy_jobs WHERE payload_ref IN (SELECT id FROM yy_evidence WHERE ingest_seq<=?))",
                (cutoff_seq,),
            )
        conn.execute(
            "DELETE FROM yy_temporal_media WHERE evidence_id IN (SELECT id FROM yy_evidence WHERE ingest_seq<=?)",
            (cutoff_seq,),
        )
        conn.execute(
            "UPDATE yy_work_versions SET title='',body='',progress='',next_intent='' "
            "WHERE evidence_id IN (SELECT id FROM yy_evidence WHERE ingest_seq<=?)",
            (cutoff_seq,),
        )
        counts["projections"] = conn.execute(
            "UPDATE yy_projections SET status='stale',revision=revision+1,updated_at=? WHERE status='active'",
            (now,),
        ).rowcount
        counts["proposals"] = conn.execute(
            "UPDATE yy_memory_proposals SET state='consumed',revision=revision+1,updated_at=? WHERE state='candidate'",
            (now,),
        ).rowcount
        counts["desires"] = conn.execute(
            "UPDATE yy_desires SET state='faded',source_invalidated=1,next_review_at=NULL,reason_code='MEMORY_RESET',revision=revision+1,updated_at=? WHERE source_invalidated=0",
            (now,),
        ).rowcount
        counts["share_candidates"] = conn.execute(
            "UPDATE yy_task_candidates SET social_state='retained',social_next_at=NULL WHERE task_id IN (SELECT id FROM yy_tasks WHERE origin='desire')"
        ).rowcount
        counts["memory_jobs"] = conn.execute(
            "UPDATE yy_jobs SET state='cancelled',reason_code='MEMORY_RESET',revision=revision+1,updated_at=? WHERE state IN ('pending','claimed') AND (kind IN ('consolidate','mind_review','life_execute','life_opportunity','episode_candidate','desire_candidate','social_share') OR (kind IN ('ingress','proactive') AND payload_ref IN (SELECT id FROM yy_evidence WHERE kind='message' AND ingest_seq<=?)))",
            (now, cutoff_seq),
        ).rowcount
        if conn.execute(
            "SELECT 1 FROM sqlite_master WHERE name='yy_group_waits'"
        ).fetchone():
            wait_rows = conn.execute(
                "SELECT id,reeval_job_id FROM yy_group_waits WHERE state IN ('waiting','reevaluating') AND source_watermark_seq<=?",
                (cutoff_seq,),
            ).fetchall()
            if wait_rows:
                conn.execute(
                    "UPDATE yy_group_waits SET state='cancelled',reason_code='MEMORY_RESET',revision=revision+1,updated_at=? "
                    "WHERE state IN ('waiting','reevaluating') AND source_watermark_seq<=?",
                    (now, cutoff_seq),
                )
                for wrow in wait_rows:
                    if wrow["reeval_job_id"]:
                        conn.execute(
                            "UPDATE yy_jobs SET state='cancelled',reason_code='MEMORY_RESET',revision=revision+1,updated_at=? "
                            "WHERE id=? AND state IN ('pending','claimed')",
                            (now, wrow["reeval_job_id"]),
                        )
        if conn.execute(
            "SELECT 1 FROM sqlite_master WHERE name='yy_group_batches'"
        ).fetchone():
            conn.execute(
                "UPDATE yy_group_batches SET state='cancelled',reason_code='MEMORY_RESET',updated_at=? "
                "WHERE state IN ('pending','admitted') AND watermark_end_seq<=?",
                (now, cutoff_seq),
            )
        if conn.execute(
            "SELECT COUNT(*) FROM sqlite_master WHERE name IN ('yy_rolling_summaries','yy_rolling_summary_deps')"
        ).fetchone()[0] == 2:
            reset_scopes = [
                row[0]
                for row in conn.execute(
                    "SELECT scope FROM yy_rolling_summaries WHERE watermark_seq<=? AND status IN ('active','stale')",
                    (cutoff_seq,),
                ).fetchall()
            ]
            if reset_scopes:
                conn.execute(
                    "UPDATE yy_rolling_summaries SET status='invalidated',reason_code='MEMORY_RESET',"
                    "summary_json='{}',evidence_refs_json='[]',revision=revision+1,updated_at=? "
                    "WHERE watermark_seq<=? AND status IN ('active','stale')",
                    (now, cutoff_seq),
                )
                for rscope in reset_scopes:
                    conn.execute(
                        "DELETE FROM yy_rolling_summary_deps WHERE scope=?",
                        (rscope,),
                    )
            conn.execute(
                "UPDATE yy_jobs SET state='cancelled',reason_code='MEMORY_RESET',revision=revision+1,updated_at=? "
                "WHERE kind='rolling_summary' AND state IN ('pending','claimed')",
                (now,),
            )
        if conn.execute(
            "SELECT 1 FROM sqlite_master WHERE name='yy_group_expressions'"
        ).fetchone():
            conn.execute(
                "UPDATE yy_group_expressions SET status='source_invalidated',revision=revision+1,updated_at=? "
                "WHERE source_evidence_id IS NOT NULL AND status='active'",
                (now,),
            )
        if conn.execute(
            "SELECT 1 FROM sqlite_master WHERE name='yy_group_expression_candidates'"
        ).fetchone():
            conn.execute(
                "UPDATE yy_group_expression_candidates SET status='source_invalidated',revision=revision+1,updated_at=? "
                "WHERE source_evidence_id IS NOT NULL AND status IN ('pending_review','approved')",
                (now,),
            )
        if conn.execute(
            "SELECT 1 FROM sqlite_master WHERE name='yy_group_mood_snapshots'"
        ).fetchone():
            conn.execute("DELETE FROM yy_group_mood_snapshots")
        if conn.execute(
            "SELECT 1 FROM sqlite_master WHERE name='yy_joke_boundaries'"
        ).fetchone():
            conn.execute("DELETE FROM yy_joke_boundaries")
        if conn.execute(
            "SELECT 1 FROM sqlite_master WHERE name='yy_group_continuation_chains'"
        ).fetchone():
            conn.execute("DELETE FROM yy_group_continuation_chains")
        if conn.execute(
            "SELECT 1 FROM sqlite_master WHERE name='yy_interest_opportunities'"
        ).fetchone():
            conn.execute(
                "UPDATE yy_interest_opportunities SET outcome='cancelled',reason_code='MEMORY_RESET',updated_at=? "
                "WHERE outcome='pending'",
                (now,),
            )
        if (
            conn.execute(
                "SELECT COUNT(*) FROM sqlite_master WHERE name IN ('yy_interest_revisits','yy_interest_revisit_sources')"
            ).fetchone()[0]
            == 2
        ):
            conn.execute(
                "UPDATE yy_interest_revisits SET status='source_invalidated',updated_at=? "
                "WHERE status='active' AND id IN ("
                "SELECT s.revisit_id FROM yy_interest_revisit_sources s JOIN yy_evidence e ON e.id=s.evidence_id "
                "WHERE e.ingest_seq<=?)",
                (now, cutoff_seq),
            )
        if conn.execute(
            "SELECT 1 FROM sqlite_master WHERE name='yy_interest_help_requests'"
        ).fetchone():
            conn.execute(
                "UPDATE yy_interest_help_requests SET state='source_invalidated',question_text='',"
                "reply_summary='',revision=revision+1,updated_at=? WHERE state!='source_invalidated'",
                (now,),
            )
        if conn.execute(
            "SELECT 1 FROM sqlite_master WHERE name='yy_interest_result_returns'"
        ).fetchone():
            conn.execute(
                "UPDATE yy_interest_result_returns SET status='source_invalidated',experience_summary='',"
                "revisable_view='',updated_question='' WHERE status='active'",
            )
        if conn.execute(
            "SELECT 1 FROM sqlite_master WHERE name='yy_interest_preferences'"
        ).fetchone():
            from .autonomous_interest import _append_preference_history

            pref_rows = conn.execute(
                "SELECT id,revision,status FROM yy_interest_preferences WHERE status!='source_invalidated'"
            ).fetchall()
            for prow in pref_rows:
                new_rev = int(prow["revision"]) + 1
                conn.execute(
                    "UPDATE yy_interest_preferences SET revision=?,statement='',status='source_invalidated',"
                    "distinct_choices=0,distinct_sources=0,distinct_days=0,reason_code='MEMORY_RESET',updated_at=? WHERE id=?",
                    (new_rev, now, prow["id"]),
                )
                _append_preference_history(
                    conn,
                    preference_id=prow["id"],
                    revision=new_rev,
                    from_status=prow["status"],
                    to_status="source_invalidated",
                    statement="",
                    reason_code="MEMORY_RESET",
                    now_ms=now,
                )
            conn.execute(
                "UPDATE yy_jobs SET state='cancelled',reason_code='MEMORY_RESET',revision=revision+1,updated_at=? "
                "WHERE kind='life_preference' AND state IN ('pending','claimed')",
                (now,),
            )
        if conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='yy_media_review_jobs'"
        ).fetchone():
            reset_review_ids = [
                r["id"]
                for r in conn.execute(
                    "SELECT r.id FROM yy_media_review_jobs r JOIN yy_evidence e ON e.id=r.source_evidence_id "
                    "WHERE r.status!='source_invalidated' AND e.ingest_seq<=?",
                    (cutoff_seq,),
                ).fetchall()
            ]
            if reset_review_ids:
                placeholders = ",".join("?" for _ in reset_review_ids)
                conn.execute(
                    f"UPDATE yy_media_review_jobs SET status='source_invalidated',reason_code='MEMORY_RESET',"
                    f"synthesis_json='',coverage_json='{{}}',revision=revision+1,updated_at=? WHERE id IN ({placeholders})",
                    (now, *reset_review_ids),
                )
                conn.execute(
                    f"UPDATE yy_media_review_segments SET status='source_invalidated',result_json='',tracks_json='{{}}',updated_at=? "
                    f"WHERE review_id IN ({placeholders})",
                    (now, *reset_review_ids),
                )
                if conn.execute(
                    "SELECT 1 FROM sqlite_master WHERE type='table' AND name='yy_media_review_observations'"
                ).fetchone():
                    conn.execute(
                        f"UPDATE yy_media_review_observations SET status='source_invalidated',result_json='',question='',updated_at=? "
                        f"WHERE review_id IN ({placeholders})",
                        (now, *reset_review_ids),
                    )
                if any(
                    col[1] == "interest_task_id"
                    for col in conn.execute("PRAGMA table_info(yy_media_review_jobs)").fetchall()
                ):
                    task_rows = conn.execute(
                        f"SELECT interest_task_id FROM yy_media_review_jobs "
                        f"WHERE id IN ({placeholders}) AND interest_task_id IS NOT NULL",
                        tuple(reset_review_ids),
                    ).fetchall()
                    for trow in task_rows:
                        tid = trow["interest_task_id"]
                        conn.execute(
                            "UPDATE yy_tasks SET state=CASE WHEN state IN ('succeeded','failed','cancelled','expired') THEN state ELSE 'cancelled' END,"
                            "source_invalidated=1,revision=revision+1,updated_at=? WHERE id=?",
                            (now, tid),
                        )
                        conn.execute(
                            "UPDATE yy_task_steps SET state='cancelled' WHERE task_id=? AND state IN ('prepared','running')",
                            (tid,),
                        )
                        conn.execute(
                            "UPDATE yy_desires SET active_task_id=NULL,state=CASE WHEN state='active' THEN 'later' ELSE state END,"
                            "revision=revision+1,updated_at=? WHERE active_task_id=?",
                            (now, tid),
                        )
                conn.execute(
                    f"UPDATE yy_jobs SET state='cancelled',reason_code='MEMORY_RESET',revision=revision+1,updated_at=? "
                    f"WHERE kind='media_review_step' AND state IN ('pending','claimed') AND payload_ref IN ({placeholders})",
                    (now, *reset_review_ids),
                )
        stale_ids = [
            row[0]
            for row in conn.execute(
                "SELECT id FROM yy_speeches WHERE purpose='proactive' AND state='queued' AND NOT EXISTS (SELECT 1 FROM yy_delivery_attempts a WHERE a.speech_id=yy_speeches.id AND a.state IN ('prepared','submitted','confirmed','uncertain')) AND NOT EXISTS (SELECT 1 FROM yy_outbox o WHERE o.payload_ref=yy_speeches.id AND o.state IN ('claimed','uncertain','acked')) AND NOT EXISTS (SELECT 1 FROM yy_commitments c WHERE c.source_speech_id=yy_speeches.id OR c.notification_speech_id=yy_speeches.id) AND NOT EXISTS (SELECT 1 FROM yy_reminders r WHERE r.speech_id=yy_speeches.id) AND NOT EXISTS (SELECT 1 FROM yy_user_task_delivery u WHERE u.speech_id=yy_speeches.id)"
            ).fetchall()
        ]
        counts["stale_speeches"] = counts["stale_outbox"] = 0
        for identity in stale_ids:
            counts["stale_speeches"] += conn.execute(
                "UPDATE yy_speeches SET state='stale',revision=revision+1,updated_at=? WHERE id=?",
                (now, identity),
            ).rowcount
            counts["stale_outbox"] += conn.execute(
                "UPDATE yy_outbox SET state='dead',revision=revision+1,updated_at=? WHERE kind='speech' AND state='prepared' AND payload_ref=?",
                (now, identity),
            ).rowcount
        counts["fragments"] = conn.execute(
            "UPDATE yy_fragment_progress SET complete=1,revision=revision+1 WHERE complete=0 AND evidence_id IN (SELECT id FROM yy_evidence WHERE ingest_seq<=?)",
            (cutoff_seq,),
        ).rowcount
        for row in conn.execute(
            "SELECT e.scope,e.id,e.ingest_seq,e.occurred_at FROM yy_evidence e WHERE e.ingest_seq=(SELECT max(x.ingest_seq) FROM yy_evidence x WHERE x.scope=e.scope AND x.ingest_seq<=?)",
            (cutoff_seq,),
        ).fetchall():
            conn.execute(
                "INSERT INTO yy_memory_watermarks(id,revision,created_at,updated_at,scope,through_at,through_id,through_seq) VALUES(?,1,?,?,?,?,?,?) ON CONFLICT(scope) DO UPDATE SET revision=yy_memory_watermarks.revision+1,updated_at=excluded.updated_at,through_at=excluded.through_at,through_id=excluded.through_id,through_seq=excluded.through_seq",
                (
                    str(uuid4()),
                    now,
                    now,
                    row["scope"],
                    row["occurred_at"],
                    row["id"],
                    row["ingest_seq"],
                ),
            )
        conn.execute(
            "INSERT INTO yy_memory_reset VALUES(1,?,?,?)", (command_id, cutoff_seq, now)
        )
        return {"duplicate": False, "cutoff_seq": cutoff_seq, "counts": counts}


def run_offline_reset(
    database: Path,
    *,
    command_id: str,
    cutoff_seq: int,
    now: int | None = None,
    before_commit_hook=None,
):
    """Run one offline memory reset while holding the exclusive instance companion lock."""
    if not Path(database).is_file():
        raise SystemExit("DATABASE_NOT_FOUND")
    now = time.time_ns() // 1000000 if now is None else now
    from .ownership import acquire_ownership, release_ownership, validate_ownership

    try:
        handle = acquire_ownership(
            database,
            f"memory_reset:{os.getpid()}:{uuid4().hex}",
            now_ms=now,
            take_over=False,
        )
    except StoreError as error:
        if error.code == "RESOURCE_BUSY":
            raise SystemExit("INSTANCE_STILL_ACTIVE") from error
        raise

    try:
        with closing(
            sqlite3.connect(Path(database).resolve().as_uri() + "?mode=ro", uri=True)
        ) as conn:
            if conn.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='yy_leases'"
            ).fetchone() and conn.execute(
                "SELECT 1 FROM yy_leases WHERE resource_key='runtime:yingying' AND expires_at>?",
                (now,),
            ).fetchone():
                raise SystemExit("INSTANCE_STILL_ACTIVE")
        repo = Repository(database)
        try:
            repo.writer_gate = lambda: validate_ownership(handle)
            repo.migrate(now_ms=now)
            if callable(before_commit_hook):
                before_commit_hook()
            return reset(
                repo,
                command_id=command_id,
                cutoff_seq=cutoff_seq,
                now=now,
            )
        finally:
            repo.close()
    finally:
        release_ownership(handle)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--database", type=Path, required=True)
    parser.add_argument("--command-id", required=True)
    parser.add_argument("--cutoff-seq", type=int, required=True)
    args = parser.parse_args()
    result = run_offline_reset(
        args.database,
        command_id=args.command_id,
        cutoff_seq=args.cutoff_seq,
    )
    print(json.dumps(result, ensure_ascii=False))


if __name__ == "__main__":
    main()
