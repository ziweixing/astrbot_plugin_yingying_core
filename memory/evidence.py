"""Scope-filtered evidence access and non-resurrecting tombstones."""

import json
from collections.abc import Callable
from uuid import uuid4

from ..contracts import ScopeKey
from ..store import Repository, StoreError
from .projections import invalidate


class Evidence:
    """Own evidence reads and metadata tombstones.

    Args:
        repository: Unified state repository.
        clock: Injected UTC epoch-millisecond clock.
    """

    def __init__(self, repository: Repository, clock: Callable[[], int]):
        self.repository = repository
        self.clock = clock

    def get(self, evidence_id: str, *, scope: str) -> dict | None:
        """Return active evidence from exactly one trusted scope.

        Args:
            evidence_id: Evidence identifier.
            scope: Adapter-resolved authorized conversation scope.

        Returns:
            Active record or None. Cross-scope IDs disclose no metadata.
        """
        self.repository.require_ready()
        if scope != "internal/yingying":
            ScopeKey.parse(scope)
        row = self.repository.connection.execute(
            "SELECT * FROM yy_evidence WHERE id=? AND scope=? AND status='active'",
            (evidence_id, scope),
        ).fetchone()
        return dict(row) if row else None

    async def tombstone_roots(
        self, *, command_id: str, scope: str, roots: tuple[tuple[str, int], ...]
    ) -> dict:
        """Delete all explicitly authorized roots atomically; caller owns authorization.

        This internal service accepts only caller-resolved root identities, not model text.
        """
        ScopeKey.parse(scope)
        if (
            not roots
            or len(roots) > 48
            or len({item[0] for item in roots}) != len(roots)
        ):
            raise StoreError("INVALID_INPUT")
        if any(
            not isinstance(identity, str)
            or not identity
            or type(revision) is not int
            or revision < 1
            for identity, revision in roots
        ):
            raise StoreError("INVALID_INPUT")
        payload = {"scope": scope, "roots": list(roots)}

        def apply(conn):
            expected = dict(roots)
            rows = {}
            for identity, revision in roots:
                root = conn.execute(
                    "SELECT id,scope,status,revision FROM yy_evidence WHERE id=?",
                    (identity,),
                ).fetchone()
                if root is None or root["scope"] != scope:
                    raise StoreError("SCOPE_DENIED")
                if root["status"] != "active" or root["revision"] != revision:
                    raise StoreError("REVISION_CONFLICT")
                affected = conn.execute(
                    "WITH RECURSIVE affected(id) AS (SELECT ? UNION SELECT d.derived_evidence_id FROM yy_evidence_dependencies d JOIN affected a ON d.source_evidence_id=a.id) SELECT e.id,e.revision,e.scope,e.status FROM yy_evidence e JOIN affected a ON a.id=e.id",
                    (identity,),
                ).fetchall()
                for row in affected:
                    if row["scope"] != scope:
                        raise StoreError("SCOPE_DENIED")
                    if row["status"] == "active":
                        rows[row["id"]] = row["revision"]
            deleted = []
            for identity, revision in rows.items():
                deleted.append(
                    self._tombstone_in_transaction(
                        conn,
                        evidence_id=identity,
                        scope=scope,
                        expected_revision=expected.get(identity, revision),
                        command_id=command_id,
                    )
                )
            return {"deleted": deleted}

        return self.repository.command(command_id, payload, apply)

    async def tombstone(
        self,
        *,
        command_id: str,
        evidence_id: str,
        scope: str,
        expected_revision: int,
    ) -> dict:
        """Clear evidence payload pointers and preserve deduplication identity.

        This is the T03 metadata contract. Deletion of an external payload and
        derived memory is integrated by T05 before any production enablement.

        Args:
            command_id: Stable mutation identity.
            evidence_id: Target evidence.
            scope: Authorized scope.
            expected_revision: Last observed evidence revision.

        Returns:
            Tombstone identifier and new revision.

        Raises:
            StoreError: Scope or revision check failed.
        """
        if type(expected_revision) is not int or expected_revision < 1:
            raise StoreError("INVALID_REVISION")
        if scope != "internal/yingying":
            ScopeKey.parse(scope)
        payload = {
            "evidence_id": evidence_id,
            "scope": scope,
            "expected_revision": expected_revision,
        }

        def apply(conn):
            rows = conn.execute(
                "WITH RECURSIVE affected(id) AS (SELECT ? UNION SELECT d.derived_evidence_id FROM yy_evidence_dependencies d JOIN affected a ON d.source_evidence_id=a.id) SELECT e.id,e.revision,e.scope FROM yy_evidence e JOIN affected a ON a.id=e.id",
                (evidence_id,),
            ).fetchall()
            if not any(row["id"] == evidence_id for row in rows):
                raise StoreError("SCOPE_DENIED")
            result = None
            for row in rows:
                if row["scope"] != scope:
                    raise StoreError("SCOPE_DENIED")
                current = self._tombstone_in_transaction(
                    conn,
                    evidence_id=row["id"],
                    scope=scope,
                    expected_revision=expected_revision
                    if row["id"] == evidence_id
                    else row["revision"],
                    command_id=command_id,
                )
                if row["id"] == evidence_id:
                    result = current
            return result

        return self.repository.command(command_id, payload, apply)

    def _tombstone_in_transaction(
        self, conn, *, evidence_id, scope, expected_revision, command_id
    ):
        """Invalidate one root or derived evidence inside the deletion transaction.

        Args:
            conn: Unified transaction shared by the entire evidence dependency graph.
            evidence_id: Root or dependent result.
            scope: Exact shared audience.
            expected_revision: Current revision, or caller's root CAS revision.
            command_id: Deletion audit trace.

        Returns:
            This evidence's tombstone reference.
        """
        row = conn.execute(
            "SELECT scope,status,digest,kind,actor_id,actor_json FROM yy_evidence WHERE id=?",
            (evidence_id,),
        ).fetchone()
        if not row or row["scope"] != scope:
            raise StoreError("SCOPE_DENIED")
        now = self.clock()
        conn.execute(
            "UPDATE yy_task_candidates SET state='redacted' WHERE evidence_id=? OR task_id IN (SELECT owner_id FROM yy_evidence_links WHERE owner_kind='task' AND evidence_id=?)",
            (evidence_id, evidence_id),
        )
        revision = Repository.compare_and_swap(
            conn,
            table="yy_evidence",
            entity_id=evidence_id,
            expected_revision=expected_revision,
            now_ms=now,
            changes={
                "status": "deleted",
                "payload_ref": "",
                "quoted_sources_json": "[]",
            },
        )
        conn.execute(
            "INSERT OR IGNORE INTO yy_deletions VALUES(?,?,?)",
            (evidence_id, scope, now),
        )
        conn.execute(
            "UPDATE yy_payloads SET text='',status='redacted',revision=revision+1,updated_at=? WHERE owner_evidence_id=?",
            (now, evidence_id),
        )
        conn.execute("DELETE FROM yy_claim_spans WHERE evidence_id=?", (evidence_id,))
        from ..image_search import remove_image_index_for_evidence

        remove_image_index_for_evidence(conn, evidence_id)
        conn.execute("DELETE FROM yy_images WHERE evidence_id=?", (evidence_id,))
        conn.execute(
            "DELETE FROM yy_temporal_media WHERE evidence_id=?", (evidence_id,)
        )
        conn.execute(
            "UPDATE yy_work_versions SET title='',body='',progress='',next_intent='' WHERE evidence_id=?",
            (evidence_id,),
        )
        from .person_impressions import invalidate_impressions_for_evidence

        invalidate_impressions_for_evidence(conn, [evidence_id], now_ms=now)
        conn.execute(
            "DELETE FROM yy_message_observations WHERE evidence_id=?", (evidence_id,)
        )
        if conn.execute(
            "SELECT 1 FROM sqlite_master WHERE name='yy_reminders'"
        ).fetchone():
            conn.execute(
                "UPDATE yy_reminders SET body='',state='redacted',revision=revision+1,updated_at=? WHERE id IN (SELECT owner_id FROM yy_evidence_links WHERE owner_kind='reminder' AND evidence_id=?)",
                (now, evidence_id),
            )
        if conn.execute(
            "SELECT 1 FROM sqlite_master WHERE name='yy_user_task_requests'"
        ).fetchone():
            conn.execute(
                "UPDATE yy_user_task_requests SET target_bvid='',state='redacted',source_invalidated=1,revision=revision+1,updated_at=? WHERE source_evidence_id=? AND scope=?",
                (now, evidence_id, scope),
            )
        conn.execute(
            "UPDATE yy_memory_proposals SET text='',actor_keys_json='[]',state='redacted',revision=revision+1,updated_at=? WHERE id IN (SELECT owner_id FROM yy_evidence_links WHERE owner_kind='memory_proposal' AND evidence_id=?)",
            (now, evidence_id),
        )
        conn.execute(
            "UPDATE yy_jobs SET state='cancelled',revision=revision+1,updated_at=? WHERE state IN ('pending','claimed') AND payload_ref IN (SELECT owner_id FROM yy_evidence_links WHERE owner_kind='memory_proposal' AND evidence_id=?)",
            (now, evidence_id),
        )
        # Invalidate all scoped invocation results, including in-flight calls.
        conn.execute(
            "UPDATE yy_remote_model_calls SET request_json='',state='redacted' WHERE task_id IN (SELECT id FROM yy_tasks WHERE scope=?)",
            (scope,),
        )
        conn.execute(
            "UPDATE yy_remote_tool_calls SET result_json=NULL,state='redacted' WHERE task_id IN (SELECT id FROM yy_tasks WHERE scope=?)",
            (scope,),
        )
        conn.execute(
            "UPDATE yy_run_requests SET request_json='',status='redacted' WHERE scope=?",
            (scope,),
        )
        if conn.execute(
            "SELECT 1 FROM sqlite_master WHERE name='yy_turn_tool_events'"
        ).fetchone():
            conn.execute(
                "UPDATE yy_turn_tool_events SET query_or_target='', detail_json='{}' WHERE scope=?",
                (scope,),
            )
        conn.execute(
            "UPDATE yy_maintenance_requests SET prepared_json='',status='redacted' WHERE scope=?",
            (scope,),
        )
        conn.execute(
            "UPDATE yy_maintenance_requests SET prepared_json='',status='redacted' WHERE job_id IN (SELECT job_id FROM yy_maintenance_sources WHERE evidence_id=?)",
            (evidence_id,),
        )
        conn.execute(
            "UPDATE yy_jobs SET state='cancelled',reason_code='SOURCE_DELETED',revision=revision+1,updated_at=? WHERE kind='consolidate' AND state IN ('pending','claimed') AND id IN (SELECT job_id FROM yy_maintenance_sources WHERE evidence_id=?)",
            (now, evidence_id),
        )
        conn.execute(
            "UPDATE yy_jobs SET state='cancelled',reason_code='SOURCE_DELETED',revision=revision+1,updated_at=? WHERE scope=? AND kind='consolidate' AND state IN ('pending','claimed')",
            (now, scope),
        )
        # Obligation state survives deletion, while derived private text is redacted.
        conn.execute(
            "UPDATE yy_tasks SET goal='',spec_json='',source_invalidated=1,state=CASE WHEN state NOT IN ('succeeded','failed','expired') AND EXISTS(SELECT 1 FROM yy_outbox o WHERE o.kind='task_dispatch' AND o.payload_ref=yy_tasks.id AND o.state IN ('claimed','uncertain')) THEN 'uncertain' WHEN state IN ('proposed','ready','blocked_policy','blocked_budget','awaiting_approval') THEN 'cancelled' WHEN state IN ('running','verifying','blocked_external','cancelling') THEN 'uncertain' ELSE state END,revision=revision+1,updated_at=? WHERE id IN (SELECT owner_id FROM yy_evidence_links WHERE owner_kind='task' AND evidence_id=?)",
            (now, evidence_id),
        )
        conn.execute(
            "UPDATE yy_outbox SET state=CASE WHEN state='claimed' THEN 'uncertain' ELSE 'dead' END,revision=revision+1,updated_at=? WHERE kind='task_dispatch' AND state IN ('prepared','claimed') AND payload_ref IN (SELECT owner_id FROM yy_evidence_links WHERE owner_kind='task' AND evidence_id=?)",
            (now, evidence_id),
        )
        conn.execute(
            "UPDATE yy_commitment_renegotiations SET proposal_json='' WHERE request_id IN (SELECT r.id FROM yy_commitment_requests r JOIN yy_evidence_links l ON l.owner_kind='commitment' AND l.owner_id=r.commitment_id WHERE l.evidence_id=?)",
            (evidence_id,),
        )
        conn.execute(
            "UPDATE yy_desires SET text='',conditions_json='{}',source_invalidated=1,revision=revision+1,updated_at=? WHERE id IN (SELECT owner_id FROM yy_evidence_links WHERE owner_kind='desire' AND evidence_id=?)",
            (now, evidence_id),
        )
        conn.execute(
            "DELETE FROM yy_desire_cues WHERE desire_id IN (SELECT owner_id FROM yy_evidence_links WHERE owner_kind='desire' AND evidence_id=?)",
            (evidence_id,),
        )
        conn.execute(
            "UPDATE yy_commitments SET deliverable='',failure_reason=CASE WHEN failure_reason IS NULL THEN NULL ELSE '[source deleted]' END,source_invalidated=1,revision=revision+1,updated_at=? WHERE id IN (SELECT owner_id FROM yy_evidence_links WHERE owner_kind='commitment' AND evidence_id=?)",
            (now, evidence_id),
        )
        conn.execute(
            "UPDATE yy_jobs SET state='cancelled',reason_code='SOURCE_DELETED',revision=revision+1,updated_at=? WHERE kind='mind_review' AND state IN ('pending','claimed') AND payload_ref IN (SELECT owner_id FROM yy_evidence_links WHERE owner_kind='desire' AND evidence_id=?)",
            (now, evidence_id),
        )
        affected_speeches = [
            row["id"]
            for row in conn.execute(
                "SELECT id,source_refs_json FROM yy_speeches WHERE scope=? OR id IN ("
                "SELECT g.speech_id FROM yy_speech_memory_grants g JOIN yy_evidence_links l ON l.owner_kind='claim' AND l.owner_id=g.claim_id WHERE l.evidence_id=? UNION SELECT r.speech_id FROM yy_speech_reflections r JOIN yy_projection_dependencies d ON d.projection_id=r.projection_id WHERE d.source_kind='evidence' AND d.source_id=?)",
                (scope, evidence_id, evidence_id),
            )
            if any(
                ref["id"] == evidence_id for ref in json.loads(row["source_refs_json"])
            )
        ]
        shares = conn.execute(
            "SELECT speech_id FROM yy_social_shares WHERE result_evidence_id=? OR target_evidence_id=? "
            "UNION SELECT speech_id FROM yy_conversation_shares WHERE result_evidence_id=? OR source_evidence_id=?",
            (evidence_id, evidence_id, evidence_id, evidence_id),
        ).fetchall()
        for share in shares:
            affected_speeches.append(share["speech_id"])
            for receipt in conn.execute(
                "SELECT DISTINCT e.id,e.scope,e.revision FROM yy_delivery_attempts a "
                "JOIN yy_delivery_receipts r ON r.attempt_id=a.id "
                "JOIN yy_evidence e ON e.id=r.evidence_id "
                "WHERE a.speech_id=? AND e.status='active'",
                (share["speech_id"],),
            ).fetchall():
                self._tombstone_in_transaction(
                    conn,
                    evidence_id=receipt["id"],
                    scope=receipt["scope"],
                    expected_revision=receipt["revision"],
                    command_id=command_id,
                )
        conn.execute(
            "UPDATE yy_jobs SET state='cancelled',reason_code='SOURCE_DELETED',revision=revision+1,updated_at=? "
            "WHERE kind='social_share' AND payload_ref=? AND state IN ('pending','claimed')",
            (now, evidence_id),
        )
        if conn.execute(
            "SELECT 1 FROM sqlite_master WHERE name='yy_group_waits'"
        ).fetchone():
            wait_rows = conn.execute(
                "SELECT id,reeval_job_id FROM yy_group_waits "
                "WHERE (anchor_evidence_id=? OR trigger_evidence_id=?) "
                "AND state IN ('waiting','reevaluating')",
                (evidence_id, evidence_id),
            ).fetchall()
            if wait_rows:
                conn.execute(
                    "UPDATE yy_group_waits SET state='source_invalidated',reason_code='SOURCE_DELETED',revision=revision+1,updated_at=? "
                    "WHERE (anchor_evidence_id=? OR trigger_evidence_id=?) "
                    "AND state IN ('waiting','reevaluating')",
                    (now, evidence_id, evidence_id),
                )
                for wrow in wait_rows:
                    if wrow["reeval_job_id"]:
                        conn.execute(
                            "UPDATE yy_jobs SET state='cancelled',reason_code='SOURCE_DELETED',revision=revision+1,updated_at=? "
                            "WHERE id=? AND state IN ('pending','claimed')",
                            (now, wrow["reeval_job_id"]),
                        )
        if conn.execute(
            "SELECT 1 FROM sqlite_master WHERE name='yy_group_batches'"
        ).fetchone():
            conn.execute(
                "UPDATE yy_group_batches SET state='source_invalidated',reason_code='SOURCE_DELETED',updated_at=? "
                "WHERE anchor_evidence_id=? AND state IN ('pending','admitted')",
                (now, evidence_id),
            )
        if conn.execute(
            "SELECT COUNT(*) FROM sqlite_master WHERE name IN ('yy_rolling_summaries','yy_rolling_summary_deps')"
        ).fetchone()[0] == 2:
            affected_summary_scopes = [
                row["scope"]
                for row in conn.execute(
                    "SELECT DISTINCT scope FROM yy_rolling_summary_deps WHERE evidence_id=?",
                    (evidence_id,),
                ).fetchall()
            ]
            for sum_scope in affected_summary_scopes:
                conn.execute(
                    "UPDATE yy_rolling_summaries SET status='invalidated',reason_code='SOURCE_DELETED',"
                    "summary_json='{}',evidence_refs_json='[]',revision=revision+1,updated_at=? "
                    "WHERE scope=? AND status IN ('active','stale')",
                    (now, sum_scope),
                )
                conn.execute(
                    "DELETE FROM yy_rolling_summary_deps WHERE scope=?",
                    (sum_scope,),
                )
                conn.execute(
                    "UPDATE yy_jobs SET state='cancelled',reason_code='SOURCE_DELETED',revision=revision+1,updated_at=? "
                    "WHERE kind='rolling_summary' AND scope=? AND state IN ('pending','claimed')",
                    (now, sum_scope),
                )
        if conn.execute(
            "SELECT 1 FROM sqlite_master WHERE name='yy_group_expressions'"
        ).fetchone():
            conn.execute(
                "UPDATE yy_group_expressions SET status='source_invalidated',revision=revision+1,updated_at=? "
                "WHERE source_evidence_id=? AND status='active'",
                (now, evidence_id),
            )
        if conn.execute(
            "SELECT 1 FROM sqlite_master WHERE name='yy_group_expression_candidates'"
        ).fetchone():
            conn.execute(
                "UPDATE yy_group_expression_candidates SET status='source_invalidated',revision=revision+1,updated_at=? "
                "WHERE source_evidence_id=? AND status IN ('pending_review','approved')",
                (now, evidence_id),
            )
        if (
            row["kind"] == "message"
            and json.loads(row["actor_json"]).get("kind") == "member"
            and conn.execute(
                "SELECT 1 FROM sqlite_master WHERE name='yy_joke_boundaries'"
            ).fetchone()
        ):
            from ..social_affect.joke_boundary import record_joke_boundary_signal

            record_joke_boundary_signal(
                conn,
                scope=scope,
                subject_id=row["actor_id"],
                event_kind="recall",
                now_ms=now,
            )
        if conn.execute(
            "SELECT 1 FROM sqlite_master WHERE name='yy_reminder_drafts'"
        ).fetchone():
            conn.execute(
                "UPDATE yy_reminder_drafts SET state='source_invalidated',revision=revision+1,updated_at=? "
                "WHERE (source_evidence_id=? OR latest_evidence_id=?) AND state IN ('awaiting_time','pending_confirm')",
                (now, evidence_id, evidence_id),
            )
        if conn.execute(
            "SELECT 1 FROM sqlite_master WHERE name='yy_interest_opportunities'"
        ).fetchone():
            opp_rows = conn.execute(
                "SELECT id,job_id FROM yy_interest_opportunities WHERE anchor_evidence_id=? AND outcome='pending'",
                (evidence_id,),
            ).fetchall()
            for opp_row in opp_rows:
                conn.execute(
                    "UPDATE yy_interest_opportunities SET outcome='cancelled',reason_code='SOURCE_DELETED',updated_at=? WHERE id=?",
                    (now, opp_row["id"]),
                )
                if opp_row["job_id"]:
                    conn.execute(
                        "UPDATE yy_jobs SET state='cancelled',reason_code='SOURCE_DELETED',revision=revision+1,updated_at=? WHERE id=? AND state IN ('pending','claimed')",
                        (now, opp_row["job_id"]),
                    )
        if (
            conn.execute(
                "SELECT COUNT(*) FROM sqlite_master WHERE name IN ('yy_interest_revisits','yy_interest_revisit_sources')"
            ).fetchone()[0]
            == 2
        ):
            for rrow in conn.execute(
                "SELECT DISTINCT revisit_id FROM yy_interest_revisit_sources WHERE evidence_id=?",
                (evidence_id,),
            ).fetchall():
                remaining = conn.execute(
                    "SELECT 1 FROM yy_interest_revisit_sources s JOIN yy_evidence e ON e.id=s.evidence_id "
                    "WHERE s.revisit_id=? AND s.evidence_id!=? AND e.status='active'",
                    (rrow["revisit_id"], evidence_id),
                ).fetchone()
                if not remaining:
                    conn.execute(
                        "UPDATE yy_interest_revisits SET status='source_invalidated',updated_at=? WHERE id=? AND status='active'",
                        (now, rrow["revisit_id"]),
                    )
        if conn.execute(
            "SELECT 1 FROM sqlite_master WHERE name='yy_interest_help_requests'"
        ).fetchone():
            for hrow in conn.execute(
                "SELECT speech_id FROM yy_interest_help_requests "
                "WHERE speech_id IS NOT NULL AND state!='source_invalidated' "
                "AND (reply_evidence_id=? OR desire_id IN (SELECT id FROM yy_desires WHERE source_invalidated=1))",
                (evidence_id,),
            ).fetchall():
                affected_speeches.append(hrow["speech_id"])
            conn.execute(
                "UPDATE yy_interest_help_requests SET state='source_invalidated',question_text='',"
                "reply_summary='',revision=revision+1,updated_at=? WHERE state!='source_invalidated' "
                "AND (reply_evidence_id=? OR desire_id IN (SELECT id FROM yy_desires WHERE source_invalidated=1))",
                (now, evidence_id),
            )
        if conn.execute(
            "SELECT 1 FROM sqlite_master WHERE name='yy_interest_result_returns'"
        ).fetchone():
            if conn.execute(
                "SELECT 1 FROM sqlite_master WHERE name='yy_interest_help_requests'"
            ).fetchone():
                conn.execute(
                    "UPDATE yy_interest_result_returns SET status='source_invalidated',experience_summary='',"
                    "revisable_view='',updated_question='' WHERE status='active' AND ("
                    "evidence_id=? OR desire_id IN (SELECT id FROM yy_desires WHERE source_invalidated=1) "
                    "OR help_request_id IN (SELECT id FROM yy_interest_help_requests WHERE state='source_invalidated'))",
                    (evidence_id,),
                )
            else:
                conn.execute(
                    "UPDATE yy_interest_result_returns SET status='source_invalidated',experience_summary='',"
                    "revisable_view='',updated_question='' WHERE status='active' AND ("
                    "evidence_id=? OR desire_id IN (SELECT id FROM yy_desires WHERE source_invalidated=1))",
                    (evidence_id,),
                )
        from ..autonomous_interest import reconcile_preferences_after_source_loss

        affected_speeches.extend(
            reconcile_preferences_after_source_loss(conn, now_ms=now)
        )
        if conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='yy_media_review_jobs'"
        ).fetchone():
            review_rows = conn.execute(
                "SELECT id,notified_speech_id FROM yy_media_review_jobs WHERE source_evidence_id=? AND status!='source_invalidated'",
                (evidence_id,),
            ).fetchall()
            for rrow in review_rows:
                if rrow["notified_speech_id"]:
                    affected_speeches.append(rrow["notified_speech_id"])
            if review_rows:
                conn.execute(
                    "UPDATE yy_media_review_jobs SET status='source_invalidated',reason_code='SOURCE_DELETED',"
                    "synthesis_json='',coverage_json='{}',revision=revision+1,updated_at=? WHERE source_evidence_id=? AND status!='source_invalidated'",
                    (now, evidence_id),
                )
                conn.execute(
                    "UPDATE yy_media_review_segments SET status='source_invalidated',result_json='',tracks_json='{}',updated_at=? "
                    "WHERE review_id IN (SELECT id FROM yy_media_review_jobs WHERE source_evidence_id=?)",
                    (now, evidence_id),
                )
                if conn.execute(
                    "SELECT 1 FROM sqlite_master WHERE type='table' AND name='yy_media_review_observations'"
                ).fetchone():
                    conn.execute(
                        "UPDATE yy_media_review_observations SET status='source_invalidated',result_json='',question='',updated_at=? "
                        "WHERE review_id IN (SELECT id FROM yy_media_review_jobs WHERE source_evidence_id=?)",
                        (now, evidence_id),
                    )
                if any(
                    col[1] == "interest_task_id"
                    for col in conn.execute("PRAGMA table_info(yy_media_review_jobs)").fetchall()
                ):
                    task_rows = conn.execute(
                        "SELECT interest_task_id FROM yy_media_review_jobs "
                        "WHERE source_evidence_id=? AND interest_task_id IS NOT NULL",
                        (evidence_id,),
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
                    "UPDATE yy_jobs SET state='cancelled',reason_code='SOURCE_DELETED',revision=revision+1,updated_at=? "
                    "WHERE kind='media_review_step' AND state IN ('pending','claimed') "
                    "AND payload_ref IN (SELECT id FROM yy_media_review_jobs WHERE source_evidence_id=?)",
                    (now, evidence_id),
                )
        for speech_id in set(affected_speeches):
            conn.execute(
                "UPDATE yy_speech_segments SET text='' WHERE speech_id=?",
                (speech_id,),
            )
            conn.execute(
                "UPDATE yy_speeches SET state=CASE WHEN state='queued' THEN 'stale' WHEN state='submitted' "
                "AND NOT EXISTS(SELECT 1 FROM yy_bilibili_visits v WHERE v.speech_id=yy_speeches.id) THEN 'uncertain' "
                "ELSE state END,revision=revision+1,updated_at=? WHERE id=?",
                (now, speech_id),
            )
            conn.execute(
                "UPDATE yy_outbox SET state=CASE WHEN state='prepared' THEN 'dead' WHEN state='claimed' THEN 'uncertain' ELSE state END,revision=revision+1,updated_at=? WHERE kind='speech' AND payload_ref=?",
                (now, speech_id),
            )
            if conn.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='yy_speech_expression'"
            ).fetchone():
                conn.execute(
                    "UPDATE yy_speech_expression SET attachment_text='' WHERE speech_id=? AND attachment_text IS NOT NULL",
                    (speech_id,),
                )
        conn.execute(
            "UPDATE yy_knowledge_observations SET request_json='',result_json='',status='redacted' WHERE scope=? OR job_id IN (SELECT c.root_task_id FROM yy_model_calls c JOIN yy_model_memory_grants g ON g.call_id=c.id JOIN yy_evidence_links l ON l.owner_kind='claim' AND l.owner_id=g.claim_id WHERE l.evidence_id=?)",
            (scope, evidence_id),
        )
        conn.execute(
            "UPDATE yy_knowledge_observations SET request_json='',result_json='',status='redacted' WHERE job_id IN (SELECT c.root_task_id FROM yy_model_calls c JOIN yy_model_reflections r ON r.call_id=c.id JOIN yy_projection_dependencies d ON d.projection_id=r.projection_id WHERE d.source_kind='evidence' AND d.source_id=?)",
            (evidence_id,),
        )
        conn.execute(
            "UPDATE yy_model_calls SET result_json=NULL,result_redacted=1,revision=revision+1,updated_at=? WHERE scope=?",
            (now, scope),
        )
        conn.execute(
            "UPDATE yy_run_requests SET request_json='',status='redacted' WHERE job_id IN (SELECT c.root_task_id FROM yy_model_calls c JOIN yy_model_reflections r ON r.call_id=c.id JOIN yy_projection_dependencies d ON d.projection_id=r.projection_id WHERE d.source_kind='evidence' AND d.source_id=?)",
            (evidence_id,),
        )
        conn.execute(
            "UPDATE yy_model_calls SET result_json=NULL,result_redacted=1,revision=revision+1,updated_at=? WHERE id IN (SELECT r.call_id FROM yy_model_reflections r JOIN yy_projection_dependencies d ON d.projection_id=r.projection_id WHERE d.source_kind='evidence' AND d.source_id=?)",
            (now, evidence_id),
        )
        conn.execute(
            "UPDATE yy_run_requests SET request_json='',status='redacted' WHERE job_id IN (SELECT c.root_task_id FROM yy_model_calls c JOIN yy_model_memory_grants g ON g.call_id=c.id JOIN yy_evidence_links l ON l.owner_kind='claim' AND l.owner_id=g.claim_id WHERE l.evidence_id=?)",
            (evidence_id,),
        )
        conn.execute(
            "UPDATE yy_model_calls SET result_json=NULL,result_redacted=1,revision=revision+1,updated_at=? WHERE id IN (SELECT g.call_id FROM yy_model_memory_grants g JOIN yy_evidence_links l ON l.owner_kind='claim' AND l.owner_id=g.claim_id WHERE l.evidence_id=?)",
            (now, evidence_id),
        )
        conn.execute(
            "UPDATE yy_claims SET value_json='null',status='redacted',revision=revision+1,updated_at=? "
            "WHERE id IN (SELECT owner_id FROM yy_evidence_links WHERE owner_kind='claim' AND evidence_id=?)",
            (now, evidence_id),
        )
        conn.execute(
            "DELETE FROM yy_embeddings WHERE claim_id IN (SELECT owner_id FROM yy_evidence_links WHERE owner_kind='claim' AND evidence_id=?)",
            (evidence_id,),
        )
        if conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='yy_claim_lifecycle'"
        ).fetchone():
            conn.execute(
                "DELETE FROM yy_claim_lifecycle WHERE claim_id IN (SELECT owner_id FROM yy_evidence_links WHERE owner_kind='claim' AND evidence_id=?)",
                (evidence_id,),
            )
        from .self_experience import invalidate_self_experiences_for_evidence

        invalidate_self_experiences_for_evidence(
            conn, (evidence_id,), now=now, status="stale"
        )
        if conn.execute(
            "SELECT 1 FROM sqlite_temp_master WHERE name='yy_claim_fts'"
        ).fetchone():
            conn.execute("DELETE FROM temp.yy_claim_fts")
        claims = conn.execute(
            "SELECT owner_id FROM yy_evidence_links WHERE owner_kind='claim' AND evidence_id=?",
            (evidence_id,),
        ).fetchall()
        invalidate(
            conn,
            (("evidence", evidence_id),) + tuple(("claim", row[0]) for row in claims),
            now=now,
            redacted=True,
        )
        conn.execute(
            "INSERT INTO yy_audit VALUES(?,?,?,?,?,?,?,?,?,?)",
            (
                str(uuid4()),
                command_id,
                "evidence",
                evidence_id,
                row["status"],
                "deleted",
                "EVIDENCE_TOMBSTONED",
                "application",
                now,
                row["digest"],
            ),
        )
        return {"evidence_id": evidence_id, "revision": revision}

    def retention_candidates(self, *, before: int) -> list[str]:
        """Select unreferenced evidence without deleting tombstones or obligations.

        Args:
            before: Explicit retention cutoff in UTC epoch milliseconds.

        Returns:
            IDs whose payloads may be considered for ordinary retention cleanup.
            Every registered owner reference protects evidence regardless of age.
        """
        return [
            row[0]
            for row in self.repository.connection.execute(
                "SELECT e.id FROM yy_evidence e WHERE e.status='active' AND e.occurred_at<? "
                "AND NOT EXISTS(SELECT 1 FROM yy_evidence_links l WHERE l.evidence_id=e.id) "
                "AND NOT EXISTS(SELECT 1 FROM yy_memory_watermarks w WHERE w.through_id=e.id) "
                "AND NOT EXISTS(SELECT 1 FROM yy_jobs j WHERE j.payload_ref=e.id AND j.state IN ('pending','claimed')) "
                "AND NOT EXISTS(SELECT 1 FROM yy_maintenance_sources m JOIN yy_jobs j ON j.id=m.job_id WHERE m.evidence_id=e.id AND j.state IN ('pending','claimed'))",
                (before,),
            )
        ]

    async def replay_deletions(self, manifest: tuple[dict, ...]) -> dict:
        """Apply a trusted deletion manifest before enabling a restored database.

        Args:
            manifest: Metadata exported from the newer authoritative deletion ledger.

        Returns:
            Counts of applied and absent records. No absent evidence is fabricated.

        Raises:
            StoreError: A restored evidence ID belongs to another audience.
        """
        applied, absent = 0, 0
        for entry in manifest:
            row = self.repository.connection.execute(
                "SELECT revision,scope,status FROM yy_evidence WHERE id=?",
                (entry["evidence_id"],),
            ).fetchone()
            if not row:
                absent += 1
                continue
            if row["scope"] != entry["scope"]:
                raise StoreError("SCOPE_DENIED")
            await self.tombstone(
                command_id="restore-delete:"
                + entry["evidence_id"]
                + ":"
                + str(row["revision"]),
                evidence_id=entry["evidence_id"],
                scope=entry["scope"],
                expected_revision=row["revision"],
            )
            applied += 1
        return {"applied": applied, "absent": absent}
