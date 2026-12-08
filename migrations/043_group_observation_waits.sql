CREATE TABLE yy_group_batches (
    id TEXT PRIMARY KEY,
    scope TEXT NOT NULL,
    watermark_start_seq INTEGER NOT NULL CHECK(watermark_start_seq >= 1),
    watermark_end_seq INTEGER NOT NULL CHECK(watermark_end_seq >= watermark_start_seq),
    message_count INTEGER NOT NULL CHECK(message_count >= 1),
    anchor_evidence_id TEXT NOT NULL REFERENCES yy_evidence(id),
    job_id TEXT NOT NULL UNIQUE REFERENCES yy_jobs(id),
    state TEXT NOT NULL CHECK(state IN (
        'pending',
        'admitted',
        'merged',
        'skipped',
        'silent',
        'waiting',
        'spoke',
        'preempted',
        'source_invalidated',
        'rate_limited',
        'cancelled',
        'failed'
    )),
    reason_code TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    UNIQUE(scope, watermark_end_seq)
);
CREATE INDEX yy_group_batches_scope ON yy_group_batches(scope, updated_at DESC);

CREATE TABLE yy_group_waits (
    id TEXT PRIMARY KEY,
    revision INTEGER NOT NULL DEFAULT 1 CHECK(revision >= 1),
    scope TEXT NOT NULL,
    origin_job_id TEXT NOT NULL UNIQUE REFERENCES yy_jobs(id),
    anchor_evidence_id TEXT NOT NULL REFERENCES yy_evidence(id),
    anchor_revision INTEGER NOT NULL CHECK(anchor_revision >= 1),
    target_actor_id TEXT NOT NULL,
    source_watermark_seq INTEGER NOT NULL CHECK(source_watermark_seq >= 1),
    expected_kind TEXT NOT NULL CHECK(expected_kind IN ('image','media','link','followup_text','any')),
    topic_hint TEXT NOT NULL DEFAULT '',
    deadline_at INTEGER NOT NULL,
    reevaluated INTEGER NOT NULL DEFAULT 0 CHECK(reevaluated IN (0, 1)),
    reeval_job_id TEXT UNIQUE REFERENCES yy_jobs(id),
    trigger_evidence_id TEXT REFERENCES yy_evidence(id),
    state TEXT NOT NULL CHECK(state IN (
        'waiting',
        'reevaluating',
        'completed_spoke',
        'completed_silent',
        'consumed_direct',
        'topic_changed',
        'expired',
        'source_invalidated',
        'window_expired',
        'rate_limited',
        'cancelled',
        'failed'
    )),
    reason_code TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL
);
CREATE INDEX yy_group_waits_scope_state ON yy_group_waits(scope, state, deadline_at);
CREATE INDEX yy_group_waits_anchor ON yy_group_waits(anchor_evidence_id);
