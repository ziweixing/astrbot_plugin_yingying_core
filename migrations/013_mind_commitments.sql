CREATE TABLE yy_desires (
    id TEXT PRIMARY KEY,
    revision INTEGER NOT NULL CHECK(revision>=1),
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    scope TEXT NOT NULL,
    topic_key TEXT NOT NULL,
    text TEXT NOT NULL,
    origin TEXT NOT NULL CHECK(origin IN ('evidence','exploratory')),
    state TEXT NOT NULL CHECK(state IN ('spark','later','ready','active','satisfied','avoid','faded')),
    reason_code TEXT NOT NULL,
    attention INTEGER NOT NULL CHECK(attention BETWEEN 0 AND 100),
    last_cue_at INTEGER NOT NULL,
    next_review_at INTEGER,
    conditions_json TEXT NOT NULL,
    active_task_id TEXT,
    source_invalidated INTEGER NOT NULL DEFAULT 0 CHECK(source_invalidated IN (0,1))
);
CREATE UNIQUE INDEX yy_desires_live_topic ON yy_desires(scope,topic_key) WHERE state IN ('spark','later','ready','active');
CREATE TABLE yy_desire_cues (
    desire_id TEXT NOT NULL REFERENCES yy_desires(id),
    cue_key TEXT NOT NULL,
    value_digest TEXT NOT NULL,
    PRIMARY KEY(desire_id,cue_key)
);
CREATE TABLE yy_commitments (
    id TEXT PRIMARY KEY,
    revision INTEGER NOT NULL CHECK(revision>=1),
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    scope TEXT NOT NULL,
    recipient_id TEXT NOT NULL,
    deliverable TEXT NOT NULL,
    state TEXT NOT NULL CHECK(state IN ('candidate','pending_delivery','active','rejected','cancelled','fulfilled','overdue','renegotiated')),
    due_at INTEGER,
    timezone TEXT NOT NULL,
    source_speech_id TEXT REFERENCES yy_speeches(id),
    source_evidence_id TEXT REFERENCES yy_evidence(id),
    next_check_at INTEGER NOT NULL,
    task_id TEXT,
    source_key TEXT NOT NULL,
    summary_digest TEXT NOT NULL,
    source_invalidated INTEGER NOT NULL DEFAULT 0 CHECK(source_invalidated IN (0,1)),
    renegotiated_to_id TEXT REFERENCES yy_commitments(id),
    fulfillment_ref TEXT REFERENCES yy_evidence(id),
    UNIQUE(scope,source_key,summary_digest)
);
CREATE INDEX yy_commitments_due ON yy_commitments(state,next_check_at,due_at);
