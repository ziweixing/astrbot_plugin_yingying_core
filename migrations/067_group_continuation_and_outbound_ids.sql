-- Batch D: per-segment/per-step outbound platform message ID registry and
-- persistent 5-minute inferred group continuation chain view tracking.

CREATE TABLE IF NOT EXISTS yy_outbound_message_ids (
    scope TEXT NOT NULL,
    message_id TEXT NOT NULL,
    speech_id TEXT NOT NULL REFERENCES yy_speeches(id) ON DELETE CASCADE,
    attempt_id TEXT NOT NULL REFERENCES yy_delivery_attempts(id) ON DELETE CASCADE,
    segment_no INTEGER NOT NULL DEFAULT 0,
    step_no INTEGER NOT NULL DEFAULT 0,
    state TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    PRIMARY KEY (scope, message_id)
);

CREATE INDEX IF NOT EXISTS idx_yy_outbound_message_ids_speech
    ON yy_outbound_message_ids(speech_id);

CREATE TABLE IF NOT EXISTS yy_group_continuation_chains (
    scope TEXT NOT NULL,
    actor_id TEXT NOT NULL,
    anchor_speech_id TEXT NOT NULL REFERENCES yy_speeches(id) ON DELETE CASCADE,
    started_at INTEGER NOT NULL,
    expires_at INTEGER NOT NULL,
    auto_views_used INTEGER NOT NULL DEFAULT 0,
    last_evidence_id TEXT,
    updated_at INTEGER NOT NULL,
    PRIMARY KEY (scope, actor_id, anchor_speech_id)
);

CREATE INDEX IF NOT EXISTS idx_yy_group_continuation_chains_scope_exp
    ON yy_group_continuation_chains(scope, expires_at);
