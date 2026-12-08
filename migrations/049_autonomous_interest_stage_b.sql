CREATE TABLE yy_interest_help_requests(
    id TEXT PRIMARY KEY,
    desire_id TEXT NOT NULL REFERENCES yy_desires(id),
    source_scope TEXT NOT NULL,
    target_scope TEXT NOT NULL,
    gap_key TEXT NOT NULL,
    dedup_key TEXT NOT NULL UNIQUE,
    request_kind TEXT NOT NULL CHECK(request_kind IN ('question','material_request','capability_suggestion')),
    question_text TEXT NOT NULL,
    capability_hint TEXT NOT NULL DEFAULT '',
    state TEXT NOT NULL CHECK(state IN ('pending_send','deferred_for_next_chat','submitted','delivered','answered','resolved','cancelled','source_invalidated')),
    speech_id TEXT REFERENCES yy_speeches(id),
    reply_evidence_id TEXT REFERENCES yy_evidence(id),
    reply_summary TEXT NOT NULL DEFAULT '',
    revision INTEGER NOT NULL DEFAULT 1,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL
);

CREATE INDEX idx_yy_interest_help_desire ON yy_interest_help_requests(desire_id, state, updated_at);
CREATE INDEX idx_yy_interest_help_target ON yy_interest_help_requests(target_scope, state, updated_at);
CREATE INDEX idx_yy_interest_help_speech ON yy_interest_help_requests(speech_id);

CREATE TABLE yy_interest_result_returns(
    id TEXT PRIMARY KEY,
    desire_id TEXT NOT NULL REFERENCES yy_desires(id),
    scope TEXT NOT NULL,
    task_id TEXT REFERENCES yy_tasks(id),
    evidence_id TEXT REFERENCES yy_evidence(id),
    help_request_id TEXT REFERENCES yy_interest_help_requests(id),
    dedup_key TEXT NOT NULL UNIQUE,
    experience_summary TEXT NOT NULL,
    revisable_view TEXT NOT NULL DEFAULT '',
    interest_effect TEXT NOT NULL CHECK(interest_effect IN ('satisfied','paused','continued','question_changed','faded','no_change')),
    updated_question TEXT NOT NULL DEFAULT '',
    projection_id TEXT REFERENCES yy_projections(id),
    status TEXT NOT NULL CHECK(status IN ('active','source_invalidated')),
    created_at INTEGER NOT NULL
);

CREATE INDEX idx_yy_interest_returns_desire ON yy_interest_result_returns(desire_id, status, created_at);
CREATE INDEX idx_yy_interest_returns_scope ON yy_interest_result_returns(scope, status, created_at);
