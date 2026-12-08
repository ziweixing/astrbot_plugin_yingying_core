CREATE TABLE yy_group_mood_snapshots (
    scope TEXT PRIMARY KEY,
    mood TEXT NOT NULL CHECK(mood IN ('teasing','banter','serious','heated','confession','quiet')),
    social_tension REAL NOT NULL CHECK(social_tension >= 0.0 AND social_tension <= 100.0),
    signals_json TEXT NOT NULL DEFAULT '{}',
    sample_count INTEGER NOT NULL DEFAULT 0,
    updated_at INTEGER NOT NULL
);

CREATE TABLE yy_joke_boundaries (
    id TEXT PRIMARY KEY,
    scope TEXT NOT NULL,
    subject_id TEXT NOT NULL,
    sensitivity REAL NOT NULL CHECK(sensitivity >= 0.0 AND sensitivity <= 100.0),
    do_not_joke INTEGER NOT NULL DEFAULT 0 CHECK(do_not_joke IN (0, 1)),
    recall_events INTEGER NOT NULL DEFAULT 0,
    pushback_events INTEGER NOT NULL DEFAULT 0,
    last_event_at INTEGER NOT NULL,
    revision INTEGER NOT NULL DEFAULT 1,
    updated_at INTEGER NOT NULL,
    UNIQUE(scope, subject_id)
);

CREATE INDEX idx_yy_joke_boundaries_scope_subject ON yy_joke_boundaries(scope, subject_id);

CREATE TABLE yy_private_burst_merges (
    id TEXT PRIMARY KEY,
    scope TEXT NOT NULL,
    anchor_job_id TEXT NOT NULL UNIQUE,
    anchor_evidence_id TEXT NOT NULL REFERENCES yy_evidence(id),
    merged_evidence_ids_json TEXT NOT NULL DEFAULT '[]',
    merged_count INTEGER NOT NULL DEFAULT 1,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL
);

CREATE INDEX idx_yy_private_burst_scope ON yy_private_burst_merges(scope, updated_at DESC);

CREATE TABLE yy_group_expression_candidates (
    id TEXT PRIMARY KEY,
    scope TEXT NOT NULL,
    kind TEXT NOT NULL CHECK(kind IN ('glossary','phrase')),
    term TEXT NOT NULL,
    meaning TEXT NOT NULL,
    scene TEXT NOT NULL DEFAULT 'general',
    source_evidence_id TEXT REFERENCES yy_evidence(id),
    sample_count INTEGER NOT NULL DEFAULT 1,
    status TEXT NOT NULL DEFAULT 'pending_review' CHECK(status IN ('pending_review','approved','rejected','source_invalidated')),
    approved_expression_id TEXT REFERENCES yy_group_expressions(id),
    revision INTEGER NOT NULL DEFAULT 1 CHECK(revision >= 1),
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    UNIQUE(scope, kind, term)
);

CREATE INDEX idx_yy_group_expr_candidates_scope ON yy_group_expression_candidates(scope, status, updated_at DESC);
