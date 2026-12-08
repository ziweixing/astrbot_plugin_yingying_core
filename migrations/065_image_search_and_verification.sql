CREATE TABLE yy_image_metadata (
    image_id TEXT PRIMARY KEY REFERENCES yy_images(id) ON DELETE CASCADE,
    evidence_id TEXT NOT NULL REFERENCES yy_evidence(id),
    scope TEXT NOT NULL,
    ingest_seq INTEGER NOT NULL,
    occurred_at INTEGER NOT NULL,
    position INTEGER NOT NULL,
    media_format TEXT,
    width INTEGER,
    height INTEGER,
    frame_count INTEGER,
    duration_ms INTEGER,
    has_observation INTEGER NOT NULL DEFAULT 0,
    screenshot_hint INTEGER NOT NULL DEFAULT 0,
    updated_at INTEGER NOT NULL
);

CREATE INDEX idx_yy_image_metadata_scope_seq
    ON yy_image_metadata(scope, ingest_seq DESC, position ASC);

CREATE INDEX idx_yy_image_metadata_scope_unobserved
    ON yy_image_metadata(scope, has_observation, ingest_seq DESC);

CREATE INDEX idx_yy_image_metadata_evidence
    ON yy_image_metadata(evidence_id);

CREATE TABLE yy_image_search_docs (
    image_id TEXT PRIMARY KEY REFERENCES yy_images(id) ON DELETE CASCADE,
    evidence_id TEXT NOT NULL REFERENCES yy_evidence(id),
    evidence_revision INTEGER NOT NULL,
    scope TEXT NOT NULL,
    ingest_seq INTEGER NOT NULL,
    occurred_at INTEGER NOT NULL,
    external_id TEXT,
    observation_text TEXT NOT NULL DEFAULT '',
    caption_text TEXT NOT NULL DEFAULT '',
    updated_at INTEGER NOT NULL
);

CREATE INDEX idx_yy_image_search_docs_scope_seq
    ON yy_image_search_docs(scope, ingest_seq DESC);

CREATE INDEX idx_yy_image_search_docs_evidence
    ON yy_image_search_docs(evidence_id);

CREATE VIRTUAL TABLE yy_image_search_fts USING fts5(
    image_id UNINDEXED,
    scope UNINDEXED,
    observation_text,
    caption_text,
    tokenize='trigram'
);

CREATE TABLE yy_image_search_bigrams (
    scope TEXT NOT NULL,
    token TEXT NOT NULL,
    image_id TEXT NOT NULL REFERENCES yy_images(id) ON DELETE CASCADE,
    source_kind TEXT NOT NULL CHECK(source_kind IN ('observation', 'caption')),
    ingest_seq INTEGER NOT NULL,
    PRIMARY KEY (scope, token, image_id, source_kind)
);

CREATE INDEX idx_yy_image_search_bigrams_image
    ON yy_image_search_bigrams(image_id);

CREATE TABLE yy_image_index_backfill (
    id INTEGER PRIMARY KEY CHECK(id = 1),
    last_ingest_seq INTEGER NOT NULL DEFAULT 0,
    last_image_id TEXT NOT NULL DEFAULT '',
    processed_count INTEGER NOT NULL DEFAULT 0,
    completed INTEGER NOT NULL DEFAULT 0,
    updated_at INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE yy_turn_tool_events (
    id TEXT PRIMARY KEY,
    job_id TEXT NOT NULL,
    scope TEXT NOT NULL,
    round_no INTEGER NOT NULL,
    tool_name TEXT NOT NULL,
    status TEXT NOT NULL,
    source_kind TEXT,
    query_or_target TEXT NOT NULL DEFAULT '',
    hit_count INTEGER NOT NULL DEFAULT 0,
    duration_ms INTEGER,
    detail_json TEXT NOT NULL DEFAULT '{}',
    created_at INTEGER NOT NULL
);

CREATE INDEX idx_yy_turn_tool_events_job
    ON yy_turn_tool_events(job_id, created_at ASC);

CREATE INDEX idx_yy_turn_tool_events_scope
    ON yy_turn_tool_events(scope, created_at DESC);
