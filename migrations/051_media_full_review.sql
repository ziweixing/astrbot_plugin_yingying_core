CREATE TABLE yy_media_review_jobs(
    id TEXT PRIMARY KEY,
    revision INTEGER NOT NULL CHECK(revision >= 1),
    scope TEXT NOT NULL,
    account_id TEXT NOT NULL DEFAULT '',
    source_evidence_id TEXT NOT NULL REFERENCES yy_evidence(id),
    source_evidence_revision INTEGER NOT NULL CHECK(source_evidence_revision >= 1),
    media_platform TEXT NOT NULL,
    media_key TEXT NOT NULL,
    media_version TEXT NOT NULL DEFAULT '',
    request_text TEXT NOT NULL DEFAULT '',
    mode TEXT NOT NULL CHECK(mode IN ('full','range')),
    target_start_ms INTEGER NOT NULL DEFAULT 0,
    target_end_ms INTEGER,
    duration_ms INTEGER,
    window_ms INTEGER NOT NULL DEFAULT 20000,
    detect_hard_subtitles INTEGER NOT NULL DEFAULT 0,
    status TEXT NOT NULL CHECK(status IN ('queued','running','paused','complete','partial','failed','cancelled','source_invalidated')),
    reason_code TEXT NOT NULL DEFAULT '',
    dedup_key TEXT NOT NULL UNIQUE,
    plan_version TEXT NOT NULL DEFAULT 'v1',
    coverage_json TEXT NOT NULL DEFAULT '{}',
    synthesis_json TEXT NOT NULL DEFAULT '',
    notify_on_complete INTEGER NOT NULL DEFAULT 0,
    notified_speech_id TEXT REFERENCES yy_speeches(id),
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL
);

CREATE INDEX idx_yy_media_review_jobs_scope_status ON yy_media_review_jobs(scope, status, updated_at);
CREATE INDEX idx_yy_media_review_jobs_source ON yy_media_review_jobs(source_evidence_id, status);

CREATE TABLE yy_media_review_segments(
    id TEXT PRIMARY KEY,
    review_id TEXT NOT NULL REFERENCES yy_media_review_jobs(id),
    segment_index INTEGER NOT NULL CHECK(segment_index >= 0),
    stable_key TEXT NOT NULL UNIQUE,
    start_ms INTEGER NOT NULL,
    end_ms INTEGER NOT NULL,
    fetch_start_ms INTEGER NOT NULL,
    fetch_end_ms INTEGER NOT NULL,
    frame_count INTEGER NOT NULL,
    status TEXT NOT NULL CHECK(status IN ('pending','running','observed','failed','timeout','skipped','source_invalidated')),
    attempts INTEGER NOT NULL DEFAULT 0,
    next_retry_at INTEGER,
    error_code TEXT NOT NULL DEFAULT '',
    tracks_json TEXT NOT NULL DEFAULT '{}',
    result_json TEXT NOT NULL DEFAULT '',
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL
);

CREATE INDEX idx_yy_media_review_segs_review_status ON yy_media_review_segments(review_id, status, segment_index);
