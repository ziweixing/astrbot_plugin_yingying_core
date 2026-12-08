CREATE TABLE yy_media_review_observations(
    id TEXT PRIMARY KEY,
    review_id TEXT NOT NULL REFERENCES yy_media_review_jobs(id),
    scope TEXT NOT NULL,
    segment_index INTEGER,
    start_ms INTEGER NOT NULL,
    end_ms INTEGER NOT NULL,
    visual_mode TEXT NOT NULL DEFAULT 'frames',
    frame_count INTEGER NOT NULL DEFAULT 0,
    crop_json TEXT NOT NULL DEFAULT '',
    video_include_audio INTEGER NOT NULL DEFAULT 0,
    question TEXT NOT NULL DEFAULT '',
    dedup_key TEXT NOT NULL UNIQUE,
    status TEXT NOT NULL CHECK(status IN ('observed','partial','failed','source_invalidated')),
    result_json TEXT NOT NULL DEFAULT '',
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL
);

CREATE INDEX idx_yy_media_review_obs_review_range ON yy_media_review_observations(review_id, status, start_ms, end_ms);
CREATE INDEX idx_yy_media_review_obs_scope ON yy_media_review_observations(scope, review_id, created_at);

ALTER TABLE yy_media_review_jobs ADD COLUMN desire_id TEXT REFERENCES yy_desires(id);
ALTER TABLE yy_media_review_jobs ADD COLUMN interest_task_id TEXT REFERENCES yy_tasks(id);
CREATE INDEX idx_yy_media_review_jobs_desire ON yy_media_review_jobs(desire_id, status, updated_at);
