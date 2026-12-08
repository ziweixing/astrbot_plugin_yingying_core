CREATE TABLE yy_self_experiences (
    id TEXT PRIMARY KEY,
    revision INTEGER NOT NULL DEFAULT 1,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    scope TEXT NOT NULL,
    topic_key TEXT NOT NULL,
    text TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'active' CHECK (status IN ('active','stale','redacted')),
    source_evidence_ids_json TEXT NOT NULL
);

CREATE INDEX idx_yy_self_experiences_status_updated ON yy_self_experiences(status, updated_at DESC);
CREATE INDEX idx_yy_self_experiences_scope_topic ON yy_self_experiences(scope, topic_key, status);

CREATE TABLE yy_self_experience_deps (
    experience_id TEXT NOT NULL REFERENCES yy_self_experiences(id),
    evidence_id TEXT NOT NULL REFERENCES yy_evidence(id),
    evidence_revision INTEGER NOT NULL,
    PRIMARY KEY (experience_id, evidence_id)
);

CREATE INDEX idx_yy_self_experience_deps_ev ON yy_self_experience_deps(evidence_id);

CREATE TABLE yy_speech_self_experiences (
    speech_id TEXT NOT NULL REFERENCES yy_speeches(id),
    experience_id TEXT NOT NULL REFERENCES yy_self_experiences(id),
    experience_revision INTEGER NOT NULL,
    PRIMARY KEY (speech_id, experience_id)
);

CREATE TABLE yy_maintenance_drain_state (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    last_run_at INTEGER NOT NULL DEFAULT 0,
    last_scope TEXT,
    rotated_count INTEGER NOT NULL DEFAULT 0,
    updated_at INTEGER NOT NULL DEFAULT 0
);
