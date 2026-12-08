CREATE TABLE yy_work_publications (
    work_id TEXT NOT NULL,
    version INTEGER NOT NULL,
    target_scope TEXT NOT NULL,
    status TEXT NOT NULL CHECK(status IN ('published','revoked')),
    published_at INTEGER NOT NULL,
    revoked_at INTEGER,
    revision INTEGER NOT NULL DEFAULT 1 CHECK(revision>=1),
    PRIMARY KEY(work_id, version, target_scope)
);
CREATE INDEX yy_work_publications_target_idx ON yy_work_publications(target_scope, status, published_at);

CREATE TABLE yy_speech_work_dependencies (
    speech_id TEXT PRIMARY KEY REFERENCES yy_speeches(id),
    scope TEXT NOT NULL,
    work_id TEXT NOT NULL,
    version INTEGER NOT NULL,
    publication_revision INTEGER
);

CREATE TABLE yy_share_followups (
    speech_id TEXT PRIMARY KEY REFERENCES yy_speeches(id),
    task_id TEXT NOT NULL,
    source_evidence_id TEXT NOT NULL,
    source_version INTEGER NOT NULL DEFAULT 1,
    scope TEXT NOT NULL,
    mode TEXT NOT NULL CHECK(mode IN ('attach','independent')),
    state TEXT NOT NULL CHECK(state IN ('awaiting_reply','engaged','closed_no_followup','closed_revoked','closed_expired')),
    reason_code TEXT NOT NULL,
    sent_seq INTEGER NOT NULL DEFAULT 0,
    expires_at INTEGER NOT NULL,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL
);
CREATE INDEX yy_share_followups_scope_idx ON yy_share_followups(scope, state, updated_at);
