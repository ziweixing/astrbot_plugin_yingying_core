CREATE TABLE yy_person_weights (
    id TEXT PRIMARY KEY,
    revision INTEGER NOT NULL DEFAULT 1,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    subject_key TEXT NOT NULL UNIQUE,
    person_id TEXT REFERENCES yy_persons(id),
    score REAL NOT NULL CHECK (score >= 0.0 AND score <= 100.0),
    band TEXT NOT NULL CHECK (band IN ('stranger','acquaintance','familiar','close','intimate','imprint')),
    manual_score REAL CHECK (manual_score IS NULL OR (manual_score >= 0.0 AND manual_score <= 100.0)),
    manual_reason TEXT,
    stats_json TEXT NOT NULL DEFAULT '{}'
);

CREATE INDEX idx_yy_person_weights_person ON yy_person_weights(person_id);
CREATE INDEX idx_yy_person_weights_score ON yy_person_weights(score DESC);

CREATE TABLE yy_claim_lifecycle (
    claim_id TEXT PRIMARY KEY REFERENCES yy_claims(id),
    durability_tier TEXT NOT NULL DEFAULT 'normal' CHECK (durability_tier IN ('ephemeral','short','normal','durable','pinned')),
    open_loop INTEGER NOT NULL DEFAULT 0 CHECK (open_loop IN (0, 1)),
    expires_at INTEGER,
    resolved_at INTEGER,
    updated_at INTEGER NOT NULL
);

CREATE INDEX idx_yy_claim_lifecycle_open_loop ON yy_claim_lifecycle(open_loop, expires_at);
CREATE INDEX idx_yy_claims_scope_status_valid ON yy_claims(scope, status, valid_from DESC);
CREATE INDEX idx_yy_embeddings_scope_model ON yy_embeddings(scope, model_version, claim_id);
