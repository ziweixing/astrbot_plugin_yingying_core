CREATE TABLE yy_claims (
    id TEXT PRIMARY KEY,
    revision INTEGER NOT NULL CHECK(revision>=1),
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    scope TEXT NOT NULL,
    visibility TEXT NOT NULL CHECK(visibility IN ('internal','scope','public')),
    subject_id TEXT NOT NULL,
    aspect TEXT NOT NULL,
    condition_key TEXT NOT NULL,
    value_json TEXT NOT NULL,
    epistemic TEXT NOT NULL CHECK(epistemic IN ('observed','reported','inferred','canon','fiction','derived')),
    status TEXT NOT NULL CHECK(status IN ('active','disputed','superseded','redacted','archived')),
    valid_from INTEGER NOT NULL,
    valid_to INTEGER,
    supersedes_id TEXT REFERENCES yy_claims(id),
    root_support_count INTEGER NOT NULL CHECK(root_support_count>=0),
    last_cue_at INTEGER NOT NULL,
    salience INTEGER NOT NULL CHECK(salience BETWEEN 0 AND 100)
);
CREATE INDEX yy_claims_scope_subject ON yy_claims(scope,subject_id,aspect,status);
CREATE TABLE yy_evidence_links (
    owner_kind TEXT NOT NULL,
    owner_id TEXT NOT NULL,
    evidence_id TEXT NOT NULL REFERENCES yy_evidence(id),
    relation TEXT NOT NULL,
    PRIMARY KEY(owner_kind,owner_id,evidence_id)
);
CREATE TABLE yy_claim_links (
    from_claim TEXT NOT NULL REFERENCES yy_claims(id),
    to_claim TEXT NOT NULL REFERENCES yy_claims(id),
    relation TEXT NOT NULL CHECK(relation IN ('supports','contradicts','supersedes')),
    PRIMARY KEY(from_claim,to_claim,relation),
    CHECK(from_claim!=to_claim)
);
CREATE TABLE yy_memory_watermarks (
    id TEXT PRIMARY KEY,
    revision INTEGER NOT NULL CHECK(revision>=1),
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    scope TEXT NOT NULL UNIQUE,
    through_at INTEGER NOT NULL,
    through_id TEXT NOT NULL REFERENCES yy_evidence(id),
    through_seq INTEGER NOT NULL
);
CREATE TABLE yy_projections (
    id TEXT PRIMARY KEY,
    revision INTEGER NOT NULL CHECK(revision>=1),
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    kind TEXT NOT NULL CHECK(kind IN ('self','relationship','role','summary','diary')),
    scope TEXT NOT NULL,
    visibility TEXT NOT NULL CHECK(visibility IN ('internal','scope','public')),
    subject_id TEXT NOT NULL,
    text TEXT NOT NULL,
    input_watermark TEXT NOT NULL,
    input_digest TEXT NOT NULL,
    source_revision INTEGER NOT NULL,
    status TEXT NOT NULL CHECK(status IN ('active','stale','redacted')),
    UNIQUE(kind,scope,subject_id,source_revision)
);
CREATE TABLE yy_projection_dependencies (
    projection_id TEXT NOT NULL REFERENCES yy_projections(id),
    source_kind TEXT NOT NULL,
    source_id TEXT NOT NULL,
    source_revision INTEGER NOT NULL,
    PRIMARY KEY(projection_id,source_kind,source_id,source_revision)
);
CREATE TABLE yy_deletions (
    evidence_id TEXT PRIMARY KEY REFERENCES yy_evidence(id),
    scope TEXT NOT NULL,
    deleted_at INTEGER NOT NULL
);
