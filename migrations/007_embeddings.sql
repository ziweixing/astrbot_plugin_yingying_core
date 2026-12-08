CREATE TABLE yy_embeddings (
    id TEXT PRIMARY KEY,
    revision INTEGER NOT NULL CHECK(revision>=1),
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    scope TEXT NOT NULL,
    claim_id TEXT NOT NULL REFERENCES yy_claims(id),
    claim_revision INTEGER NOT NULL,
    model_version TEXT NOT NULL,
    content_digest TEXT NOT NULL,
    dim INTEGER NOT NULL CHECK(dim>0 AND dim<=4096),
    vector BLOB NOT NULL,
    UNIQUE(claim_id,model_version)
);
CREATE INDEX yy_embeddings_scope ON yy_embeddings(scope,model_version);
