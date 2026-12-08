CREATE TABLE yy_payloads (
    id TEXT PRIMARY KEY,
    revision INTEGER NOT NULL CHECK(revision>=1),
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    scope TEXT NOT NULL,
    owner_evidence_id TEXT NOT NULL REFERENCES yy_evidence(id),
    text TEXT NOT NULL,
    digest TEXT NOT NULL,
    status TEXT NOT NULL CHECK(status IN ('active','redacted'))
);
CREATE INDEX yy_payloads_owner ON yy_payloads(owner_evidence_id,status);
