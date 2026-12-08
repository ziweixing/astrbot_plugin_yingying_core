CREATE TABLE yy_images (
    id TEXT PRIMARY KEY,
    evidence_id TEXT NOT NULL REFERENCES yy_evidence(id),
    position INTEGER NOT NULL CHECK(position >= 0),
    origin_json TEXT NOT NULL,
    original BLOB,
    digest TEXT,
    observations_json TEXT NOT NULL DEFAULT '{}',
    UNIQUE(evidence_id, position)
);
