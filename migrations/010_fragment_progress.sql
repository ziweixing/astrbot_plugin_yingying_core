CREATE TABLE yy_fragment_progress (
    evidence_id TEXT PRIMARY KEY REFERENCES yy_evidence(id),
    scope TEXT NOT NULL,
    source_revision INTEGER NOT NULL,
    revision INTEGER NOT NULL CHECK(revision>=1),
    component INTEGER NOT NULL,
    offset INTEGER NOT NULL CHECK(offset>=0),
    complete INTEGER NOT NULL CHECK(complete IN (0,1))
);
