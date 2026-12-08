CREATE TABLE yy_fixed_kb_gate (
    id TEXT PRIMARY KEY CHECK(id='knowledge'),
    revision INTEGER NOT NULL CHECK(revision >= 1),
    enabled INTEGER NOT NULL CHECK(enabled IN (0,1)),
    scope TEXT NOT NULL,
    batch_id TEXT REFERENCES yy_kb_batches(id),
    spec_digest TEXT NOT NULL
);
