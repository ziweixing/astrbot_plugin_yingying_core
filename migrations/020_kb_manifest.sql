CREATE TABLE yy_kb_manifest (
    id TEXT PRIMARY KEY,
    revision INTEGER NOT NULL CHECK(revision>=1),
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    entry_id TEXT NOT NULL,
    domain TEXT NOT NULL,
    doc_ref TEXT NOT NULL,
    source_ref TEXT NOT NULL,
    version TEXT NOT NULL,
    story_time TEXT,
    revealed_at INTEGER,
    ingested_at INTEGER NOT NULL,
    viewpoint TEXT NOT NULL,
    status TEXT NOT NULL CHECK(status IN ('staged','active','superseded')),
    supersedes_id TEXT REFERENCES yy_kb_manifest(id),
    digest TEXT NOT NULL,
    UNIQUE(entry_id,version)
);
CREATE TABLE yy_kb_batches (
    id TEXT PRIMARY KEY,
    index_ref TEXT NOT NULL,
    digest TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    state TEXT NOT NULL CHECK(state IN ('staged','active','superseded'))
);
CREATE TABLE yy_kb_batch_entries (
    batch_id TEXT NOT NULL REFERENCES yy_kb_batches(id),
    manifest_id TEXT NOT NULL REFERENCES yy_kb_manifest(id),
    PRIMARY KEY(batch_id,manifest_id)
);
CREATE TABLE yy_kb_state (
    id TEXT PRIMARY KEY CHECK(id='knowledge'),
    revision INTEGER NOT NULL CHECK(revision>=1),
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    active_batch_id TEXT NOT NULL REFERENCES yy_kb_batches(id)
);
