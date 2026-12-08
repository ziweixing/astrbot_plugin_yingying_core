ALTER TABLE yy_evidence ADD COLUMN priority_hint INTEGER NOT NULL DEFAULT 0 CHECK(priority_hint IN (0,1));
CREATE TABLE yy_consolidation_state (
    id TEXT PRIMARY KEY,
    revision INTEGER NOT NULL CHECK(revision>=1),
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    scope TEXT NOT NULL UNIQUE,
    last_processed_at INTEGER NOT NULL
);
CREATE TABLE yy_memory_proposals (
    id TEXT PRIMARY KEY,
    revision INTEGER NOT NULL CHECK(revision>=1),
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    scope TEXT NOT NULL,
    kind TEXT NOT NULL CHECK(kind IN ('episode','desire')),
    text TEXT NOT NULL,
    actor_keys_json TEXT NOT NULL,
    source_refs_json TEXT NOT NULL,
    state TEXT NOT NULL CHECK(state IN ('candidate','consumed','redacted')),
    batch_command_id TEXT NOT NULL,
    ordinal INTEGER NOT NULL,
    UNIQUE(batch_command_id,kind,ordinal)
);
