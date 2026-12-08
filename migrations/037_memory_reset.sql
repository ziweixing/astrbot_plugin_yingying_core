CREATE TABLE yy_memory_reset (
    id INTEGER PRIMARY KEY CHECK(id=1),
    command_id TEXT NOT NULL UNIQUE,
    cutoff_seq INTEGER NOT NULL CHECK(cutoff_seq>=0),
    completed_at INTEGER NOT NULL
);
