CREATE TABLE yy_core_alerts (
    id TEXT PRIMARY KEY,
    category TEXT NOT NULL,
    cause_key TEXT NOT NULL,
    state_digest TEXT NOT NULL,
    event_json TEXT NOT NULL,
    active INTEGER NOT NULL CHECK(active IN (0,1)),
    scope TEXT,
    urgent INTEGER NOT NULL CHECK(urgent IN (0,1)),
    speech_id TEXT UNIQUE REFERENCES yy_speeches(id),
    created_at INTEGER NOT NULL,
    UNIQUE(category,cause_key,state_digest)
);
CREATE TABLE yy_urgent_admissions (
    speech_id TEXT PRIMARY KEY REFERENCES yy_speeches(id),
    scope TEXT NOT NULL,
    admitted_at INTEGER NOT NULL
);
CREATE INDEX yy_urgent_window ON yy_urgent_admissions(admitted_at,scope);
