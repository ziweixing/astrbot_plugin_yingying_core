CREATE TABLE yy_input_routes (
    evidence_id TEXT PRIMARY KEY REFERENCES yy_evidence(id),
    directed INTEGER NOT NULL CHECK(directed IN (0,1))
);
CREATE TABLE yy_speech_admissions (
    speech_id TEXT PRIMARY KEY REFERENCES yy_speeches(id),
    scope TEXT NOT NULL,
    admitted_at INTEGER NOT NULL,
    after_ingest_seq INTEGER NOT NULL,
    day_key TEXT NOT NULL
);
CREATE INDEX yy_speech_admissions_scope_time ON yy_speech_admissions(scope,admitted_at);
