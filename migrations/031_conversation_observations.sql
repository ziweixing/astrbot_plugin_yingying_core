CREATE TABLE yy_message_observations (
    evidence_id TEXT PRIMARY KEY REFERENCES yy_evidence(id),
    platform TEXT NOT NULL,
    adapter TEXT,
    display_name TEXT,
    reply_to TEXT,
    reply_to_self INTEGER NOT NULL DEFAULT 0 CHECK(reply_to_self IN (0,1))
);
