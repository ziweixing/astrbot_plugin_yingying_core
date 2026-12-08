CREATE TABLE yy_channel_sessions (
    scope TEXT PRIMARY KEY REFERENCES yy_m3x_scopes(scope),
    session_origin TEXT NOT NULL,
    evidence_id TEXT NOT NULL REFERENCES yy_evidence(id),
    account_id TEXT NOT NULL REFERENCES yy_person_accounts(id),
    observed_at INTEGER NOT NULL
);
