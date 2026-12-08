CREATE TABLE yy_grants (
    id TEXT PRIMARY KEY,
    revision INTEGER NOT NULL CHECK(revision>=1),
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    principal TEXT NOT NULL,
    capability_id TEXT NOT NULL,
    account_ref TEXT NOT NULL,
    account_identity TEXT NOT NULL,
    account_version INTEGER NOT NULL CHECK(account_version>=1),
    target_constraint TEXT NOT NULL,
    actions_json TEXT NOT NULL,
    budget_json TEXT NOT NULL,
    expires_at INTEGER,
    revoked_at INTEGER,
    mode TEXT NOT NULL CHECK(mode IN ('autonomous','approval'))
);
