CREATE TABLE yy_group_expressions (
    id TEXT PRIMARY KEY,
    scope TEXT NOT NULL,
    kind TEXT NOT NULL CHECK(kind IN ('glossary','phrase')),
    term TEXT NOT NULL,
    meaning TEXT NOT NULL,
    scene TEXT NOT NULL DEFAULT 'general',
    source_evidence_id TEXT REFERENCES yy_evidence(id),
    status TEXT NOT NULL CHECK(status IN ('active','revoked','source_invalidated')),
    curated_by TEXT NOT NULL DEFAULT 'admin',
    revision INTEGER NOT NULL DEFAULT 1 CHECK(revision>=1),
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL
);
CREATE INDEX yy_group_expressions_scope_idx ON yy_group_expressions(scope, status, kind, updated_at);

CREATE TABLE yy_reminder_drafts (
    id TEXT PRIMARY KEY,
    scope TEXT NOT NULL,
    requester_id TEXT NOT NULL,
    recipient_external_id TEXT NOT NULL,
    source_evidence_id TEXT NOT NULL REFERENCES yy_evidence(id),
    latest_evidence_id TEXT NOT NULL REFERENCES yy_evidence(id),
    body TEXT NOT NULL,
    due_at INTEGER,
    timezone TEXT NOT NULL,
    state TEXT NOT NULL CHECK(state IN ('awaiting_time','pending_confirm','confirmed','cancelled','expired','source_invalidated')),
    reminder_id TEXT REFERENCES yy_reminders(id),
    revision INTEGER NOT NULL DEFAULT 1 CHECK(revision>=1),
    expires_at INTEGER NOT NULL,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL
);
CREATE INDEX yy_reminder_drafts_scope_requester_idx ON yy_reminder_drafts(scope, requester_id, state, updated_at);

CREATE TABLE yy_memory_management_audit (
    id TEXT PRIMARY KEY,
    claim_id TEXT NOT NULL REFERENCES yy_claims(id),
    operation TEXT NOT NULL CHECK(operation IN ('correct','revoke')),
    old_value_json TEXT NOT NULL,
    new_value_json TEXT NOT NULL,
    old_status TEXT NOT NULL,
    new_status TEXT NOT NULL,
    operator TEXT NOT NULL,
    source TEXT NOT NULL,
    verification_ref TEXT NOT NULL,
    at INTEGER NOT NULL
);
CREATE INDEX yy_memory_management_audit_claim_idx ON yy_memory_management_audit(claim_id, at DESC);
CREATE TRIGGER yy_memory_management_audit_no_update BEFORE UPDATE ON yy_memory_management_audit
BEGIN SELECT RAISE(ABORT, 'memory management audit is append only'); END;
CREATE TRIGGER yy_memory_management_audit_no_delete BEFORE DELETE ON yy_memory_management_audit
BEGIN SELECT RAISE(ABORT, 'memory management audit is append only'); END;
