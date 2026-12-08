CREATE TABLE yy_persons (
    id TEXT PRIMARY KEY,
    created_at INTEGER NOT NULL
);
CREATE TABLE yy_person_accounts (
    id TEXT PRIMARY KEY,
    platform_type TEXT NOT NULL,
    platform_instance TEXT NOT NULL,
    application_id TEXT NOT NULL,
    subject_type TEXT NOT NULL,
    subject_scope TEXT NOT NULL,
    external_id TEXT NOT NULL,
    revision INTEGER NOT NULL CHECK(revision >= 1),
    person_id TEXT REFERENCES yy_persons(id),
    UNIQUE(platform_type,platform_instance,application_id,subject_type,subject_scope,external_id)
);
CREATE TABLE yy_person_binding_audit (
    id TEXT PRIMARY KEY,
    account_id TEXT NOT NULL REFERENCES yy_person_accounts(id),
    revision INTEGER NOT NULL,
    old_person_id TEXT,
    new_person_id TEXT,
    operator TEXT NOT NULL,
    source TEXT NOT NULL,
    verification_ref TEXT NOT NULL,
    at INTEGER NOT NULL
);
CREATE TRIGGER yy_person_binding_audit_no_update BEFORE UPDATE ON yy_person_binding_audit
BEGIN SELECT RAISE(ABORT, 'binding audit is append only'); END;
CREATE TRIGGER yy_person_binding_audit_no_delete BEFORE DELETE ON yy_person_binding_audit
BEGIN SELECT RAISE(ABORT, 'binding audit is append only'); END;
CREATE TABLE yy_m3x_scopes (
    scope TEXT PRIMARY KEY,
    platform_type TEXT NOT NULL,
    platform_instance TEXT NOT NULL,
    application_id TEXT NOT NULL,
    binding_revision INTEGER NOT NULL,
    mode TEXT NOT NULL CHECK(mode IN ('blocked','fixture'))
);
CREATE TABLE yy_m3x_routes (
    evidence_id TEXT PRIMARY KEY REFERENCES yy_evidence(id),
    scope TEXT NOT NULL REFERENCES yy_m3x_scopes(scope),
    account_id TEXT NOT NULL REFERENCES yy_person_accounts(id),
    binding_revision INTEGER NOT NULL,
    source_id TEXT NOT NULL,
    target TEXT NOT NULL,
    reply_mode TEXT NOT NULL CHECK(reply_mode='passive'),
    deadline INTEGER,
    route_revision INTEGER NOT NULL
);
CREATE TABLE yy_m3x_request_identity (
    job_id TEXT PRIMARY KEY REFERENCES yy_jobs(id),
    scope TEXT NOT NULL,
    account_id TEXT NOT NULL REFERENCES yy_person_accounts(id),
    revision INTEGER NOT NULL,
    person_id TEXT REFERENCES yy_persons(id)
);
CREATE TABLE yy_m3x_speech_identity (
    speech_id TEXT PRIMARY KEY REFERENCES yy_speeches(id),
    scope TEXT NOT NULL,
    account_id TEXT NOT NULL REFERENCES yy_person_accounts(id),
    revision INTEGER NOT NULL,
    person_id TEXT REFERENCES yy_persons(id)
);
