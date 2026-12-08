CREATE TABLE yy_schema_migrations (
    version INTEGER PRIMARY KEY,
    checksum TEXT NOT NULL,
    applied_at INTEGER NOT NULL
);
CREATE TABLE yy_commands (
    command_id TEXT PRIMARY KEY,
    payload_hash TEXT NOT NULL,
    result_json TEXT NOT NULL
);
CREATE TABLE yy_audit (
    id TEXT PRIMARY KEY,
    trace_id TEXT NOT NULL,
    entity_kind TEXT NOT NULL,
    entity_id TEXT NOT NULL,
    from_state TEXT,
    to_state TEXT,
    reason_code TEXT NOT NULL,
    actor TEXT NOT NULL,
    at INTEGER NOT NULL,
    payload_digest TEXT NOT NULL
);
CREATE TRIGGER yy_audit_no_update BEFORE UPDATE ON yy_audit
BEGIN SELECT RAISE(ABORT, 'audit is append only'); END;
CREATE TRIGGER yy_audit_no_delete BEFORE DELETE ON yy_audit
BEGIN SELECT RAISE(ABORT, 'audit is append only'); END;
