CREATE TABLE yy_call_attempts_new (
    id TEXT PRIMARY KEY,
    revision INTEGER NOT NULL CHECK(revision >= 1),
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    call_id TEXT NOT NULL REFERENCES yy_model_calls(id),
    attempt_no INTEGER NOT NULL CHECK(attempt_no >= 1),
    state TEXT NOT NULL CHECK(state IN ('reserved','settled','unknown')),
    reservation_id TEXT NOT NULL UNIQUE REFERENCES yy_reservations(id),
    request_digest TEXT NOT NULL,
    input_est INTEGER NOT NULL CHECK(input_est >= 0),
    output_cap INTEGER CHECK(output_cap IS NULL OR output_cap > 0),
    actual_usage_json TEXT,
    UNIQUE(call_id,attempt_no)
);
INSERT INTO yy_call_attempts_new SELECT * FROM yy_call_attempts;
DROP TABLE yy_call_attempts;
ALTER TABLE yy_call_attempts_new RENAME TO yy_call_attempts;
CREATE TABLE yy_maintenance_diagnostics_new (
    call_id TEXT PRIMARY KEY REFERENCES yy_model_calls(id),
    finish_reason TEXT,
    content_empty INTEGER NOT NULL CHECK(content_empty IN (0,1)),
    reasoning_tokens INTEGER CHECK(reasoning_tokens IS NULL OR reasoning_tokens >= 0),
    output_cap INTEGER CHECK(output_cap IS NULL OR output_cap > 0)
);
INSERT INTO yy_maintenance_diagnostics_new SELECT * FROM yy_maintenance_diagnostics;
DROP TABLE yy_maintenance_diagnostics;
ALTER TABLE yy_maintenance_diagnostics_new RENAME TO yy_maintenance_diagnostics;
