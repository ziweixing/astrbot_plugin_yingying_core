CREATE TABLE yy_maintenance_recoveries (
    failed_job_id TEXT PRIMARY KEY REFERENCES yy_jobs(id),
    recovery_job_id TEXT NOT NULL UNIQUE REFERENCES yy_jobs(id),
    operator_id TEXT NOT NULL,
    command_id TEXT NOT NULL UNIQUE,
    created_at INTEGER NOT NULL
);
CREATE TABLE yy_maintenance_diagnostics (
    call_id TEXT PRIMARY KEY REFERENCES yy_model_calls(id),
    finish_reason TEXT,
    content_empty INTEGER NOT NULL CHECK(content_empty IN (0,1)),
    reasoning_tokens INTEGER CHECK(reasoning_tokens IS NULL OR reasoning_tokens >= 0),
    output_cap INTEGER NOT NULL CHECK(output_cap > 0)
);
