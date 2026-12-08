CREATE TABLE yy_knowledge_observations (
    call_id TEXT NOT NULL REFERENCES yy_model_calls(id),
    tool_call_id TEXT NOT NULL,
    job_id TEXT NOT NULL REFERENCES yy_jobs(id),
    scope TEXT NOT NULL,
    source_evidence_id TEXT NOT NULL REFERENCES yy_evidence(id),
    request_json TEXT NOT NULL,
    result_json TEXT NOT NULL,
    observed_at INTEGER NOT NULL,
    status TEXT NOT NULL CHECK(status IN ('active','redacted')),
    PRIMARY KEY(call_id,tool_call_id)
);
