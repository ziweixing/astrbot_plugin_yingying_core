CREATE TABLE yy_maintenance_requests (
    job_id TEXT PRIMARY KEY REFERENCES yy_jobs(id),
    scope TEXT NOT NULL,
    prepared_json TEXT NOT NULL,
    status TEXT NOT NULL CHECK(status IN ('active','redacted'))
);
CREATE TABLE yy_maintenance_sources (
    job_id TEXT NOT NULL REFERENCES yy_jobs(id),
    evidence_id TEXT NOT NULL REFERENCES yy_evidence(id),
    PRIMARY KEY(job_id,evidence_id)
);
CREATE INDEX yy_maintenance_sources_evidence ON yy_maintenance_sources(evidence_id);
