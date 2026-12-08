CREATE TABLE yy_rolling_summaries (
    scope TEXT PRIMARY KEY,
    revision INTEGER NOT NULL DEFAULT 1 CHECK(revision >= 1),
    watermark_seq INTEGER NOT NULL CHECK(watermark_seq >= 1),
    status TEXT NOT NULL CHECK(status IN ('active','stale','invalidated','disabled')),
    reason_code TEXT NOT NULL,
    summary_json TEXT NOT NULL,
    evidence_refs_json TEXT NOT NULL,
    source_count INTEGER NOT NULL DEFAULT 0 CHECK(source_count >= 0),
    expires_at INTEGER NOT NULL,
    last_error TEXT,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL
);

CREATE TABLE yy_rolling_summary_deps (
    scope TEXT NOT NULL REFERENCES yy_rolling_summaries(scope),
    evidence_id TEXT NOT NULL REFERENCES yy_evidence(id),
    evidence_revision INTEGER NOT NULL,
    PRIMARY KEY(scope, evidence_id)
);
CREATE INDEX yy_rolling_summary_deps_evidence ON yy_rolling_summary_deps(evidence_id);
