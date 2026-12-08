ALTER TABLE yy_message_observations ADD COLUMN onebot_friend INTEGER NOT NULL DEFAULT 0 CHECK(onebot_friend IN (0,1));

CREATE TABLE yy_social_shares (
    speech_id TEXT PRIMARY KEY REFERENCES yy_speeches(id),
    job_id TEXT NOT NULL UNIQUE REFERENCES yy_jobs(id),
    result_evidence_id TEXT NOT NULL REFERENCES yy_evidence(id),
    result_revision INTEGER NOT NULL CHECK(result_revision>=1),
    target_evidence_id TEXT NOT NULL REFERENCES yy_evidence(id)
);
CREATE INDEX yy_social_shares_result ON yy_social_shares(result_evidence_id);

