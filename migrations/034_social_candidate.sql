ALTER TABLE yy_task_candidates ADD COLUMN social_state TEXT NOT NULL DEFAULT 'pending' CHECK(social_state IN ('pending','queued','later','retained','offered'));
ALTER TABLE yy_task_candidates ADD COLUMN social_job_id TEXT REFERENCES yy_jobs(id);
ALTER TABLE yy_task_candidates ADD COLUMN social_source_id TEXT REFERENCES yy_evidence(id);
ALTER TABLE yy_task_candidates ADD COLUMN social_next_at INTEGER;
