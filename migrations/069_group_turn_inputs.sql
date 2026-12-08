-- Capture actual group input routing without inferring membership from watermarks.
CREATE TABLE yy_group_turn_inputs (
    job_id TEXT PRIMARY KEY REFERENCES yy_jobs(id),
    entry_kind TEXT NOT NULL CHECK(entry_kind IN ('ordinary','continuation','direct','direct_at','direct_reply','direct_name','wait_recheck')),
    batch_id TEXT REFERENCES yy_group_batches(id),
    wait_job_id TEXT REFERENCES yy_jobs(id),
    decision_to_speak INTEGER CHECK(decision_to_speak = 1)
);
CREATE INDEX yy_group_turn_inputs_batch ON yy_group_turn_inputs(batch_id) WHERE batch_id IS NOT NULL;
CREATE INDEX yy_delivery_receipts_attempt_at ON yy_delivery_receipts(attempt_id,at);
