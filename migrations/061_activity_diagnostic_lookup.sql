CREATE INDEX IF NOT EXISTS idx_yy_model_calls_root_created_id
    ON yy_model_calls(root_task_id, created_at, id);
