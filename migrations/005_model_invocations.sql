ALTER TABLE yy_model_calls ADD COLUMN scope TEXT NOT NULL DEFAULT 'internal/yingying';
ALTER TABLE yy_model_calls ADD COLUMN request_digest TEXT;
ALTER TABLE yy_model_calls ADD COLUMN invocation_owner TEXT;
ALTER TABLE yy_model_calls ADD COLUMN invocation_deadline INTEGER;
ALTER TABLE yy_model_calls ADD COLUMN result_json TEXT;
ALTER TABLE yy_model_calls ADD COLUMN result_expires_at INTEGER;
ALTER TABLE yy_model_calls ADD COLUMN result_redacted INTEGER NOT NULL DEFAULT 0 CHECK(result_redacted IN (0,1));
ALTER TABLE yy_model_calls ADD COLUMN failure_code TEXT;
CREATE INDEX yy_model_calls_scope ON yy_model_calls(scope,result_expires_at);
