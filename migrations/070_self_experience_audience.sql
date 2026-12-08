ALTER TABLE yy_self_experiences ADD COLUMN cross_scope INTEGER NOT NULL DEFAULT 0 CHECK (cross_scope IN (0,1));

CREATE TABLE yy_model_self_experiences (
    call_id TEXT NOT NULL REFERENCES yy_model_calls(id),
    experience_id TEXT NOT NULL REFERENCES yy_self_experiences(id),
    experience_revision INTEGER NOT NULL,
    PRIMARY KEY (call_id, experience_id)
);

CREATE INDEX idx_yy_model_self_experiences_experience ON yy_model_self_experiences(experience_id);
