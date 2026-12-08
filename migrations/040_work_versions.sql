CREATE TABLE yy_work_versions (
    work_id TEXT NOT NULL,
    version INTEGER NOT NULL CHECK (version > 0),
    task_id TEXT NOT NULL UNIQUE REFERENCES yy_tasks(id),
    evidence_id TEXT NOT NULL UNIQUE REFERENCES yy_evidence(id),
    scope TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    title TEXT NOT NULL,
    body TEXT NOT NULL,
    progress TEXT NOT NULL,
    next_intent TEXT NOT NULL,
    PRIMARY KEY (work_id, version)
);
