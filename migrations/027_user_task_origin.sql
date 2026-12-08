-- Rebuild only the parent CHECK; child references keep the yy_tasks name.
CREATE TABLE yy_tasks_new (
    id TEXT PRIMARY KEY,
    revision INTEGER NOT NULL CHECK(revision>=1),
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    origin TEXT NOT NULL CHECK(origin IN ('desire','commitment','user_request')),
    origin_id TEXT NOT NULL,
    scope TEXT NOT NULL,
    goal TEXT NOT NULL,
    spec_json TEXT NOT NULL,
    spec_digest TEXT NOT NULL,
    state TEXT NOT NULL CHECK(state IN ('proposed','ready','blocked_policy','blocked_budget','awaiting_approval','cancelled','expired','running','verifying','blocked_external','uncertain','failed','cancelling','succeeded')),
    priority INTEGER NOT NULL,
    deadline_at INTEGER NOT NULL,
    cancel_requested_at INTEGER,
    remote_run_id TEXT,
    remote_cursor INTEGER NOT NULL DEFAULT 0,
    fence INTEGER NOT NULL DEFAULT 0,
    source_invalidated INTEGER NOT NULL DEFAULT 0 CHECK(source_invalidated IN (0,1))
);
INSERT INTO yy_tasks_new SELECT * FROM yy_tasks;
DROP TABLE yy_tasks;
ALTER TABLE yy_tasks_new RENAME TO yy_tasks;
CREATE INDEX yy_tasks_due ON yy_tasks(state,deadline_at);
CREATE UNIQUE INDEX yy_tasks_active_origin ON yy_tasks(origin,origin_id) WHERE state IN ('ready','running','verifying','blocked_external','uncertain','cancelling');
CREATE TABLE yy_user_task_requests (
    id TEXT PRIMARY KEY,
    revision INTEGER NOT NULL CHECK(revision>=1),
    scope TEXT NOT NULL,
    requester_id TEXT NOT NULL,
    recipient_external_id TEXT NOT NULL,
    source_evidence_id TEXT NOT NULL UNIQUE REFERENCES yy_evidence(id),
    target_bvid TEXT NOT NULL,
    state TEXT NOT NULL CHECK(state IN ('ready','active','cancelled','redacted')),
    active_task_id TEXT REFERENCES yy_tasks(id),
    source_invalidated INTEGER NOT NULL DEFAULT 0 CHECK(source_invalidated IN (0,1)),
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL
);
CREATE INDEX yy_user_task_requests_owner ON yy_user_task_requests(scope,requester_id,created_at);
CREATE TABLE yy_user_task_delivery (
    task_id TEXT PRIMARY KEY REFERENCES yy_tasks(id),
    speech_id TEXT NOT NULL UNIQUE REFERENCES yy_speeches(id),
    scope TEXT NOT NULL,
    recipient_external_id TEXT NOT NULL
);
