CREATE TABLE yy_tasks (
    id TEXT PRIMARY KEY,
    revision INTEGER NOT NULL CHECK(revision>=1),
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    origin TEXT NOT NULL CHECK(origin IN ('desire','commitment')),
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
CREATE INDEX yy_tasks_due ON yy_tasks(state,deadline_at);
CREATE UNIQUE INDEX yy_tasks_active_origin ON yy_tasks(origin,origin_id) WHERE state IN ('ready','running','verifying','blocked_external','uncertain','cancelling');
CREATE TABLE yy_task_steps (
    task_id TEXT NOT NULL REFERENCES yy_tasks(id),
    step_no INTEGER NOT NULL,
    capability_id TEXT NOT NULL,
    state TEXT NOT NULL,
    operation_id TEXT,
    result_ref TEXT,
    PRIMARY KEY(task_id,step_no)
);
