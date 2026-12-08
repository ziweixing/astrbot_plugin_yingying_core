CREATE UNIQUE INDEX yy_task_remote_run ON yy_tasks(remote_run_id) WHERE remote_run_id IS NOT NULL;
CREATE TABLE yy_task_dispatches (
    task_id TEXT PRIMARY KEY REFERENCES yy_tasks(id),
    outbox_id TEXT NOT NULL UNIQUE REFERENCES yy_outbox(id),
    executor_id TEXT NOT NULL,
    account_ref TEXT NOT NULL,
    account_identity TEXT NOT NULL,
    account_version INTEGER NOT NULL,
    capability_version INTEGER NOT NULL,
    submitted_at INTEGER NOT NULL
);
CREATE TABLE yy_task_events (
    task_id TEXT NOT NULL REFERENCES yy_tasks(id),
    event_id TEXT NOT NULL,
    seq INTEGER NOT NULL CHECK(seq>=1),
    digest TEXT NOT NULL,
    evidence_id TEXT NOT NULL REFERENCES yy_evidence(id),
    PRIMARY KEY(task_id,event_id),
    UNIQUE(task_id,seq)
);
CREATE TABLE yy_task_candidates (
    task_id TEXT PRIMARY KEY REFERENCES yy_tasks(id),
    evidence_id TEXT NOT NULL REFERENCES yy_evidence(id),
    state TEXT NOT NULL CHECK(state IN ('candidate','redacted'))
);
CREATE TABLE yy_evidence_dependencies (
    derived_evidence_id TEXT NOT NULL REFERENCES yy_evidence(id),
    source_evidence_id TEXT NOT NULL REFERENCES yy_evidence(id),
    source_revision INTEGER NOT NULL,
    PRIMARY KEY(derived_evidence_id,source_evidence_id),
    CHECK(derived_evidence_id!=source_evidence_id)
);
CREATE TABLE yy_task_controls (
    task_id TEXT PRIMARY KEY REFERENCES yy_tasks(id),
    next_poll_at INTEGER NOT NULL,
    cancel_id TEXT UNIQUE,
    cancel_status TEXT CHECK(cancel_status IN ('prepared','requested','acknowledged','unsupported','unknown'))
);
