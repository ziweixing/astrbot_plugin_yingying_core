CREATE TABLE yy_remote_proxy_sessions (
    id TEXT PRIMARY KEY,
    token_hash TEXT NOT NULL UNIQUE,
    task_id TEXT NOT NULL REFERENCES yy_tasks(id),
    scope TEXT NOT NULL,
    session_id TEXT NOT NULL UNIQUE,
    run_id TEXT NOT NULL,
    epoch INTEGER NOT NULL,
    fence INTEGER NOT NULL
);
CREATE TABLE yy_remote_model_calls (
    id TEXT PRIMARY KEY,
    task_id TEXT NOT NULL REFERENCES yy_tasks(id),
    remote_call_id TEXT NOT NULL,
    session_id TEXT NOT NULL REFERENCES yy_remote_proxy_sessions(id),
    request_digest TEXT NOT NULL,
    request_json TEXT NOT NULL,
    state TEXT NOT NULL CHECK(state IN ('prepared','invoking','completed','failed','unknown','redacted')),
    UNIQUE(task_id,remote_call_id)
);
CREATE TABLE yy_remote_tool_calls (
    id TEXT PRIMARY KEY,
    task_id TEXT NOT NULL REFERENCES yy_tasks(id),
    remote_call_id TEXT NOT NULL,
    session_id TEXT NOT NULL REFERENCES yy_remote_proxy_sessions(id),
    request_digest TEXT NOT NULL,
    result_json TEXT,
    state TEXT NOT NULL CHECK(state IN ('invoking','completed','failed','unknown','redacted')),
    UNIQUE(task_id,remote_call_id)
);
