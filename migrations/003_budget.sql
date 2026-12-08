CREATE TABLE yy_budget_buckets (
    period_key TEXT NOT NULL,
    category TEXT NOT NULL,
    unit TEXT NOT NULL CHECK(unit IN ('tokens')),
    limit_value INTEGER CHECK(limit_value IS NULL OR limit_value >= 0),
    settled INTEGER NOT NULL DEFAULT 0 CHECK(settled >= 0),
    reserved INTEGER NOT NULL DEFAULT 0 CHECK(reserved >= 0),
    PRIMARY KEY(period_key,category,unit)
);
CREATE TABLE yy_model_calls (
    id TEXT PRIMARY KEY,
    revision INTEGER NOT NULL CHECK(revision >= 1),
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    root_task_id TEXT NOT NULL,
    purpose TEXT NOT NULL,
    profile TEXT NOT NULL,
    provider_id TEXT NOT NULL,
    model_requested TEXT NOT NULL,
    model_returned TEXT,
    state TEXT NOT NULL CHECK(state IN ('open','completed','failed','unknown')),
    usage_json TEXT NOT NULL,
    started_at INTEGER NOT NULL,
    ended_at INTEGER
);
CREATE TABLE yy_reservations (
    id TEXT PRIMARY KEY,
    revision INTEGER NOT NULL CHECK(revision >= 1),
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    bucket_refs_json TEXT NOT NULL,
    owner_id TEXT NOT NULL,
    amount INTEGER NOT NULL CHECK(amount >= 0),
    state TEXT NOT NULL CHECK(state IN ('reserved','settled','unknown','released')),
    expires_at INTEGER NOT NULL,
    settled_amount INTEGER CHECK(settled_amount IS NULL OR settled_amount >= 0)
);
CREATE TABLE yy_call_attempts (
    id TEXT PRIMARY KEY,
    revision INTEGER NOT NULL CHECK(revision >= 1),
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    call_id TEXT NOT NULL REFERENCES yy_model_calls(id),
    attempt_no INTEGER NOT NULL CHECK(attempt_no >= 1),
    state TEXT NOT NULL CHECK(state IN ('reserved','settled','unknown')),
    reservation_id TEXT NOT NULL UNIQUE REFERENCES yy_reservations(id),
    request_digest TEXT NOT NULL,
    input_est INTEGER NOT NULL CHECK(input_est >= 0),
    output_cap INTEGER NOT NULL CHECK(output_cap > 0),
    actual_usage_json TEXT,
    UNIQUE(call_id,attempt_no)
);
