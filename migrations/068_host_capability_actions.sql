CREATE TABLE yy_host_capability_actions (
    id TEXT PRIMARY KEY,
    stable_key TEXT NOT NULL UNIQUE,
    job_id TEXT NOT NULL,
    scope TEXT NOT NULL,
    source_evidence_id TEXT NOT NULL,
    source_external_id TEXT NOT NULL,
    capability_kind TEXT NOT NULL CHECK(capability_kind IN ('llm_tool','command','qqadmin_recall')),
    plugin_name TEXT NOT NULL DEFAULT '',
    target_name TEXT NOT NULL,
    handler_full_name TEXT NOT NULL DEFAULT '',
    is_write_op INTEGER NOT NULL DEFAULT 0 CHECK(is_write_op IN (0,1)),
    runtime_boot_id TEXT NOT NULL,
    state TEXT NOT NULL CHECK(state IN ('planned','running','succeeded','permission_denied','failed','uncertain','event_unavailable','blocked','not_executable')),
    reason_code TEXT NOT NULL DEFAULT '',
    plugin_replied INTEGER NOT NULL DEFAULT 0 CHECK(plugin_replied IN (0,1)),
    plugin_stopped INTEGER NOT NULL DEFAULT 0 CHECK(plugin_stopped IN (0,1)),
    receipt_json TEXT,
    duration_ms INTEGER NOT NULL DEFAULT 0 CHECK(duration_ms >= 0),
    detail_json TEXT NOT NULL DEFAULT '{}',
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    expires_at INTEGER NOT NULL
);

CREATE INDEX idx_yy_host_cap_actions_job
    ON yy_host_capability_actions(job_id, created_at ASC);

CREATE INDEX idx_yy_host_cap_actions_scope
    ON yy_host_capability_actions(scope, created_at DESC);
