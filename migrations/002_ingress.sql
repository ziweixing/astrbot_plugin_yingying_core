CREATE TABLE yy_evidence (
    id TEXT PRIMARY KEY,
    revision INTEGER NOT NULL CHECK(revision >= 1),
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    kind TEXT NOT NULL,
    scope TEXT NOT NULL,
    visibility TEXT NOT NULL CHECK(visibility IN ('internal','scope','public')),
    actor_id TEXT NOT NULL,
    occurred_at INTEGER NOT NULL,
    external_id TEXT,
    adapter_event_id TEXT,
    payload_ref TEXT NOT NULL,
    digest TEXT NOT NULL,
    status TEXT NOT NULL CHECK(status IN ('active','redacted','deleted')),
    source_type TEXT NOT NULL,
    ingest_seq INTEGER NOT NULL UNIQUE CHECK(ingest_seq>=1),
    actor_json TEXT NOT NULL,
    quoted_sources_json TEXT NOT NULL
);
CREATE UNIQUE INDEX yy_evidence_external ON yy_evidence(scope,kind,external_id)
    WHERE external_id IS NOT NULL;
CREATE UNIQUE INDEX yy_evidence_adapter ON yy_evidence(scope,kind,adapter_event_id)
    WHERE external_id IS NULL;
CREATE INDEX yy_evidence_scope_time ON yy_evidence(scope,occurred_at);
CREATE TABLE yy_jobs (
    id TEXT PRIMARY KEY,
    revision INTEGER NOT NULL CHECK(revision >= 1),
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    kind TEXT NOT NULL,
    scope TEXT NOT NULL,
    dedup_key TEXT NOT NULL UNIQUE,
    payload_ref TEXT NOT NULL,
    priority INTEGER NOT NULL,
    state TEXT NOT NULL CHECK(state IN ('pending','claimed','completed','cancelled','failed','expired')),
    due_at INTEGER NOT NULL,
    expires_at INTEGER,
    attempts INTEGER NOT NULL DEFAULT 0 CHECK(attempts >= 0),
    lease_until INTEGER
);
CREATE INDEX yy_jobs_due ON yy_jobs(state,due_at,priority);
