CREATE TABLE yy_leases (
    resource_key TEXT PRIMARY KEY,
    holder_id TEXT NOT NULL,
    expires_at INTEGER NOT NULL,
    fence INTEGER NOT NULL CHECK(fence>=1),
    priority INTEGER NOT NULL,
    preemptible INTEGER NOT NULL CHECK(preemptible IN (0,1))
);
ALTER TABLE yy_jobs ADD COLUMN lease_owner TEXT;
ALTER TABLE yy_jobs ADD COLUMN fence INTEGER NOT NULL DEFAULT 0;
ALTER TABLE yy_jobs ADD COLUMN reason_code TEXT;
CREATE TABLE yy_conversations (
    scope TEXT PRIMARY KEY,
    revision INTEGER NOT NULL CHECK(revision>=1)
);
CREATE TABLE yy_speeches (
    id TEXT PRIMARY KEY,
    revision INTEGER NOT NULL CHECK(revision>=1),
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    scope TEXT NOT NULL,
    cause_id TEXT NOT NULL,
    purpose TEXT NOT NULL,
    text_ref TEXT NOT NULL,
    state TEXT NOT NULL CHECK(state IN ('proposed','generated','queued','submitted','confirmed','uncertain','failed','suppressed','stale')),
    expected_context_revision INTEGER NOT NULL,
    expires_at INTEGER NOT NULL,
    message_id TEXT,
    source_refs_json TEXT NOT NULL,
    read_at INTEGER,
    UNIQUE(scope,cause_id,purpose)
);
CREATE TABLE yy_speech_segments (
    speech_id TEXT NOT NULL REFERENCES yy_speeches(id),
    segment_no INTEGER NOT NULL,
    text TEXT NOT NULL,
    state TEXT NOT NULL CHECK(state IN ('queued','submitted','confirmed','uncertain','failed')),
    PRIMARY KEY(speech_id,segment_no)
);
CREATE TABLE yy_delivery_attempts (
    id TEXT PRIMARY KEY,
    revision INTEGER NOT NULL CHECK(revision>=1),
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    speech_id TEXT NOT NULL REFERENCES yy_speeches(id),
    attempt_no INTEGER NOT NULL,
    segment_no INTEGER NOT NULL,
    state TEXT NOT NULL CHECK(state IN ('prepared','submitted','confirmed','uncertain','failed')),
    outbox_id TEXT NOT NULL,
    receipt_ref TEXT,
    sent_at INTEGER,
    message_id TEXT,
    UNIQUE(speech_id,attempt_no)
);
CREATE TABLE yy_outbox (
    id TEXT PRIMARY KEY,
    revision INTEGER NOT NULL CHECK(revision>=1),
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    kind TEXT NOT NULL,
    entity_id TEXT NOT NULL,
    payload_ref TEXT NOT NULL,
    state TEXT NOT NULL CHECK(state IN ('prepared','claimed','acked','uncertain','dead')),
    attempt_count INTEGER NOT NULL DEFAULT 0,
    next_run_at INTEGER NOT NULL,
    lease_owner TEXT,
    lease_until INTEGER,
    fence INTEGER NOT NULL DEFAULT 0,
    segment_no INTEGER NOT NULL,
    UNIQUE(kind,entity_id)
);
CREATE TABLE yy_delivery_receipts (
    command_id TEXT PRIMARY KEY,
    attempt_id TEXT NOT NULL REFERENCES yy_delivery_attempts(id),
    evidence_id TEXT NOT NULL REFERENCES yy_evidence(id),
    kind TEXT NOT NULL,
    at INTEGER NOT NULL
);
CREATE TABLE yy_run_requests (
    job_id TEXT PRIMARY KEY REFERENCES yy_jobs(id),
    scope TEXT NOT NULL,
    request_json TEXT NOT NULL,
    status TEXT NOT NULL CHECK(status IN ('active','redacted'))
);
