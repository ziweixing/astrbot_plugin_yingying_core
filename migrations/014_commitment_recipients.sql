CREATE TABLE yy_commitments_v14 (
    id TEXT PRIMARY KEY,
    revision INTEGER NOT NULL CHECK(revision>=1),
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    scope TEXT NOT NULL,
    recipient_id TEXT NOT NULL,
    deliverable TEXT NOT NULL,
    state TEXT NOT NULL CHECK(state IN ('candidate','pending_delivery','active','rejected','cancelled','fulfilled','overdue','renegotiated','failed')),
    due_at INTEGER,
    timezone TEXT NOT NULL,
    source_speech_id TEXT REFERENCES yy_speeches(id),
    source_evidence_id TEXT REFERENCES yy_evidence(id),
    next_check_at INTEGER NOT NULL,
    task_id TEXT,
    source_key TEXT NOT NULL,
    summary_digest TEXT NOT NULL,
    source_invalidated INTEGER NOT NULL DEFAULT 0 CHECK(source_invalidated IN (0,1)),
    renegotiated_to_id TEXT REFERENCES yy_commitments_v14(id),
    fulfillment_ref TEXT REFERENCES yy_evidence(id),
    recipient_ref_json TEXT,
    recipient_classification TEXT NOT NULL CHECK(recipient_classification IN ('verified','legacy_self','legacy_unresolved')),
    commitment_group_id TEXT,
    cancellation_authority_ref TEXT,
    failure_reason TEXT,
    notification_speech_id TEXT REFERENCES yy_speeches(id),
    UNIQUE(scope,source_key,recipient_ref_json,summary_digest)
);
INSERT INTO yy_commitments_v14
SELECT *,
    CASE WHEN recipient_id=substr(scope,1,instr(scope,'/')+instr(substr(scope,instr(scope,'/')+1),'/')-1)
        THEN NULL
        WHEN EXISTS(SELECT 1 FROM yy_evidence e WHERE e.scope=yy_commitments.scope AND e.actor_id=recipient_id AND e.status='active' AND json_extract(e.actor_json,'$.kind')='member')
        THEN json_object('kind','person','id',recipient_id,'scope',scope)
        ELSE NULL END,
    CASE WHEN recipient_id=substr(scope,1,instr(scope,'/')+instr(substr(scope,instr(scope,'/')+1),'/')-1)
        THEN 'legacy_self'
        WHEN EXISTS(SELECT 1 FROM yy_evidence e WHERE e.scope=yy_commitments.scope AND e.actor_id=recipient_id AND e.status='active' AND json_extract(e.actor_json,'$.kind')='member')
        THEN 'verified' ELSE 'legacy_unresolved' END,
    NULL,NULL,NULL,NULL
FROM yy_commitments;
DROP TABLE yy_commitments;
ALTER TABLE yy_commitments_v14 RENAME TO yy_commitments;
CREATE INDEX yy_commitments_due ON yy_commitments(state,next_check_at,due_at);
CREATE TABLE yy_commitment_requests (
    id TEXT PRIMARY KEY,
    commitment_id TEXT NOT NULL REFERENCES yy_commitments(id),
    kind TEXT NOT NULL CHECK(kind IN ('cancel','renegotiate')),
    evidence_id TEXT REFERENCES yy_evidence(id),
    state TEXT NOT NULL CHECK(state IN ('pending','accepted')),
    reason_code TEXT NOT NULL,
    created_at INTEGER NOT NULL
);
CREATE TABLE yy_commitment_renegotiations (
    request_id TEXT PRIMARY KEY REFERENCES yy_commitment_requests(id),
    proposal_json TEXT NOT NULL
);
