CREATE TABLE yy_interest_opportunities (
    id TEXT PRIMARY KEY,
    scope TEXT NOT NULL,
    trigger_mode TEXT NOT NULL CHECK(trigger_mode IN ('new_material','idle_revisit')),
    slot_index INTEGER NOT NULL,
    dedup_key TEXT NOT NULL UNIQUE,
    job_id TEXT,
    anchor_evidence_id TEXT REFERENCES yy_evidence(id),
    selected_evidence_ids_json TEXT NOT NULL,
    context_evidence_ids_json TEXT NOT NULL DEFAULT '[]',
    outcome TEXT NOT NULL CHECK(outcome IN ('pending','empty','new_interest','continued_interest','skipped_no_material','cancelled','failed')),
    desire_id TEXT REFERENCES yy_desires(id),
    reason_code TEXT NOT NULL DEFAULT '',
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL
);
CREATE INDEX yy_interest_opportunities_scope_idx ON yy_interest_opportunities(scope, created_at DESC);
CREATE INDEX yy_interest_opportunities_job_idx ON yy_interest_opportunities(job_id);

CREATE TABLE yy_interest_revisits (
    id TEXT PRIMARY KEY,
    desire_id TEXT NOT NULL REFERENCES yy_desires(id),
    scope TEXT NOT NULL,
    opportunity_id TEXT REFERENCES yy_interest_opportunities(id),
    trigger_kind TEXT NOT NULL CHECK(trigger_kind IN ('new_material','idle_revisit','user_reply','task_result')),
    action_kind TEXT NOT NULL CHECK(action_kind IN ('created','continued')),
    dedup_key TEXT NOT NULL UNIQUE,
    note TEXT NOT NULL,
    question TEXT NOT NULL DEFAULT '',
    status TEXT NOT NULL DEFAULT 'active' CHECK(status IN ('active','source_invalidated')),
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL
);
CREATE INDEX yy_interest_revisits_desire_idx ON yy_interest_revisits(desire_id, created_at DESC);
CREATE INDEX yy_interest_revisits_scope_idx ON yy_interest_revisits(scope, status, created_at DESC);

CREATE TABLE yy_interest_revisit_sources (
    revisit_id TEXT NOT NULL REFERENCES yy_interest_revisits(id),
    evidence_id TEXT NOT NULL REFERENCES yy_evidence(id),
    evidence_revision INTEGER NOT NULL CHECK(evidence_revision >= 1),
    PRIMARY KEY(revisit_id, evidence_id)
);
CREATE INDEX yy_interest_revisit_sources_ev_idx ON yy_interest_revisit_sources(evidence_id);
