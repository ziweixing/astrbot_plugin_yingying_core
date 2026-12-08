CREATE TABLE yy_person_impressions (
    id TEXT PRIMARY KEY,
    revision INTEGER NOT NULL CHECK(revision >= 1),
    scope TEXT NOT NULL,
    subject_id TEXT NOT NULL,
    person_id TEXT REFERENCES yy_persons(id),
    category TEXT NOT NULL CHECK(category IN ('group_observation', 'impression')),
    summary TEXT NOT NULL,
    topics_json TEXT NOT NULL DEFAULT '[]',
    tentative INTEGER NOT NULL DEFAULT 1 CHECK(tentative IN (0, 1)),
    status TEXT NOT NULL CHECK(status IN ('active', 'revoked', 'source_invalidated')),
    source_evidence_ids_json TEXT NOT NULL DEFAULT '[]',
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    revoked_reason TEXT,
    revoked_by TEXT
);

CREATE INDEX idx_yy_person_impressions_scope_subj
    ON yy_person_impressions(scope, subject_id, category, status, updated_at DESC);
CREATE INDEX idx_yy_person_impressions_person
    ON yy_person_impressions(person_id, status, updated_at DESC);

CREATE TABLE yy_person_impression_sources (
    impression_id TEXT NOT NULL REFERENCES yy_person_impressions(id),
    evidence_id TEXT NOT NULL REFERENCES yy_evidence(id),
    PRIMARY KEY(impression_id, evidence_id)
);

CREATE INDEX idx_yy_person_impression_sources_ev
    ON yy_person_impression_sources(evidence_id);

CREATE TABLE yy_person_verification_outreach (
    id TEXT PRIMARY KEY,
    candidate_id TEXT NOT NULL REFERENCES yy_person_link_candidates(id),
    candidate_revision INTEGER NOT NULL CHECK(candidate_revision >= 1),
    recipient_kind TEXT NOT NULL CHECK(recipient_kind IN ('self', 'administrator')),
    recipient_scope TEXT NOT NULL,
    recipient_account_id TEXT REFERENCES yy_person_accounts(id),
    recipient_key TEXT NOT NULL,
    speech_id TEXT REFERENCES yy_speeches(id),
    challenge_id TEXT REFERENCES yy_person_link_challenges(id),
    day_key TEXT NOT NULL,
    status TEXT NOT NULL CHECK(status IN ('queued', 'submitted', 'confirmed', 'uncertain', 'failed', 'declined', 'expired')),
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    UNIQUE(candidate_id, candidate_revision, recipient_scope)
);

CREATE INDEX idx_yy_pvo_day
    ON yy_person_verification_outreach(day_key, status);
CREATE INDEX idx_yy_pvo_recipient
    ON yy_person_verification_outreach(recipient_key, created_at DESC);
CREATE INDEX idx_yy_pvo_candidate
    ON yy_person_verification_outreach(candidate_id, created_at DESC);
