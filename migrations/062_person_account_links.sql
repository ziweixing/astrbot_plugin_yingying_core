CREATE TABLE yy_person_nickname_observations (
    account_id TEXT NOT NULL REFERENCES yy_person_accounts(id),
    scope TEXT NOT NULL,
    evidence_id TEXT NOT NULL REFERENCES yy_evidence(id),
    nickname_key TEXT NOT NULL,
    observed_at INTEGER NOT NULL,
    PRIMARY KEY (account_id, scope)
);
CREATE INDEX yy_person_nickname_lookup ON yy_person_nickname_observations(nickname_key, observed_at DESC);
CREATE INDEX yy_m3x_routes_account_scope ON yy_m3x_routes(account_id,scope);

CREATE TABLE yy_person_link_candidates (
    id TEXT PRIMARY KEY,
    left_id TEXT NOT NULL REFERENCES yy_person_accounts(id),
    right_id TEXT NOT NULL REFERENCES yy_person_accounts(id),
    left_revision INTEGER NOT NULL CHECK(left_revision >= 1),
    right_revision INTEGER NOT NULL CHECK(right_revision >= 1),
    left_scope TEXT NOT NULL,
    right_scope TEXT NOT NULL,
    left_evidence_id TEXT REFERENCES yy_evidence(id),
    right_evidence_id TEXT REFERENCES yy_evidence(id),
    reason TEXT NOT NULL CHECK(reason IN ('same_nickname','account_control')),
    status TEXT NOT NULL CHECK(status IN ('pending','rejected','confirmed','revoked')),
    revision INTEGER NOT NULL CHECK(revision >= 1),
    person_id TEXT REFERENCES yy_persons(id),
    confirmation_source TEXT,
    observed_at INTEGER NOT NULL,
    expires_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    CHECK(left_id < right_id),
    UNIQUE(left_id,right_id)
);
CREATE INDEX yy_person_link_candidates_status ON yy_person_link_candidates(status,updated_at DESC,id);
CREATE INDEX yy_person_link_candidates_right ON yy_person_link_candidates(right_id);

CREATE TABLE yy_person_link_challenges (
    id TEXT PRIMARY KEY,
    initiator_id TEXT NOT NULL REFERENCES yy_person_accounts(id),
    target_id TEXT NOT NULL REFERENCES yy_person_accounts(id),
    initiator_revision INTEGER NOT NULL CHECK(initiator_revision >= 1),
    target_revision INTEGER NOT NULL CHECK(target_revision >= 1),
    initiator_scope TEXT NOT NULL,
    target_scope TEXT NOT NULL,
    code_digest TEXT,
    status TEXT NOT NULL CHECK(status IN ('issued','submitted','confirmed','expired')),
    expires_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    candidate_id TEXT REFERENCES yy_person_link_candidates(id),
    candidate_revision INTEGER CHECK(candidate_revision >= 1),
    CHECK(initiator_id != target_id),
    CHECK((status='issued')=(code_digest IS NOT NULL))
);
CREATE UNIQUE INDEX yy_person_link_one_live_challenge ON yy_person_link_challenges(
    min(initiator_id,target_id), max(initiator_id,target_id)
) WHERE status IN ('issued','submitted');

CREATE TABLE yy_person_link_audit (
    id INTEGER PRIMARY KEY,
    candidate_id TEXT REFERENCES yy_person_link_candidates(id),
    challenge_id TEXT REFERENCES yy_person_link_challenges(id),
    action TEXT NOT NULL,
    operator TEXT NOT NULL,
    source TEXT NOT NULL,
    verification_ref TEXT NOT NULL,
    at INTEGER NOT NULL,
    CHECK(candidate_id IS NOT NULL OR challenge_id IS NOT NULL)
);
CREATE INDEX yy_person_link_audit_candidate ON yy_person_link_audit(candidate_id,id DESC);
CREATE TRIGGER yy_person_link_audit_no_update BEFORE UPDATE ON yy_person_link_audit
BEGIN SELECT RAISE(ABORT, 'link audit is append only'); END;
CREATE TRIGGER yy_person_link_audit_no_delete BEFORE DELETE ON yy_person_link_audit
BEGIN SELECT RAISE(ABORT, 'link audit is append only'); END;
