CREATE TABLE yy_interest_preferences(
    id TEXT PRIMARY KEY,
    revision INTEGER NOT NULL CHECK(revision >= 1),
    scope TEXT NOT NULL,
    topic_key TEXT NOT NULL,
    statement TEXT NOT NULL,
    status TEXT NOT NULL CHECK(status IN ('forming','active','paused','retired','source_invalidated')),
    desire_id TEXT REFERENCES yy_desires(id),
    distinct_choices INTEGER NOT NULL DEFAULT 0,
    distinct_sources INTEGER NOT NULL DEFAULT 0,
    distinct_days INTEGER NOT NULL DEFAULT 0,
    reason_code TEXT NOT NULL DEFAULT '',
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    UNIQUE(scope, topic_key)
);

CREATE INDEX idx_yy_interest_prefs_scope_status ON yy_interest_preferences(scope, status, updated_at);

CREATE TABLE yy_interest_preference_supports(
    preference_id TEXT NOT NULL REFERENCES yy_interest_preferences(id),
    revisit_id TEXT NOT NULL REFERENCES yy_interest_revisits(id),
    evidence_id TEXT NOT NULL REFERENCES yy_evidence(id),
    evidence_revision INTEGER NOT NULL CHECK(evidence_revision >= 1),
    origin_source_key TEXT NOT NULL,
    choice_day TEXT NOT NULL,
    PRIMARY KEY (preference_id, revisit_id, evidence_id)
);

CREATE INDEX idx_yy_interest_pref_sup_ev ON yy_interest_preference_supports(evidence_id);
CREATE INDEX idx_yy_interest_pref_sup_rev ON yy_interest_preference_supports(revisit_id);

CREATE TABLE yy_interest_preference_history(
    id TEXT PRIMARY KEY,
    preference_id TEXT NOT NULL REFERENCES yy_interest_preferences(id),
    revision INTEGER NOT NULL CHECK(revision >= 1),
    from_status TEXT,
    to_status TEXT NOT NULL,
    statement TEXT NOT NULL,
    reason_code TEXT NOT NULL,
    created_at INTEGER NOT NULL
);

CREATE INDEX idx_yy_interest_pref_hist_pref ON yy_interest_preference_history(preference_id, revision);

CREATE TABLE yy_speech_preferences(
    speech_id TEXT NOT NULL REFERENCES yy_speeches(id),
    preference_id TEXT NOT NULL REFERENCES yy_interest_preferences(id),
    preference_revision INTEGER NOT NULL CHECK(preference_revision >= 1),
    PRIMARY KEY (speech_id, preference_id)
);

CREATE INDEX idx_yy_speech_prefs_pref ON yy_speech_preferences(preference_id);
