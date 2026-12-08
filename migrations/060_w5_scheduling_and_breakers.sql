CREATE TABLE IF NOT EXISTS yy_group_view_state (
    scope TEXT PRIMARY KEY,
    round_debt INTEGER NOT NULL DEFAULT 0 CHECK(round_debt>=0 AND round_debt<=16),
    consecutive_proactive_views INTEGER NOT NULL DEFAULT 0 CHECK(consecutive_proactive_views>=0),
    last_decision TEXT NOT NULL DEFAULT '',
    updated_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS yy_proactive_circuit_breakers (
    scope TEXT PRIMARY KEY,
    consecutive_rejections INTEGER NOT NULL DEFAULT 0 CHECK(consecutive_rejections>=0),
    trip_count INTEGER NOT NULL DEFAULT 0 CHECK(trip_count>=0),
    suspended_until INTEGER NOT NULL DEFAULT 0 CHECK(suspended_until>=0),
    last_reason TEXT NOT NULL DEFAULT '',
    last_rejected_at INTEGER,
    last_succeeded_at INTEGER,
    updated_at INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_yy_proactive_cb_suspended
    ON yy_proactive_circuit_breakers(suspended_until, scope);
