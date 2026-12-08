CREATE TABLE yy_claim_dynamics (
    claim_id TEXT PRIMARY KEY REFERENCES yy_claims(id),
    memory_kind TEXT NOT NULL CHECK(memory_kind IN ('ordinary','important','trivial')),
    strength INTEGER NOT NULL DEFAULT 0 CHECK(strength BETWEEN 0 AND 20)
);
