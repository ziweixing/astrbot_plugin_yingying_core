CREATE TABLE yy_claim_spans (
    claim_id TEXT NOT NULL REFERENCES yy_claims(id),
    evidence_id TEXT NOT NULL REFERENCES yy_evidence(id),
    evidence_revision INTEGER NOT NULL,
    quote_index INTEGER NOT NULL CHECK(quote_index >= -1),
    author_id TEXT NOT NULL,
    span TEXT NOT NULL,
    PRIMARY KEY(claim_id,evidence_id,quote_index,span)
);
CREATE INDEX yy_claim_spans_evidence ON yy_claim_spans(evidence_id);
CREATE TABLE yy_claim_audiences (
    claim_id TEXT PRIMARY KEY REFERENCES yy_claims(id),
    revision INTEGER NOT NULL CHECK(revision >= 1),
    kind TEXT NOT NULL CHECK(kind IN ('person','self','group')),
    active INTEGER NOT NULL CHECK(active IN (0,1)),
    person_id TEXT REFERENCES yy_persons(id),
    source_account_id TEXT REFERENCES yy_person_accounts(id),
    source_account_revision INTEGER,
    CHECK((kind='person' AND person_id IS NOT NULL AND source_account_id IS NOT NULL AND source_account_revision IS NOT NULL) OR
          (kind IN ('self','group') AND person_id IS NULL AND source_account_id IS NULL AND source_account_revision IS NULL))
);
CREATE TABLE yy_speech_memory_grants (
    speech_id TEXT NOT NULL REFERENCES yy_speeches(id),
    claim_id TEXT NOT NULL REFERENCES yy_claims(id),
    grant_json TEXT NOT NULL,
    PRIMARY KEY(speech_id,claim_id)
);
CREATE TABLE yy_model_memory_grants (
    call_id TEXT NOT NULL REFERENCES yy_model_calls(id),
    claim_id TEXT NOT NULL REFERENCES yy_claims(id),
    grant_json TEXT NOT NULL,
    PRIMARY KEY(call_id,claim_id)
);
CREATE TABLE yy_self_memory_origin (
    claim_id TEXT PRIMARY KEY REFERENCES yy_claims(id),
    speech_id TEXT NOT NULL REFERENCES yy_speeches(id),
    receipt_evidence_id TEXT NOT NULL REFERENCES yy_evidence(id)
);
CREATE TABLE yy_self_memory_roots (
    claim_id TEXT NOT NULL REFERENCES yy_claims(id),
    evidence_id TEXT NOT NULL REFERENCES yy_evidence(id),
    revision INTEGER NOT NULL,
    PRIMARY KEY(claim_id,evidence_id)
);
