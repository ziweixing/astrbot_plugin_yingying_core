CREATE TABLE yy_commitment_proofs (
    id TEXT PRIMARY KEY,
    commitment_id TEXT NOT NULL REFERENCES yy_commitments(id),
    proof_kind TEXT NOT NULL,
    proof_digest TEXT NOT NULL,
    verifier_version TEXT NOT NULL,
    evidence_id TEXT NOT NULL REFERENCES yy_evidence(id),
    task_id TEXT NOT NULL REFERENCES yy_tasks(id)
);
