CREATE INDEX IF NOT EXISTS yy_evidence_scope_status_seq
    ON yy_evidence(scope, status, ingest_seq DESC);
CREATE INDEX IF NOT EXISTS yy_input_routes_directed_evidence
    ON yy_input_routes(directed, evidence_id);
CREATE INDEX IF NOT EXISTS yy_message_observations_reply_self
    ON yy_message_observations(reply_to_self, evidence_id);
CREATE INDEX IF NOT EXISTS yy_message_observations_reply_to
    ON yy_message_observations(reply_to)
    WHERE reply_to IS NOT NULL;
