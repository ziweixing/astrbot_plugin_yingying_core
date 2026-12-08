CREATE TABLE yy_message_bilibili_cards (
    evidence_id TEXT PRIMARY KEY REFERENCES yy_evidence(id) ON DELETE CASCADE,
    evidence_revision INTEGER NOT NULL,
    cards_json TEXT NOT NULL
);

CREATE TRIGGER yy_message_bilibili_clear_stale_cards
AFTER UPDATE OF revision, status ON yy_evidence
WHEN NEW.revision != OLD.revision OR NEW.status != 'active'
BEGIN
    DELETE FROM yy_message_bilibili_cards WHERE evidence_id = NEW.id;
END;

CREATE TABLE yy_conversation_video_waits (
    task_id TEXT NOT NULL REFERENCES yy_tasks(id) ON DELETE CASCADE,
    job_id TEXT NOT NULL REFERENCES yy_jobs(id) ON DELETE CASCADE,
    source_revision INTEGER NOT NULL,
    anchor_evidence_id TEXT NOT NULL REFERENCES yy_evidence(id) ON DELETE CASCADE,
    anchor_revision INTEGER NOT NULL,
    expires_at INTEGER NOT NULL,
    return_job_id TEXT UNIQUE REFERENCES yy_jobs(id) ON DELETE CASCADE,
    result_evidence_id TEXT REFERENCES yy_evidence(id) ON DELETE CASCADE,
    result_revision INTEGER,
    PRIMARY KEY (task_id, job_id)
);

CREATE INDEX yy_conversation_video_waits_expiry ON yy_conversation_video_waits(expires_at);

CREATE TABLE yy_conversation_shares (
    speech_id TEXT PRIMARY KEY REFERENCES yy_speeches(id) ON DELETE CASCADE,
    task_id TEXT NOT NULL REFERENCES yy_tasks(id) ON DELETE CASCADE,
    result_evidence_id TEXT NOT NULL REFERENCES yy_evidence(id),
    result_revision INTEGER NOT NULL,
    source_evidence_id TEXT NOT NULL REFERENCES yy_evidence(id)
);
CREATE INDEX yy_conversation_shares_result ON yy_conversation_shares(result_evidence_id);
CREATE INDEX yy_conversation_shares_source ON yy_conversation_shares(source_evidence_id);
