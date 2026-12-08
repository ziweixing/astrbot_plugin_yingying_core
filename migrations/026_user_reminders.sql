CREATE TABLE yy_reminders (
    id TEXT PRIMARY KEY,
    scope TEXT NOT NULL,
    requester_id TEXT NOT NULL,
    recipient_external_id TEXT NOT NULL,
    source_evidence_id TEXT NOT NULL REFERENCES yy_evidence(id),
    latest_evidence_id TEXT NOT NULL REFERENCES yy_evidence(id),
    body TEXT NOT NULL,
    due_at INTEGER NOT NULL,
    timezone TEXT NOT NULL,
    revision INTEGER NOT NULL CHECK(revision >= 1),
    state TEXT NOT NULL CHECK(state IN ('scheduled','queued','submitted','confirmed','acknowledged','uncertain','failed','cancelled','expired','redacted')),
    speech_id TEXT REFERENCES yy_speeches(id),
    dispatch_late INTEGER CHECK(dispatch_late IS NULL OR dispatch_late IN (0,1)),
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL
);
CREATE INDEX yy_reminders_due ON yy_reminders(state,due_at);
CREATE TABLE yy_reminder_events (
    id TEXT PRIMARY KEY,
    reminder_id TEXT NOT NULL REFERENCES yy_reminders(id),
    action TEXT NOT NULL,
    old_due_at INTEGER,
    new_due_at INTEGER,
    evidence_id TEXT NOT NULL REFERENCES yy_evidence(id),
    at INTEGER NOT NULL
);
CREATE TRIGGER yy_reminder_events_no_update BEFORE UPDATE ON yy_reminder_events BEGIN SELECT RAISE(ABORT, 'reminder audit is append only'); END;
CREATE TRIGGER yy_reminder_events_no_delete BEFORE DELETE ON yy_reminder_events BEGIN SELECT RAISE(ABORT, 'reminder audit is append only'); END;
