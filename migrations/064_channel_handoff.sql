CREATE TABLE yy_channel_private_routes (
    person_id TEXT NOT NULL REFERENCES yy_persons(id),
    scope TEXT NOT NULL,
    account_id TEXT NOT NULL REFERENCES yy_person_accounts(id),
    binding_revision INTEGER NOT NULL CHECK(binding_revision >= 1),
    revision INTEGER NOT NULL CHECK(revision >= 1),
    priority INTEGER NOT NULL CHECK(priority >= 0),
    enabled INTEGER NOT NULL CHECK(enabled IN (0,1)),
    expires_at INTEGER,
    updated_at INTEGER NOT NULL,
    PRIMARY KEY(person_id,scope)
);

CREATE TABLE yy_channel_handoffs (
    speech_id TEXT PRIMARY KEY REFERENCES yy_speeches(id),
    origin_speech_id TEXT NOT NULL REFERENCES yy_speeches(id),
    origin_evidence_id TEXT NOT NULL REFERENCES yy_evidence(id),
    origin_revision INTEGER NOT NULL CHECK(origin_revision >= 1),
    origin_account_id TEXT NOT NULL REFERENCES yy_person_accounts(id),
    origin_binding_revision INTEGER NOT NULL CHECK(origin_binding_revision >= 1),
    person_id TEXT REFERENCES yy_persons(id),
    kind TEXT NOT NULL CHECK(kind IN ('private','group_reply','group_reminder')),
    target_scope TEXT NOT NULL,
    target_session_origin TEXT NOT NULL,
    target_account_id TEXT REFERENCES yy_person_accounts(id),
    target_binding_revision INTEGER,
    authorization_revision INTEGER,
    member_evidence_id TEXT REFERENCES yy_evidence(id),
    member_evidence_revision INTEGER,
    origin_condition TEXT NOT NULL CHECK(origin_condition IN ('pre_submit_unavailable','not_applied')),
    created_at INTEGER NOT NULL,
    CHECK(speech_id <> origin_speech_id),
    CHECK((target_account_id IS NULL) = (target_binding_revision IS NULL)),
    CHECK((member_evidence_id IS NULL) = (member_evidence_revision IS NULL)),
    CHECK((kind = 'private') = (authorization_revision IS NOT NULL)),
    CHECK((kind = 'group_reminder') = (member_evidence_id IS NOT NULL))
);
CREATE UNIQUE INDEX yy_channel_handoff_body ON yy_channel_handoffs(origin_speech_id)
    WHERE kind IN ('private','group_reply');
CREATE UNIQUE INDEX yy_channel_handoff_reminder ON yy_channel_handoffs(origin_speech_id)
    WHERE kind = 'group_reminder';

CREATE TABLE yy_channel_handoff_sources (
    speech_id TEXT NOT NULL REFERENCES yy_channel_handoffs(speech_id),
    evidence_id TEXT NOT NULL REFERENCES yy_evidence(id),
    revision INTEGER NOT NULL CHECK(revision >= 1),
    PRIMARY KEY(speech_id,evidence_id)
);
CREATE INDEX yy_channel_handoff_sources_evidence ON yy_channel_handoff_sources(evidence_id);
CREATE INDEX yy_channel_handoff_origin_evidence ON yy_channel_handoffs(origin_evidence_id);
CREATE INDEX yy_channel_handoff_member_evidence ON yy_channel_handoffs(member_evidence_id)
    WHERE member_evidence_id IS NOT NULL;
CREATE INDEX yy_channel_handoff_member_route ON yy_m3x_routes(scope,account_id);

CREATE TRIGGER yy_channel_handoff_source_removed AFTER UPDATE OF status ON yy_evidence
WHEN OLD.status='active' AND NEW.status<>'active'
BEGIN
    UPDATE yy_speech_segments SET text=''
    WHERE speech_id IN (
        SELECT speech_id FROM yy_channel_handoffs WHERE origin_evidence_id=NEW.id OR member_evidence_id=NEW.id
        UNION SELECT speech_id FROM yy_channel_handoff_sources WHERE evidence_id=NEW.id
    );
    UPDATE yy_speeches SET revision=revision+1,updated_at=NEW.updated_at,
        state=CASE WHEN state='queued' THEN 'stale' WHEN state='submitted' THEN 'uncertain' ELSE state END
    WHERE id IN (
        SELECT speech_id FROM yy_channel_handoffs WHERE origin_evidence_id=NEW.id OR member_evidence_id=NEW.id
        UNION SELECT speech_id FROM yy_channel_handoff_sources WHERE evidence_id=NEW.id
    );
    UPDATE yy_outbox SET revision=revision+1,updated_at=NEW.updated_at,
        state=CASE WHEN state='prepared' THEN 'dead' ELSE 'uncertain' END
    WHERE kind='speech' AND state IN ('prepared','claimed') AND payload_ref IN (
        SELECT speech_id FROM yy_channel_handoffs WHERE origin_evidence_id=NEW.id OR member_evidence_id=NEW.id
        UNION SELECT speech_id FROM yy_channel_handoff_sources WHERE evidence_id=NEW.id
    );
END;
