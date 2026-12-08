CREATE TABLE yy_speech_kb_dependencies (
    speech_id TEXT PRIMARY KEY REFERENCES yy_speeches(id),
    scope TEXT NOT NULL,
    token TEXT NOT NULL
);
INSERT INTO yy_speech_kb_dependencies(speech_id,scope,token)
SELECT s.id,s.scope,json_extract(r.request_json,'$.packet.kb_revision')
FROM yy_speeches s JOIN yy_jobs j ON j.dedup_key=s.cause_id AND j.scope=s.scope
JOIN yy_run_requests r ON r.job_id=j.id AND r.status='active' AND json_valid(r.request_json)
WHERE json_extract(r.request_json,'$.packet.kb_revision') LIKE 'fixed:%';
UPDATE yy_speeches SET state='stale',revision=revision+1
WHERE state='queued' AND id IN (SELECT speech_id FROM yy_speech_kb_dependencies)
AND NOT EXISTS (SELECT 1 FROM yy_outbox o WHERE o.payload_ref=yy_speeches.id AND o.state='claimed');
UPDATE yy_outbox SET state='dead',revision=revision+1
WHERE kind='speech' AND state='prepared' AND payload_ref IN
(SELECT id FROM yy_speeches WHERE state='stale' AND id IN (SELECT speech_id FROM yy_speech_kb_dependencies));
