CREATE TABLE yy_bilibili_visits (
    task_id TEXT PRIMARY KEY REFERENCES yy_tasks(id),
    source_evidence_id TEXT NOT NULL UNIQUE REFERENCES yy_evidence(id),
    source_revision INTEGER NOT NULL CHECK(source_revision>=1),
    aid INTEGER NOT NULL CHECK(aid>0),
    cid INTEGER NOT NULL CHECK(cid>0),
    speech_id TEXT UNIQUE REFERENCES yy_speeches(id)
);

-- Publicly sourced experiences are carried across scenes with the same root
-- validation used for views and moods.
CREATE TABLE yy_reflection_details_new (
    projection_id TEXT PRIMARY KEY REFERENCES yy_projections(id),
    category TEXT NOT NULL CHECK(category IN ('mood','view','experience')),
    topic_key TEXT NOT NULL,
    expires_at INTEGER
);
INSERT INTO yy_reflection_details_new SELECT * FROM yy_reflection_details;
DROP TABLE yy_reflection_details;
ALTER TABLE yy_reflection_details_new RENAME TO yy_reflection_details;
CREATE INDEX yy_reflection_topic ON yy_reflection_details(category,topic_key);
