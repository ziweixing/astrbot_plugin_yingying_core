CREATE TABLE yy_reflection_details (
    projection_id TEXT PRIMARY KEY REFERENCES yy_projections(id),
    category TEXT NOT NULL CHECK(category IN ('mood','view')),
    topic_key TEXT NOT NULL,
    expires_at INTEGER
);
CREATE INDEX yy_reflection_topic ON yy_reflection_details(category,topic_key);
