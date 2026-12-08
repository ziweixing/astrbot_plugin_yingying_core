CREATE TABLE yy_media_review_chapters (
    review_id TEXT NOT NULL REFERENCES yy_media_review_jobs(id) ON DELETE CASCADE,
    chapter_index INTEGER NOT NULL CHECK(chapter_index >= 0),
    result_json TEXT NOT NULL DEFAULT '',
    followup_done INTEGER NOT NULL DEFAULT 0 CHECK(followup_done IN (0,1)),
    PRIMARY KEY(review_id, chapter_index)
);

CREATE TRIGGER yy_media_review_clear_chapters_on_invalidation
AFTER UPDATE OF status ON yy_media_review_jobs
WHEN NEW.status = 'source_invalidated'
BEGIN
    DELETE FROM yy_media_review_chapters WHERE review_id = NEW.id;
END;
