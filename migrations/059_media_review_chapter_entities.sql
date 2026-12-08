ALTER TABLE yy_media_review_chapters ADD COLUMN entities_json TEXT NOT NULL DEFAULT '[]';
ALTER TABLE yy_media_review_chapters ADD COLUMN preserve_priority INTEGER NOT NULL DEFAULT 0 CHECK(preserve_priority IN (0, 1));
