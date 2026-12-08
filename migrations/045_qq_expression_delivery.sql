CREATE TABLE yy_speech_expression (
    speech_id TEXT PRIMARY KEY REFERENCES yy_speeches(id),
    scope TEXT NOT NULL,
    adapter TEXT NOT NULL CHECK(adapter IN ('qq_official','aiocqhttp','unknown')),
    quote_target_id TEXT,
    quote_evidence_id TEXT,
    quote_state TEXT NOT NULL DEFAULT 'none' CHECK(quote_state IN ('none','planned','quoted','fallback_no_capability','fallback_anchor_invalid','skipped_not_needed')),
    quote_addressee TEXT,
    split_mode TEXT NOT NULL DEFAULT 'single' CHECK(split_mode IN ('single','casual_dual','long_multi','file_attachment','capacity_limited')),
    segment_count INTEGER NOT NULL DEFAULT 1 CHECK(segment_count>=1 AND segment_count<=32),
    delivery_mode TEXT NOT NULL DEFAULT 'text' CHECK(delivery_mode IN ('text','text_with_emoji','voice_only','voice_with_text','file_attachment','capacity_limited')),
    media_kind TEXT NOT NULL DEFAULT 'none' CHECK(media_kind IN ('none','emoji','voice','file')),
    media_state TEXT NOT NULL DEFAULT 'none' CHECK(media_state IN ('none','planned','submitted','fallback_text','uncertain','skipped')),
    media_ref TEXT,
    media_fallback_reason TEXT,
    typing_delay_ms INTEGER NOT NULL DEFAULT 0 CHECK(typing_delay_ms>=0),
    file_name TEXT,
    attachment_text TEXT,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL
);
CREATE INDEX yy_speech_expression_scope_idx ON yy_speech_expression(scope, updated_at);
