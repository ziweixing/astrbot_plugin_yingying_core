CREATE TABLE yy_speech_reflections (
    speech_id TEXT NOT NULL REFERENCES yy_speeches(id),
    projection_id TEXT NOT NULL REFERENCES yy_projections(id),
    revision INTEGER NOT NULL,
    historical INTEGER NOT NULL DEFAULT 0 CHECK(historical IN (0,1)),
    PRIMARY KEY(speech_id,projection_id)
);
CREATE TABLE yy_model_reflections (
    call_id TEXT NOT NULL REFERENCES yy_model_calls(id),
    projection_id TEXT NOT NULL REFERENCES yy_projections(id),
    revision INTEGER NOT NULL,
    PRIMARY KEY(call_id,projection_id)
);
