CREATE TABLE yy_m3x_native_scopes (
    scope TEXT PRIMARY KEY REFERENCES yy_m3x_scopes(scope),
    enabled INTEGER NOT NULL CHECK(enabled IN (0,1))
);
