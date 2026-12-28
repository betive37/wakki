BEGIN IMMEDIATE;
CREATE TABLE applied (
    number TEXT PRIMARY KEY,
    payload TEXT NOT NULL,
    result TEXT NOT NULL CHECK(json_valid(result))
) STRICT;
CREATE TABLE attempt (
    part_id TEXT PRIMARY KEY REFERENCES part(part_id),
    failures INTEGER NOT NULL CHECK(failures>0)
) STRICT;
PRAGMA user_version=8;
COMMIT;
