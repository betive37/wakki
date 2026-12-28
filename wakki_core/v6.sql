BEGIN IMMEDIATE;
CREATE TABLE planned_stop (
    call_id TEXT PRIMARY KEY REFERENCES dispatch(call_id)
) STRICT;
PRAGMA user_version=6;
COMMIT;
