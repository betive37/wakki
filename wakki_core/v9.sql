BEGIN IMMEDIATE;
CREATE TABLE opening (
    call_id TEXT PRIMARY KEY REFERENCES invocation(call_id),
    failures INTEGER NOT NULL CHECK(failures BETWEEN 1 AND 4),
    retry REAL NOT NULL CHECK(retry>=0)
) STRICT;
CREATE TRIGGER opened AFTER INSERT ON dispatch
BEGIN DELETE FROM opening WHERE call_id=NEW.call_id; END;
CREATE TRIGGER retired AFTER UPDATE OF phase ON invocation WHEN NEW.phase!='running'
BEGIN DELETE FROM opening WHERE call_id=NEW.call_id; END;
CREATE INDEX remote_pending ON remote(ticket) WHERE exit_code IS NULL;
PRAGMA user_version=9;
COMMIT;
