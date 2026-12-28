BEGIN IMMEDIATE;
ALTER TABLE work ADD COLUMN last_report_ms INTEGER;
CREATE TRIGGER report_time AFTER INSERT ON progress
BEGIN
    UPDATE work SET last_report_ms=CAST((julianday('now')-2440587.5)*86400000 AS INTEGER)
    WHERE session_id=(SELECT session_id FROM request WHERE request_id=NEW.request_id);
END;
CREATE INDEX invocation_session ON invocation(session_id);
PRAGMA user_version=17;
COMMIT;
