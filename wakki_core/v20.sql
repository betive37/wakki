BEGIN IMMEDIATE;
-- Completion removes an input from scheduling, not from delivery or history.
ALTER TABLE request ADD COLUMN finished INTEGER NOT NULL DEFAULT 0 CHECK(finished IN (0,1));
UPDATE request SET finished=1 WHERE request_id IN (
    SELECT request_id FROM invocation WHERE phase='answered'
) OR (message IS NULL AND EXISTS (
    SELECT 1 FROM warning WHERE ticket='forward:'||request_id
));
CREATE TRIGGER answered_input AFTER INSERT ON invocation WHEN NEW.phase='answered'
BEGIN UPDATE request SET finished=1 WHERE request_id=NEW.request_id; END;
CREATE TRIGGER completed_input AFTER UPDATE OF phase ON invocation WHEN NEW.phase='answered'
BEGIN UPDATE request SET finished=1 WHERE request_id=NEW.request_id; END;
CREATE TRIGGER forwarded_input AFTER INSERT ON warning WHEN substr(NEW.ticket,1,8)='forward:'
BEGIN UPDATE request SET finished=1 WHERE request_id=substr(NEW.ticket,9) AND message IS NULL; END;
DROP INDEX local_input;
CREATE INDEX unfinished ON request(session_id,message) WHERE finished=0;
CREATE INDEX last_original ON request(session_id,length(message) DESC,message DESC)
    WHERE message IS NOT NULL;
CREATE INDEX attempts ON invocation(request_id);

DROP VIEW pending;
CREATE VIEW pending AS
WITH waiting AS (
    SELECT r.* FROM executable r WHERE r.finished=0 AND NOT EXISTS (
        SELECT 1 FROM invocation i WHERE i.session_id=r.session_id AND i.phase='running'
    )
)
SELECT * FROM waiting r WHERE message IS NOT NULL OR NOT EXISTS (
    SELECT 1 FROM waiting o WHERE o.session_id=r.session_id AND o.message IS NOT NULL
);

-- Only a standalone notice can discover a missing folder without a reply target.
ALTER TABLE work ADD COLUMN folder_due TEXT CHECK(folder_due IN ('missing','restricted'));
CREATE TRIGGER folder_restored AFTER UPDATE OF folder_missing ON work WHEN NOT NEW.folder_missing
BEGIN UPDATE work SET folder_due=NULL WHERE work_id=NEW.work_id; END;
ALTER TABLE folder_hold RENAME TO old_hold;
CREATE TABLE folder_hold (
    request_id TEXT PRIMARY KEY REFERENCES request(request_id),
    notice TEXT CHECK(notice IN ('default','choice','assigned','outside'))
) STRICT;
INSERT INTO folder_hold SELECT * FROM old_hold;
DROP TABLE old_hold;
PRAGMA user_version=20;
COMMIT;
