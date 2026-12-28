PRAGMA foreign_keys=OFF;
PRAGMA legacy_alter_table=ON;
BEGIN IMMEDIATE;
ALTER TABLE request RENAME TO old_request;
CREATE TABLE request (
    request_id TEXT PRIMARY KEY,
    session_id TEXT NOT NULL,
    letter TEXT NOT NULL,
    service TEXT GENERATED ALWAYS AS (letter ->> '$.source.service') STORED NOT NULL,
    space TEXT GENERATED ALWAYS AS (letter ->> '$.source.space') STORED NOT NULL,
    room TEXT GENERATED ALWAYS AS (letter ->> '$.source.room') STORED NOT NULL,
    message TEXT GENERATED ALWAYS AS (letter ->> '$.source.message') STORED,
    conversation TEXT GENERATED ALWAYS AS (letter ->> '$.conversation') STORED NOT NULL,
    CHECK (CASE WHEN message IS NOT NULL THEN
        json_type(letter,'$.kind') IS NULL AND json_type(letter,'$.items') IS NULL
        AND json_type(letter,'$.author') IS 'text' AND json_type(letter,'$.source.after') IS NULL
    ELSE
        (letter ->> '$.kind') IS 'notice' AND json_type(letter,'$.author') IS NULL
        AND json_type(letter,'$.source.message') IS NULL
        AND json_type(letter,'$.source.after') IS 'text'
        AND json_type(letter,'$.items') IS 'array' AND json_array_length(letter,'$.items')>0
    END),
    UNIQUE(service,space,room,message),
    UNIQUE(request_id,session_id),
    FOREIGN KEY(session_id,service,space,room,conversation)
        REFERENCES work(session_id,service,space,room,conversation)
) STRICT;
INSERT INTO request(rowid,request_id,session_id,letter)
SELECT rowid,request_id,session_id,letter FROM old_request;
DROP TABLE old_request;
CREATE TRIGGER request_policy BEFORE INSERT ON request
WHEN NOT EXISTS (SELECT 1 FROM work JOIN policy USING(work_id)
                 WHERE session_id=NEW.session_id)
BEGIN SELECT raise(ABORT,'request needs a policy'); END;
CREATE TRIGGER revised_input AFTER UPDATE OF letter ON request
WHEN OLD.letter IS NOT NEW.letter
BEGIN DELETE FROM folder_input WHERE request_id=NEW.request_id; END;
CREATE TRIGGER fixed_input BEFORE UPDATE OF letter ON request
WHEN (NEW.message IS NULL)<>(OLD.message IS NULL) OR
    (OLD.message IS NULL AND EXISTS (SELECT 1 FROM invocation WHERE request_id=OLD.request_id))
BEGIN SELECT raise(ABORT,'Cannot replace an assigned notice or change the input source'); END;
CREATE INDEX local_input ON request(session_id) WHERE message IS NULL;

-- Before dispatch a reservation has no side effects. A continuation does.
CREATE VIEW unissued_notice AS
SELECT i.session_id,i.request_id,i.call_id FROM invocation i JOIN request r USING(request_id)
WHERE r.message IS NULL AND i.phase='running' AND NOT EXISTS (
    SELECT 1 FROM invocation prior JOIN dispatch USING(call_id)
    WHERE prior.request_id=i.request_id
);

-- No task is created by a notification. A blocked task belongs to the lead.
CREATE VIEW unavailable_work AS
SELECT w.session_id FROM work w WHERE w.folder IS NULL
OR EXISTS (SELECT 1 FROM removed d WHERE (d.service,d.space,d.room)=(w.service,w.space,w.room))
OR EXISTS (SELECT 1 FROM invocation i WHERE i.session_id=w.session_id AND phase='running'
    AND (call_id IN (SELECT call_id FROM runner_alert)
         OR call_id IN (SELECT call_id FROM outcome)
         OR call_id IN (SELECT call_id FROM opening WHERE failures=4)))
OR EXISTS (SELECT 1 FROM stopped s WHERE (s.service,s.space,s.room)=(w.service,w.space,w.room)
    AND s.message=(SELECT message FROM request r WHERE r.session_id=w.session_id
        AND message IS NOT NULL ORDER BY length(message) DESC,message DESC LIMIT 1));

DROP VIEW pending;
CREATE VIEW pending AS
WITH waiting AS (
    SELECT r.* FROM executable r WHERE NOT EXISTS (
        SELECT 1 FROM invocation i WHERE i.request_id=r.request_id AND i.phase <> 'replaced'
    ) AND NOT EXISTS (
        SELECT 1 FROM invocation i WHERE i.session_id=r.session_id AND i.phase='running'
    )
)
SELECT * FROM waiting r WHERE message IS NOT NULL OR (
    NOT EXISTS (SELECT 1 FROM warning WHERE ticket='forward:'||r.request_id)
    AND NOT EXISTS (SELECT 1 FROM waiting o WHERE o.session_id=r.session_id
                    AND o.message IS NOT NULL)
);
CREATE TRIGGER owner_alarm BEFORE INSERT ON alarm
WHEN EXISTS (SELECT 1 FROM request WHERE request_id=NEW.request_id AND message IS NULL)
BEGIN SELECT raise(ABORT,'A notice cannot authorize a reminder'); END;
CREATE TRIGGER owner_question BEFORE INSERT ON question
WHEN EXISTS (SELECT 1 FROM part JOIN route USING(batch_id) JOIN request USING(request_id)
             WHERE part_id=NEW.part_id AND message IS NULL)
BEGIN SELECT raise(ABORT,'A notice cannot open a decision'); END;
CREATE TRIGGER owner_progress BEFORE INSERT ON progress
WHEN EXISTS (SELECT 1 FROM request WHERE request_id=NEW.request_id AND message IS NULL)
BEGIN SELECT raise(ABORT,'A notice has only its final response'); END;
CREATE TRIGGER owner_authority BEFORE INSERT ON remote
WHEN EXISTS (SELECT 1 FROM invocation JOIN request USING(request_id)
             WHERE call_id=NEW.call_id AND message IS NULL)
BEGIN SELECT raise(ABORT,'A notice cannot authorize remote operations'); END;
CREATE TEMP TABLE checked (errors INTEGER CHECK(errors=0));
INSERT INTO checked SELECT count(*) FROM pragma_foreign_key_check;
DROP TABLE checked;
PRAGMA user_version=19;
COMMIT;
PRAGMA legacy_alter_table=OFF;
PRAGMA foreign_keys=ON;
