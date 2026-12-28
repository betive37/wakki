BEGIN IMMEDIATE;
ALTER TABLE work ADD COLUMN folder_missing INTEGER NOT NULL DEFAULT 0
    CHECK(folder_missing=0 OR (folder_missing=1 AND folder IS NOT NULL));

-- Keep the wire original for replay comparison. A null body is a consumed command.
CREATE TABLE folder_input (
    request_id TEXT PRIMARY KEY REFERENCES request(request_id),
    body TEXT
) STRICT;
INSERT INTO folder_input
SELECT r.request_id, bound_input(r.letter)
FROM request r JOIN work w USING(session_id) LEFT JOIN folder_hold h USING(request_id)
WHERE had_folders() AND w.folder IS NOT NULL
    AND (h.request_id IS NULL OR h.notice IN ('confirmed','missing')
    OR EXISTS (SELECT 1 FROM invocation i JOIN dispatch USING(call_id)
               WHERE i.request_id=r.request_id))
    AND (r.letter->>'$.content'='!folder' OR r.letter->>'$.content' GLOB '!folder *'
         OR r.letter->>'$.content' GLOB '!folder'||char(10)||'*');
CREATE TRIGGER revised_input AFTER UPDATE OF letter ON request
WHEN OLD.letter IS NOT NEW.letter
BEGIN DELETE FROM folder_input WHERE request_id=NEW.request_id; END;

UPDATE work SET folder_missing=1 WHERE folder IS NOT NULL AND session_id IN (
    SELECT session_id FROM request JOIN folder_hold USING(request_id) WHERE notice='missing'
);
DELETE FROM folder_hold WHERE request_id IN (
    SELECT request_id FROM request JOIN work USING(session_id) WHERE folder IS NOT NULL
);
DROP VIEW executable;
CREATE VIEW executable AS
SELECT r.* FROM runnable r JOIN work w USING(session_id)
WHERE w.folder IS NOT NULL AND NOT w.folder_missing AND NOT EXISTS (
    SELECT 1 FROM folder_input f WHERE f.request_id=r.request_id AND f.body IS NULL
);
PRAGMA user_version=16;
COMMIT;
