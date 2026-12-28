BEGIN IMMEDIATE;
CREATE TABLE workspace (
    singleton INTEGER PRIMARY KEY CHECK(singleton=1),
    directory TEXT NOT NULL
) STRICT;
INSERT INTO workspace VALUES (1,initial_folder());

-- A held original can receive a reply through the outbox, but never a model call.
CREATE TABLE folder_hold (
    request_id TEXT PRIMARY KEY REFERENCES request(request_id),
    notice TEXT CHECK(notice IN ('default','choice','assigned','confirmed','missing'))
) STRICT;
CREATE VIEW executable AS
SELECT r.* FROM runnable r JOIN work w USING(session_id)
WHERE w.folder IS NOT NULL AND NOT EXISTS (
    SELECT 1 FROM folder_hold h WHERE h.request_id=r.request_id
);
DROP VIEW pending;
CREATE VIEW pending AS
SELECT r.* FROM executable r WHERE NOT EXISTS (
    SELECT 1 FROM invocation i WHERE i.request_id=r.request_id AND i.phase <> 'replaced'
) AND NOT EXISTS (
    SELECT 1 FROM invocation i WHERE i.session_id=r.session_id AND i.phase='running'
);
CREATE TRIGGER fixed_directory BEFORE UPDATE OF folder ON work
WHEN OLD.folder IS NOT NULL AND NEW.folder IS NOT OLD.folder
BEGIN SELECT RAISE(ABORT,'Working directory already assigned'); END;
PRAGMA user_version=15;
COMMIT;
