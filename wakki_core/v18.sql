BEGIN IMMEDIATE;
-- An unconfigured service follows its launch directory until folders are enabled.
ALTER TABLE workspace ADD COLUMN pinned INTEGER NOT NULL DEFAULT 0 CHECK(pinned IN (0,1));
UPDATE workspace SET pinned=1 WHERE EXISTS (SELECT 1 FROM work WHERE folder<>directory)
    OR EXISTS (SELECT 1 FROM folder_choice) OR EXISTS (SELECT 1 FROM folder_hold)
    OR EXISTS (SELECT 1 FROM folder_input);
DROP TRIGGER fixed_directory;
CREATE TRIGGER fixed_directory BEFORE UPDATE OF folder ON work
WHEN OLD.folder IS NOT NULL AND NEW.folder IS NOT OLD.folder AND NOT EXISTS (
    SELECT 1 FROM workspace WHERE pinned=0 AND NEW.folder=directory
)
BEGIN SELECT RAISE(ABORT,'Working directory already assigned'); END;
CREATE TRIGGER follow_service AFTER UPDATE OF directory ON workspace
WHEN NOT OLD.pinned AND OLD.directory<>NEW.directory
BEGIN
    UPDATE work SET folder=NEW.directory, folder_missing=0 WHERE folder=OLD.directory;
END;

-- Command-only originals are complete even if their quoted context changes.
CREATE VIEW owner_input AS
SELECT r.* FROM request r WHERE r.message IS NOT NULL AND NOT EXISTS (
    SELECT 1 FROM folder_input f WHERE f.request_id=r.request_id AND f.body IS NULL
);
DELETE FROM refresh WHERE request_id NOT IN (SELECT request_id FROM owner_input);
PRAGMA user_version=18;
COMMIT;
