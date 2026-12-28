BEGIN IMMEDIATE;
DROP TRIGGER opened;
CREATE TRIGGER opened AFTER INSERT ON dispatch
BEGIN
    DELETE FROM opening WHERE call_id=NEW.call_id;
    DELETE FROM runner_alert WHERE call_id=NEW.call_id;
END;

ALTER TABLE folder_hold ADD COLUMN notified TEXT NOT NULL DEFAULT '[]'
    CHECK(json_type(notified)='array');
UPDATE folder_hold SET notified=json_array(notice) WHERE notice IS NOT NULL;

PRAGMA user_version=25;
COMMIT;
