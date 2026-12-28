BEGIN IMMEDIATE;
-- Older reservations cannot prove which directives were invalid when selected.
INSERT INTO warning
SELECT 'folder:review:'||c.room,
       c.room||': Previous folder reservation kept. Confirm it again for unresolved directives.'
FROM folder_choice c WHERE EXISTS (
    SELECT 1 FROM standing s JOIN folder_hold USING(request_id)
    WHERE s.room=c.room AND s.alive
);
DROP TRIGGER revised_correction;
ALTER TABLE folder_choice DROP COLUMN corrects;
ALTER TABLE folder_choice ADD COLUMN corrections TEXT NOT NULL DEFAULT '{}'
    CHECK(json_type(corrections)='object');
PRAGMA user_version=23;
COMMIT;
