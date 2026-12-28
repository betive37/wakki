BEGIN IMMEDIATE;
ALTER TABLE work ADD COLUMN folder TEXT;
ALTER TABLE work ADD COLUMN parent TEXT;
UPDATE work SET folder=initial_folder();
CREATE TABLE folder_choice (
    room TEXT PRIMARY KEY,
    folder TEXT NOT NULL
) STRICT;
PRAGMA user_version=14;
COMMIT;
