PRAGMA legacy_alter_table=ON;
BEGIN IMMEDIATE;

-- Existing holds start their first identifiable episode at upgrade.
ALTER TABLE runner_alert RENAME TO old_runner_alert;
CREATE TABLE runner_alert (
    call_id TEXT PRIMARY KEY REFERENCES invocation(call_id),
    episode TEXT NOT NULL DEFAULT (lower(hex(randomblob(16))))
) STRICT;
INSERT INTO runner_alert(call_id) SELECT call_id FROM old_runner_alert;
DROP TABLE old_runner_alert;

ALTER TABLE opening RENAME TO old_opening;
CREATE TABLE opening (
    call_id TEXT PRIMARY KEY REFERENCES invocation(call_id),
    failures INTEGER NOT NULL CHECK(failures BETWEEN 1 AND 4),
    retry REAL NOT NULL CHECK(retry>=0),
    episode TEXT NOT NULL DEFAULT (lower(hex(randomblob(16))))
) STRICT;
INSERT INTO opening(call_id,failures,retry) SELECT call_id,failures,retry FROM old_opening;
DROP TABLE old_opening;

ALTER TABLE folder_hold RENAME TO old_folder_hold;
CREATE TABLE folder_hold (
    request_id TEXT PRIMARY KEY REFERENCES request(request_id),
    notice TEXT CHECK(notice IN ('default','choice','assigned','outside','reserved'))
) STRICT;
INSERT INTO folder_hold SELECT * FROM old_folder_hold;
DROP TABLE old_folder_hold;

PRAGMA user_version=24;
COMMIT;
PRAGMA legacy_alter_table=OFF;
