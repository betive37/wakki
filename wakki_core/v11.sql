PRAGMA foreign_keys=OFF;
PRAGMA legacy_alter_table=ON;
BEGIN IMMEDIATE;
DROP VIEW sendable;
DROP TRIGGER send_in_order;
DROP TRIGGER confirm_early_click;
DROP INDEX nonce_key;
ALTER TABLE part RENAME TO previous_part;
CREATE TABLE part (
    part_id TEXT PRIMARY KEY,
    batch_id TEXT NOT NULL,
    position INTEGER NOT NULL CHECK (position >= 0),
    body TEXT NOT NULL CHECK (body <> ''),
    issued INTEGER NOT NULL DEFAULT 0 CHECK (issued IN (0,1)),
    held INTEGER NOT NULL DEFAULT 0 CHECK (held IN (0,1)),
    posted TEXT CHECK (posted IS NULL OR (issued = 1 AND posted <> '')),
    retry REAL NOT NULL DEFAULT 0,
    files TEXT NOT NULL DEFAULT '[]',
    limited REAL NOT NULL DEFAULT 0,
    UNIQUE(batch_id,position),
    FOREIGN KEY(batch_id) REFERENCES publication(batch_id)
) STRICT;

CREATE TRIGGER send_in_order BEFORE UPDATE OF issued ON part
WHEN NEW.issued = 1 AND NEW.position > 0 AND NOT EXISTS (
    SELECT 1 FROM part WHERE batch_id=NEW.batch_id AND position=NEW.position-1
    AND posted IS NOT NULL
)
BEGIN SELECT RAISE(ABORT,'Unconfirmed predecessor'); END;


CREATE UNIQUE INDEX nonce_key ON part(substr(part_id,1,24));
INSERT INTO part SELECT * FROM previous_part ORDER BY rowid;
DROP TABLE previous_part;
CREATE TRIGGER issued_once BEFORE UPDATE OF issued ON part
WHEN OLD.issued AND NOT NEW.issued BEGIN SELECT RAISE(ABORT,'Already issued'); END;
CREATE VIEW sendable AS SELECT batch_id FROM publication p WHERE tick_id IS NULL OR EXISTS (
    SELECT 1 FROM tick JOIN alarm USING(alarm_id) WHERE tick_id=p.tick_id
    AND NOT cancelled AND fulfilled_by IS NULL
) OR EXISTS (SELECT 1 FROM part WHERE batch_id=p.batch_id AND issued=1);
CREATE VIEW pending_batch AS
    SELECT batch_id FROM part WHERE posted IS NULL GROUP BY batch_id HAVING max(held)=0;
CREATE TRIGGER confirm_early_click AFTER UPDATE OF posted ON part
BEGIN
    UPDATE question SET choice=(SELECT code FROM confirmed_choice WHERE part_id=NEW.part_id)
    WHERE part_id=NEW.part_id AND choice IS NULL AND reply IS NULL;
END;

-- All positive observations go through one receipt key, including held publications.
ALTER TABLE echo RENAME TO previous_echo;
CREATE TABLE proof (
    part_id TEXT NOT NULL REFERENCES part(part_id),
    message TEXT NOT NULL CHECK (message <> ''),
    PRIMARY KEY(part_id,message)
) STRICT;
CREATE TRIGGER require_issue BEFORE INSERT ON proof
WHEN NOT EXISTS (SELECT 1 FROM part WHERE part_id=NEW.part_id AND issued=1)
BEGIN SELECT RAISE(ABORT,'Unissued receipt'); END;
CREATE TRIGGER accept_proof AFTER INSERT ON proof
BEGIN
    UPDATE part SET posted=NEW.message WHERE part_id=NEW.part_id AND posted IS NULL
        AND NOT EXISTS (SELECT 1 FROM proof WHERE part_id=NEW.part_id AND message<>NEW.message);
    INSERT INTO warning SELECT 'proof:'||NEW.part_id,
        NEW.part_id||': conflicting message IDs '||message||' / '||NEW.message FROM proof
        WHERE part_id=NEW.part_id AND message<>NEW.message ON CONFLICT DO NOTHING;
    UPDATE part SET posted=NULL,held=1 WHERE part_id=NEW.part_id AND EXISTS (
        SELECT 1 FROM proof WHERE part_id=NEW.part_id AND message<>NEW.message);
END;
INSERT INTO proof SELECT part_id,posted FROM part WHERE posted IS NOT NULL;
INSERT OR IGNORE INTO proof SELECT * FROM previous_echo;
DROP TABLE previous_echo;
CREATE TEMP TABLE checked (errors INTEGER CHECK(errors=0));
INSERT INTO checked SELECT count(*) FROM pragma_foreign_key_check;
DROP TABLE checked;
PRAGMA user_version=11;
COMMIT;
PRAGMA legacy_alter_table=OFF;
PRAGMA foreign_keys=ON;
