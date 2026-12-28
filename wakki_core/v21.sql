BEGIN IMMEDIATE;
-- Existing ledgers retain the trigger text that was installed at version 11.
DROP TRIGGER accept_proof;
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
PRAGMA user_version=21;
COMMIT;
