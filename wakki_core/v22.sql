BEGIN IMMEDIATE;
-- A local correction applies only to the held original, not a later directive.
ALTER TABLE folder_choice ADD COLUMN corrects TEXT REFERENCES request(request_id);
CREATE TRIGGER revised_correction AFTER UPDATE OF letter ON request
WHEN substr(OLD.letter->>'$.content',1,instr((OLD.letter->>'$.content')||char(10),char(10))-1)
  IS NOT substr(NEW.letter->>'$.content',1,instr((NEW.letter->>'$.content')||char(10),char(10))-1)
BEGIN UPDATE folder_choice SET corrects=NULL WHERE room=NEW.room AND corrects=NEW.request_id; END;
PRAGMA user_version=22;
COMMIT;
