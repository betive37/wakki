BEGIN IMMEDIATE;
INSERT INTO policy SELECT work_id,initial_policy() FROM work
    WHERE NOT EXISTS (SELECT 1 FROM policy p WHERE p.work_id=work.work_id);
CREATE TRIGGER request_policy BEFORE INSERT ON request
WHEN NOT EXISTS (SELECT 1 FROM work JOIN policy USING(work_id)
                 WHERE session_id=NEW.session_id)
BEGIN SELECT raise(ABORT,'request needs a policy'); END;
CREATE TRIGGER keep_policy BEFORE DELETE ON policy
BEGIN SELECT raise(ABORT,'policy cannot be removed'); END;
CREATE TRIGGER fixed_work BEFORE UPDATE OF work_id ON policy
BEGIN SELECT raise(ABORT,'policy cannot move'); END;
CREATE TRIGGER valid_policy BEFORE INSERT ON policy
WHEN NOT (NEW.config='{"manual":true}' OR
          coalesce(json_type(NEW.config,'$.models')='array'
                   AND json_array_length(NEW.config,'$.models')>0,0))
BEGIN SELECT raise(ABORT,'empty policy'); END;
CREATE TRIGGER valid_replacement BEFORE UPDATE OF config ON policy
WHEN NOT coalesce(json_type(NEW.config,'$.models')='array'
                  AND json_array_length(NEW.config,'$.models')>0,0)
BEGIN SELECT raise(ABORT,'invalid replacement'); END;
CREATE TABLE private_receipt(number TEXT PRIMARY KEY) STRICT;
PRAGMA user_version=7;
COMMIT;
