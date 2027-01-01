BEGIN IMMEDIATE;
-- A scheduled request runs from a tick; only a Discord original can authorize one.
DROP VIEW wake_origin;
CREATE VIEW wake_origin AS
SELECT r.* FROM standing r JOIN owner_input o USING(request_id)
WHERE r.stop_ref IS NULL AND r.letter->>'$.original' IS NULL;

CREATE TRIGGER stop_occurrences AFTER INSERT ON stopped
BEGIN
    INSERT INTO stopped
    SELECT s.service,s.space,s.room,s.message FROM request r
    JOIN tick t ON t.request_id=r.request_id JOIN request s ON s.request_id=t.tick_id
    WHERE (r.service,r.space,r.room,r.message)=(NEW.service,NEW.space,NEW.room,NEW.message)
    ON CONFLICT DO NOTHING;
END;
CREATE INDEX ticks_by_source ON tick(request_id);
PRAGMA user_version=28;
COMMIT;
