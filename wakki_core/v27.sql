BEGIN IMMEDIATE;
-- NULL is ordinary mail, an empty reference addresses the current task.
ALTER TABLE request ADD COLUMN stop_ref TEXT CHECK(stop_ref IS NULL OR message IS NOT NULL);
CREATE INDEX pending_stop ON request(room) WHERE stop_ref IS NOT NULL AND finished=0;
-- Only owner tasks can authorize a wake. Folder and stop receipts cannot.
CREATE VIEW wake_origin AS
SELECT r.* FROM standing r JOIN owner_input o USING(request_id)
WHERE r.stop_ref IS NULL;
DROP VIEW unavailable_work;
CREATE VIEW unavailable_work AS
SELECT w.session_id FROM work w WHERE w.folder IS NULL
OR EXISTS (SELECT 1 FROM removed d WHERE (d.service,d.space,d.room)=(w.service,w.space,w.room))
OR EXISTS (SELECT 1 FROM invocation i JOIN standing s USING(request_id)
    WHERE i.session_id=w.session_id AND phase='running'
    AND (NOT s.alive OR call_id IN (SELECT call_id FROM runner_alert)
         OR call_id IN (SELECT call_id FROM outcome)
         OR call_id IN (SELECT call_id FROM opening WHERE failures=4)))
OR NOT EXISTS (SELECT 1 FROM wake_origin r WHERE r.session_id=w.session_id AND r.alive AND
    (r.finished=0 OR r.message=(SELECT message FROM wake_origin last
       WHERE last.session_id=w.session_id ORDER BY length(message) DESC,message DESC LIMIT 1)
     OR EXISTS (SELECT 1 FROM invocation i JOIN request n
       ON n.letter->>'$.during'=i.call_id WHERE i.request_id=r.request_id
       AND n.message IS NULL AND n.finished=0)));

-- An already issued notice may need settlement, not forwarding or a second run.
CREATE VIEW blocked_notice AS
SELECT n.request_id FROM request n
WHERE n.message IS NULL AND n.finished=0
AND NOT EXISTS (SELECT 1 FROM dispatch d JOIN invocation i USING(call_id)
                WHERE i.request_id=n.request_id)
AND (n.session_id IN (SELECT session_id FROM unavailable_work) OR EXISTS (
    SELECT 1 FROM invocation i JOIN standing r USING(request_id)
    WHERE i.call_id=n.letter->>'$.during' AND NOT r.alive));

DROP VIEW executable;
CREATE VIEW executable AS
SELECT r.* FROM runnable r JOIN work w USING(session_id)
WHERE w.folder IS NOT NULL AND NOT w.folder_missing AND r.stop_ref IS NULL
AND (EXISTS (SELECT 1 FROM owner_input o WHERE o.request_id=r.request_id)
     OR (r.message IS NULL AND NOT EXISTS (
         SELECT 1 FROM blocked_notice n WHERE n.request_id=r.request_id)));

-- Stopping a task does not withdraw its unresolved directory constraint.
CREATE VIEW folder_source AS
SELECT r.* FROM standing r WHERE r.stop_ref IS NULL AND (r.alive OR EXISTS (
    SELECT 1 FROM request cmd JOIN folder_hold h ON h.request_id=r.request_id
    WHERE cmd.session_id=r.session_id AND cmd.stop_ref=r.message AND cmd.finished));
PRAGMA user_version=27;
COMMIT;
