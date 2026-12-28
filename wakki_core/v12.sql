BEGIN IMMEDIATE;
DROP VIEW runnable;
DROP VIEW pending_batch;
-- One place decides whether an original still permits an external effect.
CREATE VIEW standing AS
SELECT r.rowid AS ordinal,r.*,
    NOT EXISTS (SELECT 1 FROM removed d WHERE
        (d.service,d.space,d.room)=(r.service,r.space,r.room))
    AND NOT EXISTS (SELECT 1 FROM stopped s WHERE
        (s.service,s.space,s.room,s.message)=(r.service,r.space,r.room,r.message)) AS alive,
    NOT EXISTS (SELECT 1 FROM boundary b WHERE
        (b.service,b.space,b.room)=(r.service,r.space,r.room) AND b.started IS NOT NULL) AS checked
FROM request r;
CREATE VIEW runnable AS SELECT * FROM standing WHERE alive AND checked;
-- A hold belongs to the whole publication, even after its first part is confirmed.
CREATE INDEX unposted ON part(batch_id) WHERE posted IS NULL;
CREATE VIEW pending_batch AS
SELECT DISTINCT batch_id FROM part p WHERE posted IS NULL
    AND NOT EXISTS (SELECT 1 FROM part h WHERE h.batch_id=p.batch_id AND h.held=1);
CREATE VIEW publishable AS
SELECT part_id FROM part p JOIN pending_batch USING(batch_id) JOIN sendable USING(batch_id)
JOIN route USING(batch_id) JOIN runnable USING(request_id)
WHERE posted IS NULL AND NOT EXISTS (SELECT 1 FROM proof WHERE proof.part_id=p.part_id)
AND NOT EXISTS (SELECT 1 FROM part earlier WHERE earlier.batch_id=p.batch_id
    AND earlier.position<p.position AND earlier.posted IS NULL)
AND NOT (position=0 AND batch_id IN (
    SELECT tick_id FROM tick JOIN alarm USING(alarm_id)
    WHERE cancelled OR fulfilled_by IS NOT NULL));
PRAGMA user_version=12;
COMMIT;
