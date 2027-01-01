BEGIN IMMEDIATE;
ALTER TABLE alarm ADD COLUMN cause TEXT;
CREATE UNIQUE INDEX one_alert ON alarm(request_id,cause) WHERE cause IS NOT NULL;
CREATE VIEW alert_batch AS
SELECT tick_id AS batch_id FROM tick JOIN alarm USING(alarm_id) WHERE cause IS NOT NULL;
CREATE VIEW delivery_cause AS
SELECT batch_id,request_id,'delivery:'||coalesce(tick_id,request_id) AS cause
FROM publication LEFT JOIN alert_batch a USING(batch_id) WHERE a.batch_id IS NULL;
PRAGMA user_version=26;
COMMIT;
