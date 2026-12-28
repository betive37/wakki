PRAGMA foreign_keys=OFF;
PRAGMA legacy_alter_table=ON;
BEGIN IMMEDIATE;
CREATE TABLE progress (
    report_id TEXT PRIMARY KEY,
    request_id TEXT NOT NULL,
    handler TEXT NOT NULL CHECK(handler IN ('lead','work')),
    payload TEXT NOT NULL CHECK(json_valid(payload)),
    call_id TEXT GENERATED ALWAYS AS (payload->>'$.call') STORED NOT NULL,
    event TEXT GENERATED ALWAYS AS (payload->>'$.event') STORED NOT NULL,
    needs TEXT GENERATED ALWAYS AS (payload->>'$.needs') STORED NOT NULL
        CHECK(needs IN ('lead','owner','none')),
    destination TEXT GENERATED ALWAYS AS (
        CASE WHEN handler='lead' OR needs='lead' THEN 'lead' ELSE 'room' END
    ) STORED NOT NULL,
    UNIQUE(call_id,event), UNIQUE(report_id,destination),
    UNIQUE(report_id,request_id,destination),
    FOREIGN KEY(call_id,request_id) REFERENCES invocation(call_id,request_id)
) STRICT;
CREATE TABLE lead_receipt (
    report_id TEXT PRIMARY KEY,
    destination TEXT GENERATED ALWAYS AS ('lead') STORED,
    FOREIGN KEY(report_id,destination) REFERENCES progress(report_id,destination)
) STRICT;
ALTER TABLE publication RENAME TO old_publication;
CREATE TABLE publication (
    batch_id TEXT PRIMARY KEY,
    request_id TEXT NOT NULL REFERENCES request(request_id),
    call_id TEXT UNIQUE,
    tick_id TEXT UNIQUE,
    report_id TEXT UNIQUE,
    phase TEXT GENERATED ALWAYS AS ('answered') STORED,
    destination TEXT GENERATED ALWAYS AS ('room') STORED,
    created INTEGER NOT NULL DEFAULT (unixepoch()),
    CHECK((call_id IS NOT NULL)+(tick_id IS NOT NULL)+(report_id IS NOT NULL)=1),
    CHECK(batch_id=coalesce(call_id,tick_id,report_id)),
    FOREIGN KEY(call_id,request_id) REFERENCES invocation(call_id,request_id),
    FOREIGN KEY(call_id,phase) REFERENCES invocation(call_id,phase),
    FOREIGN KEY(tick_id,request_id,destination) REFERENCES tick(tick_id,request_id,destination),
    FOREIGN KEY(report_id,request_id,destination) REFERENCES progress(report_id,request_id,destination)
) STRICT;
INSERT INTO publication(batch_id,request_id,call_id,tick_id,created)
    SELECT batch_id,request_id,call_id,tick_id,created FROM old_publication;
DROP TABLE old_publication;
CREATE INDEX publication_request ON publication(request_id);
CREATE TEMP TABLE validate_references (errors INTEGER CHECK(errors=0));
INSERT INTO validate_references SELECT count(*) FROM pragma_foreign_key_check;
DROP TABLE validate_references;
PRAGMA user_version=5;
COMMIT;
PRAGMA legacy_alter_table=OFF;
PRAGMA foreign_keys=ON;
