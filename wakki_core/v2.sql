BEGIN IMMEDIATE;
ALTER TABLE part ADD COLUMN retry REAL NOT NULL DEFAULT 0;
ALTER TABLE part ADD COLUMN files TEXT NOT NULL DEFAULT '[]';
CREATE UNIQUE INDEX nonce_key ON part(substr(part_id,1,24));
ALTER TABLE work ADD COLUMN inspect INTEGER NOT NULL DEFAULT 0 CHECK(inspect IN (0,1));

CREATE TABLE boundary (
    service TEXT NOT NULL, space TEXT NOT NULL, room TEXT NOT NULL,
    cursor TEXT NOT NULL, initial TEXT NOT NULL, started REAL, ticket TEXT UNIQUE,
    retry REAL NOT NULL DEFAULT 0,
    CHECK ((started IS NULL)=(ticket IS NULL)),
    PRIMARY KEY(service,space,room)
) STRICT;
CREATE TABLE warning (
    ticket TEXT PRIMARY KEY, content TEXT NOT NULL
) STRICT;
CREATE TABLE stopped (
    service TEXT NOT NULL, space TEXT NOT NULL, room TEXT NOT NULL, message TEXT NOT NULL,
    PRIMARY KEY(service,space,room,message)
) STRICT;
CREATE TABLE button (
    code TEXT PRIMARY KEY,
    label TEXT NOT NULL,
    part_id TEXT NOT NULL REFERENCES part(part_id),
    clicked_on TEXT,
    interaction TEXT UNIQUE
    CHECK ((clicked_on IS NULL)=(interaction IS NULL))
) STRICT;
CREATE TABLE inspection (
    call_id TEXT PRIMARY KEY REFERENCES invocation(call_id),
    deadline REAL NOT NULL,
    finished INTEGER NOT NULL DEFAULT 0 CHECK(finished IN (0,1))
) STRICT;
CREATE TABLE echo (
    part_id TEXT PRIMARY KEY REFERENCES part(part_id),
    message TEXT NOT NULL
) STRICT;
CREATE TABLE changed (
    request_id TEXT PRIMARY KEY REFERENCES request(request_id),
    latest TEXT NOT NULL
) STRICT;
CREATE TABLE refresh (
    request_id TEXT PRIMARY KEY REFERENCES request(request_id)
) STRICT;
CREATE TABLE removed (
    service TEXT NOT NULL, space TEXT NOT NULL, room TEXT NOT NULL,
    PRIMARY KEY(service,space,room)
) STRICT;

CREATE VIEW runnable AS
SELECT r.rowid AS ordinal,r.* FROM request r
WHERE NOT EXISTS (SELECT 1 FROM removed d WHERE
    (d.service,d.space,d.room)=(r.service,r.space,r.room))
AND NOT EXISTS (SELECT 1 FROM stopped s WHERE
    (s.service,s.space,s.room,s.message)=(r.service,r.space,r.room,r.message))
AND NOT EXISTS (SELECT 1 FROM boundary b WHERE
    (b.service,b.space,b.room)=(r.service,r.space,r.room) AND b.started IS NOT NULL);
PRAGMA user_version = 2;
COMMIT;
