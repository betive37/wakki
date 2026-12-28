BEGIN IMMEDIATE;
CREATE TABLE work (
    work_id TEXT PRIMARY KEY,
    session_id TEXT NOT NULL UNIQUE,
    service TEXT NOT NULL,
    space TEXT NOT NULL,
    room TEXT NOT NULL,
    conversation TEXT NOT NULL,
    UNIQUE(service,space,room,conversation),
    UNIQUE(session_id,service,space,room,conversation)
) STRICT;

-- A received message is itself the queued request. There is no second insert to lose.
CREATE TABLE request (
    request_id TEXT PRIMARY KEY,
    session_id TEXT NOT NULL,
    letter TEXT NOT NULL,
    service TEXT GENERATED ALWAYS AS (letter ->> '$.source.service') STORED NOT NULL,
    space TEXT GENERATED ALWAYS AS (letter ->> '$.source.space') STORED NOT NULL,
    room TEXT GENERATED ALWAYS AS (letter ->> '$.source.room') STORED NOT NULL,
    message TEXT GENERATED ALWAYS AS (letter ->> '$.source.message') STORED NOT NULL,
    conversation TEXT GENERATED ALWAYS AS (letter ->> '$.conversation') STORED NOT NULL,
    UNIQUE(service,space,room,message),
    UNIQUE(request_id,session_id),
    FOREIGN KEY(session_id,service,space,room,conversation)
        REFERENCES work(session_id,service,space,room,conversation)
) STRICT;

CREATE TABLE invocation (
    call_id TEXT PRIMARY KEY,
    request_id TEXT NOT NULL,
    session_id TEXT NOT NULL,
    model TEXT NOT NULL,
    phase TEXT NOT NULL CHECK (phase IN ('running','replaced','answered')),
    FOREIGN KEY(request_id,session_id) REFERENCES request(request_id,session_id),
    UNIQUE(call_id,phase)
) STRICT;
CREATE UNIQUE INDEX current_call ON invocation(request_id) WHERE phase <> 'replaced';
CREATE UNIQUE INDEX serial_session ON invocation(session_id) WHERE phase = 'running';

CREATE TABLE part (
    part_id TEXT PRIMARY KEY,
    call_id TEXT NOT NULL,
    answered TEXT GENERATED ALWAYS AS ('answered') STORED,
    position INTEGER NOT NULL CHECK (position >= 0),
    body TEXT NOT NULL CHECK (body <> ''),
    sending INTEGER NOT NULL DEFAULT 0 CHECK (sending IN (0,1)),
    held INTEGER NOT NULL DEFAULT 0 CHECK (held IN (0,1) AND (held=0 OR sending=1)),
    posted TEXT CHECK (posted IS NULL OR (sending = 1 AND held=0 AND posted <> '')),
    UNIQUE(call_id,position),
    FOREIGN KEY(call_id,answered) REFERENCES invocation(call_id,phase)
) STRICT;

CREATE TRIGGER send_in_order BEFORE UPDATE OF sending ON part
WHEN NEW.sending = 1 AND NEW.position > 0 AND NOT EXISTS (
    SELECT 1 FROM part WHERE call_id=NEW.call_id AND position=NEW.position-1
    AND posted IS NOT NULL
)
BEGIN SELECT RAISE(ABORT,'Unconfirmed predecessor'); END;

CREATE TABLE inbox (
    work_id TEXT NOT NULL REFERENCES work(work_id),
    event TEXT NOT NULL,
    report TEXT NOT NULL,
    PRIMARY KEY(work_id,event)
) STRICT;
PRAGMA user_version = 1;
COMMIT;
