BEGIN IMMEDIATE;
ALTER TABLE work ADD COLUMN opened_ms INTEGER;
ALTER TABLE removed ADD COLUMN closed_ms INTEGER;
UPDATE removed SET closed_ms=0;
CREATE TRIGGER room_closed AFTER INSERT ON removed
BEGIN UPDATE removed SET closed_ms=unixepoch()*1000
    WHERE (service,space,room)=(NEW.service,NEW.space,NEW.room); END;
CREATE TABLE runner_alert(call_id TEXT PRIMARY KEY REFERENCES invocation(call_id)) STRICT;
CREATE TRIGGER work_opened AFTER INSERT ON work
BEGIN UPDATE work SET opened_ms=unixepoch()*1000 WHERE work_id=NEW.work_id; END;

CREATE TABLE alarm (
    alarm_id TEXT PRIMARY KEY,
    request_id TEXT NOT NULL REFERENCES request(request_id),
    spec TEXT NOT NULL CHECK(json_valid(spec)),
    due INTEGER GENERATED ALWAYS AS (spec->>'$.due') STORED NOT NULL,
    period INTEGER GENERATED ALWAYS AS (spec->>'$.period') STORED CHECK(period>0),
    destination TEXT GENERATED ALWAYS AS (spec->>'$.destination') STORED NOT NULL,
    cancelled INTEGER NOT NULL DEFAULT 0 CHECK(cancelled IN (0,1)),
    UNIQUE(alarm_id,request_id,destination)
) STRICT;
CREATE TABLE tick (
    tick_id TEXT PRIMARY KEY,
    alarm_id TEXT NOT NULL,
    request_id TEXT NOT NULL,
    destination TEXT NOT NULL,
    cycle INTEGER NOT NULL CHECK(cycle>=0),
    UNIQUE(alarm_id,cycle), UNIQUE(tick_id,request_id,destination),
    FOREIGN KEY(alarm_id,request_id,destination) REFERENCES alarm(alarm_id,request_id,destination)
) STRICT;
CREATE TABLE publication (
    batch_id TEXT PRIMARY KEY,
    request_id TEXT NOT NULL REFERENCES request(request_id),
    call_id TEXT UNIQUE,
    tick_id TEXT UNIQUE,
    phase TEXT GENERATED ALWAYS AS ('answered') STORED,
    destination TEXT GENERATED ALWAYS AS ('room') STORED,
    created INTEGER NOT NULL DEFAULT (unixepoch()),
    CHECK((call_id IS NULL) <> (tick_id IS NULL)),
    CHECK(batch_id=coalesce(call_id,tick_id)),
    FOREIGN KEY(call_id,request_id) REFERENCES invocation(call_id,request_id),
    FOREIGN KEY(call_id,phase) REFERENCES invocation(call_id,phase),
    FOREIGN KEY(tick_id,request_id,destination) REFERENCES tick(tick_id,request_id,destination)
) STRICT;
INSERT INTO publication(batch_id,request_id,call_id)
    SELECT call_id,request_id,call_id FROM invocation WHERE phase='answered';

ALTER TABLE part RENAME TO old_part;
ALTER TABLE button RENAME TO old_button;
ALTER TABLE echo RENAME TO old_echo;
ALTER TABLE inspection RENAME TO old_inspection;
DROP INDEX nonce_key;
DROP TRIGGER send_in_order;
CREATE TABLE part (
    part_id TEXT PRIMARY KEY,
    batch_id TEXT NOT NULL,
    position INTEGER NOT NULL CHECK (position >= 0),
    body TEXT NOT NULL CHECK (body <> ''),
    sending INTEGER NOT NULL DEFAULT 0 CHECK (sending IN (0,1)),
    held INTEGER NOT NULL DEFAULT 0 CHECK (held IN (0,1) AND (held=0 OR sending=1)),
    posted TEXT CHECK (posted IS NULL OR (sending = 1 AND held=0 AND posted <> '')),
    retry REAL NOT NULL DEFAULT 0,
    files TEXT NOT NULL DEFAULT '[]',
    UNIQUE(batch_id,position),
    FOREIGN KEY(batch_id) REFERENCES publication(batch_id)
) STRICT;

CREATE TRIGGER send_in_order BEFORE UPDATE OF sending ON part
WHEN NEW.sending = 1 AND NEW.position > 0 AND NOT EXISTS (
    SELECT 1 FROM part WHERE batch_id=NEW.batch_id AND position=NEW.position-1
    AND posted IS NOT NULL
)
BEGIN SELECT RAISE(ABORT,'Unconfirmed predecessor'); END;


CREATE UNIQUE INDEX nonce_key ON part(substr(part_id,1,24));
INSERT INTO part SELECT part_id,call_id,position,body,sending,held,posted,retry,files
    FROM old_part ORDER BY rowid;
CREATE TABLE button (
    code TEXT PRIMARY KEY,
    label TEXT NOT NULL,
    part_id TEXT NOT NULL REFERENCES part(part_id),
    clicked_on TEXT,
    interaction TEXT UNIQUE
    CHECK ((clicked_on IS NULL)=(interaction IS NULL))
) STRICT;
CREATE TABLE inspection (
    batch_id TEXT PRIMARY KEY REFERENCES publication(batch_id),
    deadline REAL NOT NULL,
    finished INTEGER NOT NULL DEFAULT 0 CHECK(finished IN (0,1))
) STRICT;
CREATE TABLE echo (
    part_id TEXT PRIMARY KEY REFERENCES part(part_id),
    message TEXT NOT NULL
) STRICT;

INSERT INTO button SELECT * FROM old_button ORDER BY rowid;
INSERT INTO echo SELECT * FROM old_echo;
INSERT INTO inspection SELECT * FROM old_inspection;
DROP TABLE old_button;
DROP TABLE old_echo;
DROP TABLE old_inspection;
DROP TABLE old_part;
ALTER TABLE alarm ADD COLUMN fulfilled_by TEXT REFERENCES part(part_id)
    CHECK(fulfilled_by IS NULL OR NOT cancelled);

CREATE VIEW route AS SELECT batch_id,request_id,session_id FROM publication JOIN request USING(request_id);
CREATE VIEW sendable AS SELECT batch_id FROM publication p WHERE tick_id IS NULL OR EXISTS (
    SELECT 1 FROM tick JOIN alarm USING(alarm_id) WHERE tick_id=p.tick_id
    AND NOT cancelled AND fulfilled_by IS NULL
) OR EXISTS (SELECT 1 FROM part WHERE batch_id=p.batch_id AND sending=1);
CREATE TABLE question (
    part_id TEXT PRIMARY KEY REFERENCES part(part_id),
    reply TEXT REFERENCES request(request_id),
    choice TEXT UNIQUE REFERENCES button(code),
    CHECK(reply IS NULL OR choice IS NULL)
) STRICT;
INSERT INTO question(part_id) SELECT DISTINCT part_id FROM button;
CREATE VIEW confirmed_choice AS
SELECT b.part_id,b.code FROM button b JOIN part p USING(part_id)
WHERE b.clicked_on=p.posted AND b.interaction IS NOT NULL
AND NOT EXISTS (SELECT 1 FROM button other WHERE other.part_id=b.part_id
 AND other.clicked_on=p.posted AND other.code<>b.code);
UPDATE question SET choice=(SELECT code FROM confirmed_choice c WHERE c.part_id=question.part_id);
INSERT INTO inbox(work_id,event,report)
SELECT work_id,'choices:'||part_id,json_object('work',work_id,'event','choices:'||part_id,
       'content',part_id||': Multiple past choices. Specify the supporting message ID.')
FROM button JOIN part USING(part_id) JOIN route USING(batch_id) JOIN work USING(session_id)
WHERE clicked_on=posted AND interaction IS NOT NULL
GROUP BY work_id,part_id HAVING count(*)>1
ON CONFLICT DO NOTHING;
CREATE TRIGGER confirm_click AFTER UPDATE OF interaction ON button
BEGIN
    UPDATE question SET choice=NEW.code WHERE part_id=NEW.part_id
    AND reply IS NULL AND choice IS NULL AND EXISTS (
        SELECT 1 FROM confirmed_choice WHERE code=NEW.code);
END;
CREATE TRIGGER confirm_early_click AFTER UPDATE OF posted ON part
BEGIN
    UPDATE question SET choice=(SELECT code FROM confirmed_choice WHERE part_id=NEW.part_id)
    WHERE part_id=NEW.part_id AND choice IS NULL AND reply IS NULL;
END;
CREATE VIEW open_question AS
SELECT q.part_id,work_id,session_id,request_id,body,posted FROM question q JOIN part USING(part_id)
JOIN route USING(batch_id) JOIN work USING(session_id) JOIN request r USING(request_id,session_id)
WHERE reply IS NULL AND choice IS NULL AND posted IS NOT NULL
AND NOT EXISTS (SELECT 1 FROM stopped s WHERE
    (s.service,s.space,s.room,s.message)=(r.service,r.space,r.room,r.message));
CREATE TRIGGER apply_pending_edit AFTER UPDATE OF phase ON invocation
WHEN NEW.phase='replaced' AND EXISTS(SELECT 1 FROM changed WHERE request_id=NEW.request_id)
AND NOT EXISTS (SELECT 1 FROM dispatch JOIN invocation USING(call_id)
                WHERE request_id=NEW.request_id)
BEGIN
    UPDATE request SET letter=(SELECT latest FROM changed WHERE request_id=NEW.request_id)
    WHERE request_id=NEW.request_id;
    DELETE FROM changed WHERE request_id=NEW.request_id;
END;
CREATE TABLE remote (
    ticket TEXT PRIMARY KEY,
    call_id TEXT NOT NULL REFERENCES invocation(call_id),
    digest TEXT NOT NULL,
    exit_code INTEGER
) STRICT;
CREATE INDEX publication_request ON publication(request_id);
CREATE INDEX tick_source ON tick(request_id);
PRAGMA user_version=4;
COMMIT;
