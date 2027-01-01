BEGIN IMMEDIATE;
-- Choices recorded by an older client were acknowledgements, not instructions.
ALTER TABLE button ADD COLUMN follow INTEGER NOT NULL DEFAULT 0 CHECK(follow IN (0,1));
ALTER TABLE question ADD COLUMN follow_up TEXT REFERENCES request(request_id);
CREATE UNIQUE INDEX one_follow_up ON question(follow_up) WHERE follow_up IS NOT NULL;
ALTER TABLE question ADD COLUMN paint_due REAL;
CREATE INDEX repaint ON question(paint_due) WHERE paint_due IS NOT NULL;
CREATE TRIGGER paint_choice AFTER UPDATE OF choice ON question
WHEN NEW.choice IS NOT NULL AND EXISTS(SELECT 1 FROM button WHERE code=NEW.choice AND follow)
BEGIN UPDATE question SET paint_due=0 WHERE part_id=NEW.part_id; END;

-- A direct reply may be received before the POST receipt. Do not infer an
-- answer from the next message in the room, or from its wording.
ALTER TABLE request ADD COLUMN answer_to TEXT;
CREATE INDEX answers ON request(session_id,answer_to) WHERE answer_to IS NOT NULL;
CREATE VIEW direct_answer AS
SELECT p.part_id,e.request_id FROM part p JOIN route USING(batch_id)
JOIN request r USING(request_id) JOIN request e ON e.session_id=r.session_id
AND e.answer_to=p.posted AND e.letter->>'$.author'=r.letter->>'$.author';
CREATE TRIGGER answered_by_text AFTER UPDATE OF answer_to ON request
BEGIN
    UPDATE question SET reply=NEW.request_id WHERE reply IS NULL AND choice IS NULL
        AND part_id IN (SELECT part_id FROM direct_answer WHERE request_id=NEW.request_id);
END;
CREATE TRIGGER early_text AFTER UPDATE OF posted ON part WHEN NEW.posted IS NOT NULL
BEGIN
    UPDATE question SET reply=(SELECT request_id FROM direct_answer WHERE part_id=NEW.part_id)
        WHERE part_id=NEW.part_id AND reply IS NULL AND choice IS NULL AND NOT EXISTS (
            SELECT 1 FROM button WHERE part_id=NEW.part_id AND clicked_on=NEW.posted);
END;

CREATE TRIGGER stop_follow_up AFTER INSERT ON stopped
BEGIN
    INSERT INTO stopped
    SELECT s.service,s.space,s.room,s.message FROM request r
    JOIN publication p USING(request_id) JOIN part USING(batch_id)
    JOIN question q USING(part_id) JOIN request s ON s.request_id=q.follow_up
    WHERE (r.service,r.space,r.room,r.message)=(NEW.service,NEW.space,NEW.room,NEW.message)
    ON CONFLICT DO NOTHING;
END;
PRAGMA user_version=29;
COMMIT;
