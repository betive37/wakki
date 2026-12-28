BEGIN IMMEDIATE;
CREATE TABLE unverified (
    ticket TEXT NOT NULL REFERENCES boundary(ticket) ON DELETE CASCADE,
    message TEXT NOT NULL, body TEXT NOT NULL,
    PRIMARY KEY(ticket,message)
) STRICT;
CREATE TRIGGER clear_unverified BEFORE UPDATE OF ticket ON boundary
WHEN OLD.ticket IS NOT NULL AND NEW.ticket IS NULL
BEGIN
    DELETE FROM unverified WHERE ticket=OLD.ticket;
END;
PRAGMA user_version=13;
COMMIT;
