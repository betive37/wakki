BEGIN IMMEDIATE;
CREATE TABLE policy (
    work_id TEXT PRIMARY KEY REFERENCES work(work_id),
    config TEXT NOT NULL CHECK (json_valid(config))
) STRICT;
CREATE TABLE capacity (
    model TEXT PRIMARY KEY, sampled INTEGER NOT NULL, available INTEGER NOT NULL
    CHECK (available IN (0,1))
) STRICT;
CREATE TABLE binding (
    session_id TEXT PRIMARY KEY REFERENCES work(session_id),
    file TEXT NOT NULL UNIQUE,
    UNIQUE(session_id,file)
) STRICT;
CREATE UNIQUE INDEX call_session ON invocation(call_id,session_id);
CREATE UNIQUE INDEX call_request ON invocation(call_id,request_id);
CREATE TABLE dispatch (
    call_id TEXT PRIMARY KEY,
    session_id TEXT NOT NULL,
    file TEXT NOT NULL,
    pid INTEGER NOT NULL CHECK(pid>0),
    previous TEXT UNIQUE REFERENCES dispatch(call_id),
    FOREIGN KEY(call_id,session_id) REFERENCES invocation(call_id,session_id),
    FOREIGN KEY(session_id,file) REFERENCES binding(session_id,file)
) STRICT;
CREATE TABLE continuation (
    request_id TEXT PRIMARY KEY REFERENCES request(request_id),
    previous TEXT NOT NULL UNIQUE REFERENCES dispatch(call_id),
    resumed INTEGER NOT NULL CHECK(resumed IN (0,1)),
    FOREIGN KEY(previous,request_id) REFERENCES invocation(call_id,request_id)
) STRICT;
CREATE TABLE observation (
    call_id TEXT PRIMARY KEY REFERENCES dispatch(call_id),
    receipt TEXT NOT NULL CHECK (json_valid(receipt) AND receipt->>'$.identity.call'=call_id),
    settled INTEGER GENERATED ALWAYS AS (receipt->>'$.settled') STORED NOT NULL
) STRICT;
CREATE TABLE outcome (
    call_id TEXT PRIMARY KEY REFERENCES dispatch(call_id),
    receipt TEXT NOT NULL CHECK (json_valid(receipt) AND receipt->>'$.identity.call'=call_id),
    status TEXT GENERATED ALWAYS AS (receipt->>'$.status') STORED NOT NULL
) STRICT;
CREATE TABLE verification (
    call_id TEXT NOT NULL REFERENCES outcome(call_id),
    check_id TEXT NOT NULL, result TEXT NOT NULL,
    PRIMARY KEY(call_id,check_id)
) STRICT;
CREATE VIEW pending AS
SELECT r.* FROM runnable r WHERE NOT EXISTS (
    SELECT 1 FROM invocation i WHERE i.request_id=r.request_id AND i.phase <> 'replaced'
) AND NOT EXISTS (
    SELECT 1 FROM invocation i WHERE i.session_id=r.session_id AND i.phase='running'
);
PRAGMA user_version=3;
COMMIT;
