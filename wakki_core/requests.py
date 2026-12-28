"""A durable operator inbox, independent of which generation currently holds the pen."""

import hashlib
import json
import sqlite3
from contextlib import closing
from fcntl import LOCK_NB, LOCK_SH, flock
from pathlib import Path
from time import monotonic, sleep, time
from typing import Final, Self

from pydantic import JsonValue, TypeAdapter, ValidationError, model_validator

from .database import Database
from .domain import PartId, Text, Value
from .transport import fragments

_BODY: Final = TypeAdapter(dict[str, JsonValue])
_ROWS: Final = TypeAdapter(list[tuple[str, str, str, str]])
_VIEWS: Final = ("status", "alerts", "decisions")
_UNCLAIMED: Final = 15

_PATIENCE: Final = 10
EDIT_WINDOW: Final = 12  # Covers two HTTP deadlines and one scheduler interval.


class Edit(Value):
    """Only a valid single-message replacement can displace the existing target."""

    part: PartId
    content: Text

    @model_validator(mode="after")
    def single(self) -> Self:
        """Validate before taking the target slot, including during migration."""
        if fragments(self.content) != (self.content,):
            raise ValueError(self.part)
        return self


def _accept_edits(db: sqlite3.Connection) -> None:
    # Both a newly received envelope and an imported envelope pass through this
    # transition. The producer need not know which schema the writer owns, so the
    # stored trigger may use only SQLite's own functions. A body that an older console
    # should have refused never displaces a valid goal; the writer rejects it.
    take = """ ON operator_request
        WHEN NEW.action='edit' AND NEW.result IS NULL AND NEW.edit_part IS NULL
            AND trim(NEW.payload->>'$.content',' '||char(9,10,13))<>''
            AND length(NEW.payload->>'$.content')<=2000
        BEGIN
            UPDATE operator_request SET
                (observe_until,limited)=(SELECT max(verify_after,observe_until),
                max(limited,NEW.limited) FROM operator_request
                WHERE edit_part=NEW.payload->>'$.part')
                WHERE number=NEW.number AND EXISTS (SELECT 1 FROM operator_request
                    WHERE edit_part=NEW.payload->>'$.part');
            UPDATE operator_request SET edit_part=NULL,baseline=NULL,
                result=coalesce(result,json_object('number',number,'state','superseded',
                    'by',NEW.number)) WHERE edit_part=NEW.payload->>'$.part';
            UPDATE operator_request SET edit_part=NEW.payload->>'$.part' WHERE number=NEW.number;
        END"""
    _ = db.execute("CREATE TRIGGER accept_edit AFTER INSERT" + take)
    _ = db.execute("CREATE TEMP TRIGGER import_edit AFTER UPDATE OF verify_after" + take)
    rows = TypeAdapter(list[tuple[str, str]]).validate_python(
        db.execute(
            """SELECT number,payload FROM operator_request WHERE action='edit'
               AND result IS NULL ORDER BY rowid"""
        ).fetchall()
    )
    for number, raw in rows:
        _ = db.execute(
            """UPDATE operator_request SET result=?,
               verify_after=CASE WHEN issued AND verify_after=0 THEN ? ELSE verify_after END
               WHERE number=?""",
            (_rejection(number, raw), time() + EDIT_WINDOW, number),
        )
    _ = db.execute("DROP TRIGGER import_edit")


def _rejection(number: str, raw: str) -> str | None:
    try:
        _ = Edit.model_validate_json(raw)
    except ValidationError:
        return json.dumps({"number": number, "state": "rejected"})
    return None


def _upgrade_edits(db: sqlite3.Connection) -> None:
    if not db.in_transaction:
        _ = db.execute("BEGIN IMMEDIATE")
    _ = db.execute("ALTER TABLE operator_request ADD COLUMN edit_part TEXT")
    _ = db.execute("ALTER TABLE operator_request ADD COLUMN baseline TEXT")
    _ = db.execute("ALTER TABLE operator_request ADD COLUMN observe_until REAL NOT NULL DEFAULT 0")
    _ = db.execute("ALTER TABLE operator_request ADD COLUMN failures INTEGER NOT NULL DEFAULT 0")
    _ = db.execute("DROP INDEX IF EXISTS edit_head")
    _ = db.execute(
        "CREATE UNIQUE INDEX edit_target ON operator_request(edit_part) WHERE edit_part IS NOT NULL"
    )
    _ = db.execute(
        "CREATE INDEX observe_edit ON operator_request(retry) WHERE baseline IS NOT NULL"
    )
    _accept_edits(db)


def install(db: sqlite3.Connection) -> None:
    """Import unconsumed old resume requests once, without inventing a result."""
    with db:
        _ = db.execute("""CREATE TABLE IF NOT EXISTS operator_request(
            number TEXT PRIMARY KEY, action TEXT NOT NULL, payload TEXT NOT NULL,
            generation TEXT NOT NULL, retry REAL NOT NULL DEFAULT 0, result TEXT
        ) STRICT""")
        if not db.execute(
            "SELECT 1 FROM pragma_table_info('operator_request') WHERE name='issued'"
        ).fetchone():
            if not db.in_transaction:
                _ = db.execute("BEGIN IMMEDIATE")
            for column in ("issued", "held"):
                _ = db.execute(
                    f"""ALTER TABLE operator_request ADD COLUMN {column} INTEGER NOT NULL
                    DEFAULT 0 CHECK ({column} IN (0,1))"""
                )
            _ = db.execute("""ALTER TABLE operator_request ADD COLUMN posted INTEGER NOT NULL
                DEFAULT 0 CHECK(posted=0 OR (posted=1 AND issued=1))""")
            _ = db.execute(
                "ALTER TABLE operator_request ADD COLUMN verify_after REAL NOT NULL DEFAULT 0"
            )
            if db.execute(
                "SELECT 1 FROM pragma_table_info('operator_request') WHERE name='stage'"
            ).fetchone():
                _ = db.execute("""UPDATE operator_request SET issued=stage!='ready',
                               held=stage='held'""")
                _ = db.execute("ALTER TABLE operator_request DROP COLUMN stage")
            _ = db.execute("""UPDATE operator_request SET issued=1,posted=1 WHERE action='edit'
                              AND result IS NOT NULL AND result->>'$.state'='done'""")
            _ = db.execute("""CREATE TRIGGER command_issued BEFORE UPDATE OF issued
                ON operator_request WHEN OLD.issued AND NOT NEW.issued
                BEGIN SELECT RAISE(ABORT,'Already issued'); END""")
        if not db.execute(
            "SELECT 1 FROM pragma_table_info('operator_request') WHERE name='limited'"
        ).fetchone():
            _ = db.execute(
                "ALTER TABLE operator_request ADD COLUMN limited REAL NOT NULL DEFAULT 0"
            )
            _ = db.execute(
                "UPDATE operator_request SET limited=retry WHERE action='edit' AND result IS NULL"
            )
        if not db.execute(
            "SELECT 1 FROM pragma_table_info('operator_request') WHERE name='edit_part'"
        ).fetchone():
            _upgrade_edits(db)
        if not db.execute(
            "SELECT 1 FROM pragma_table_info('operator_request') WHERE name='corrected'"
        ).fetchone():
            if not db.in_transaction:
                _ = db.execute("BEGIN IMMEDIATE")
            _ = db.execute(
                "ALTER TABLE operator_request ADD COLUMN corrected INTEGER NOT NULL DEFAULT 0"
            )
            # Older failed observations cannot prove that a correction was not sent.
            _ = db.execute(
                """UPDATE operator_request SET corrected=1
                   WHERE baseline IS NOT NULL AND (verify_after>0 OR failures>0)"""
            )
        # NULL is pending. A consumed view keeps only its number/operation binding,
        # not a snapshot that can grow with every message in the workspace.
        _ = db.execute(
            """CREATE INDEX IF NOT EXISTS view_expiry ON operator_request(action,retry)
               WHERE result<>''"""
        )
        _ = db.execute(
            "UPDATE operator_request SET result='' WHERE action IN (?,?,?) AND result<>''",
            _VIEWS,
        )
        _ = db.execute("""CREATE INDEX IF NOT EXISTS operator_pending
                          ON operator_request(retry) WHERE result IS NULL""")
        if db.execute("SELECT 1 FROM sqlite_schema WHERE name='resumption'").fetchone():
            _ = db.execute("""INSERT INTO operator_request(number,action,payload,generation)
                SELECT 'resume:'||call_id,'resume',json_object('call',call_id),generation
                FROM resumption CROSS JOIN grant""")
            _ = db.execute("DROP TABLE resumption")


def fingerprint(payload: str) -> str:
    """Completed changes need an identity check, not another copy of all attachments."""
    return hashlib.sha256(payload.encode()).hexdigest()


def _submit(db: sqlite3.Connection, number: str, action: str, payload: str) -> str | None:
    with db:
        _ = db.execute("BEGIN IMMEDIATE")
        row = TypeAdapter(tuple[str, str, str | None] | None).validate_python(
            db.execute(
                "SELECT action,payload,result FROM operator_request WHERE number=?", (number,)
            ).fetchone()
        )
        if row is not None:
            previous, raw, result = row
            if previous != action or raw not in (payload, fingerprint(payload)):
                raise FileExistsError(number)
            if result != "":
                return result
            _ = db.execute(
                "UPDATE operator_request SET retry=0,result=NULL WHERE number=?", (number,)
            )
            return None
        if action == "transfer":
            [(location,)] = TypeAdapter(list[tuple[str]]).validate_python(
                db.execute("SELECT file FROM pragma_database_list WHERE name='main'").fetchall()
            )
            path = Path(location).parent
            with (path / "writer.lock").open("rb") as guard:
                try:
                    flock(guard, LOCK_SH | LOCK_NB)
                except BlockingIOError:
                    if not db.execute(
                        "SELECT 1 FROM grant JOIN accepting USING(generation)"
                    ).fetchone():
                        raise ValueError(number) from None
                else:
                    raise ValueError(number)
        rejection = _rejection(number, payload) if action == "edit" else None
        _ = db.execute(
            """INSERT INTO operator_request(number,action,payload,generation,result)
               SELECT ?,?,?,generation,? FROM grant WHERE singleton=1""",
            (number, action, payload, rejection),
        )
        return rejection


def _decision_view(receipt: str) -> str:
    """Normalize a previous writer's uncollected view, never the owner's question text."""
    view = _BODY.validate_json(receipt)
    rows = view.get("result")
    if isinstance(rows, list):
        for row in rows:
            if isinstance(row, dict):
                if row.get("status") == "열림":
                    row["status"] = "open"
                elif row.get("status") == "확인 중":
                    row["status"] = "checking"
    return _BODY.dump_json(view).decode()


def enqueue(root: Path, number: str, action: str, raw: str, *, wait: float = 0) -> str:
    """Submit or retrieve the same request. CLI clients cannot write the work ledger."""
    payload = json.dumps(
        _BODY.validate_json(raw),
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    )
    if not number or not action:
        raise ValueError
    uri = (root / "gate.db").as_uri() + "?mode=rw"
    with closing(sqlite3.connect(uri, uri=True, timeout=0, factory=Database)) as db:
        db.patience = _PATIENCE
        ready = monotonic() + _PATIENCE
        while not db.execute(
            "SELECT 1 FROM sqlite_schema WHERE name='operator_request'"
        ).fetchone():
            if monotonic() >= ready:
                raise sqlite3.OperationalError
            sleep(0.05)
        result = _submit(db, number, action, payload)
        deadline = monotonic() + wait
        while result is None and monotonic() < deadline:
            sleep(0.05)
            result = TypeAdapter(str | None).validate_python(
                db.execute(
                    "SELECT result FROM operator_request WHERE number=?", (number,)
                ).fetchone()[0]
            )
            if result == "":
                # A concurrent reader already collected this view. Refresh it
                # through the writer instead of returning an empty receipt.
                result = _submit(db, number, action, payload)
        if result and action in _VIEWS:
            with db:
                _ = db.execute(
                    "UPDATE operator_request SET result='' WHERE number=? AND result=?",
                    (number, result),
                )
            if action == "decisions":
                return _decision_view(result)
        return result or json.dumps({"number": number, "state": "pending"})


def pending(db: sqlite3.Connection, active: list[str]) -> list[tuple[str, str, str, str]]:
    """An unavailable operation cannot starve later mailbox reads."""
    now = time()
    with db:
        _ = db.execute(
            """UPDATE operator_request SET result='' WHERE action IN (?,?,?)
               AND result<>'' AND retry<=?""",
            (*_VIEWS, now - _UNCLAIMED),
        )
    return _ROWS.validate_python(
        db.execute(
            """SELECT number,action,payload,generation FROM operator_request
        WHERE (result IS NULL OR baseline IS NOT NULL) AND max(retry,limited)<=? AND NOT held
               AND number NOT IN (SELECT value FROM json_each(?))
               ORDER BY action='edit', retry, rowid LIMIT 64""",
            (now, json.dumps(active)),
        ).fetchall()
    )


def finish(
    db: sqlite3.Connection,
    number: str,
    result: str | None,
    *,
    delay: float = 1,
    limited: bool = False,
) -> None:
    """Commit a receipt or a retry deadline; never acknowledge a transient failure."""
    with db:
        db.create_function("request_hash", 1, fingerprint)
        until = time() + delay if result is None else time()
        _ = db.execute(
            """UPDATE operator_request SET result=coalesce(result,?),
               baseline=CASE WHEN ? IS NULL THEN baseline END,
               retry=max(limited,?),limited=max(limited,?),
               payload=CASE WHEN ? IS NOT NULL AND action NOT IN (?,?,?)
                        THEN request_hash(payload) ELSE payload END
               WHERE number=? AND (result IS NULL OR baseline IS NOT NULL)""",
            (result, result, until, until if limited else 0, result, *_VIEWS, number),
        )
