"""Atomic room history, original changes and interaction facts on the same writer."""

import sqlite3
from collections.abc import Callable, Generator, Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from time import time
from typing import Final
from uuid import uuid4

from pydantic import TypeAdapter

from . import notices
from .domain import Address, CallId, Letter, PartId, Post, Report, WorkId
from .effects import Effects
from .requests import fingerprint

_STRINGS: Final = TypeAdapter(list[tuple[str]])
_ORIGINAL: Final = TypeAdapter(list[tuple[str, str, str, int]])
_ALERT_SECONDS: Final = 30


@dataclass(frozen=True, slots=True)
class Room:
    """The same room number in two workspaces is not the same address."""

    service: str
    space: str
    room: str

    @property
    def keys(self) -> tuple[str, str, str]:
        """Use all three columns at every database boundary."""
        return self.service, self.space, self.room


@dataclass(frozen=True, slots=True)
class Scan:
    """Only this generation may advance a room checkpoint."""

    room: Room
    cursor: str
    ticket: str
    retry: float


class State:
    """One transaction boundary for the hub's owner thread."""

    def __init__(self, db: sqlite3.Connection) -> None:
        """Bind the connection for the lifetime of the ledger lock."""
        self._db: Final = db
        self.effects: Final = Effects(db)

    @contextmanager
    def _write(self) -> Generator[sqlite3.Connection, None, None]:
        if self._db.in_transaction:
            yield self._db
            return
        with self._db as db:
            _ = db.execute("BEGIN IMMEDIATE")
            yield db

    def apply_once(
        self, number: str, payload: str, run: Callable[[sqlite3.Connection], str]
    ) -> str:
        """Commit the local action and its replayable result before acknowledging the queue."""
        with self._write() as db:
            rows = db.execute("SELECT payload,result FROM applied WHERE number=?", (number,))
            for original, result in TypeAdapter(list[tuple[str, str]]).validate_python(
                rows.fetchall()
            ):
                if original not in (payload, fingerprint(payload)):
                    raise FileExistsError(number)
                return result
            result = run(db)
            _ = db.execute(
                "INSERT INTO applied VALUES (?,?,?)", (number, fingerprint(payload), result)
            )
            return result

    def begin(self, room: Room, initial: str) -> Scan:
        """A failed or interrupted scan retains its original deadline and cursor."""
        with self._write() as db:
            row = db.execute(
                """INSERT INTO boundary(service,space,room,cursor,initial,started,ticket)
                   VALUES (?,?,?,?,?,?,?)
                   ON CONFLICT(service,space,room) DO UPDATE SET
                   started=coalesce(started,excluded.started),ticket=coalesce(ticket,excluded.ticket)
                   RETURNING cursor,ticket,retry""",
                (*room.keys, initial, initial, time(), uuid4().hex),
            ).fetchall()
            [(cursor, ticket, retry)] = TypeAdapter(list[tuple[str, str, float]]).validate_python(
                row
            )
            return Scan(room, cursor, ticket, retry)

    def stage(self, room: Room, initial: str, message: str, body: str) -> None:
        """Keep the event across a restart without creating work for an unverified room."""
        with self._write() as db:
            scan = self.begin(room, initial)
            _ = db.execute(
                "INSERT INTO unverified VALUES (?,?,?) ON CONFLICT DO NOTHING",
                (scan.ticket, message, body),
            )

    def staged(self, scan: Scan) -> Iterator[str]:
        """Only the scan which verifies the parent can consume these messages."""
        rows = self._db.execute(
            "SELECT body FROM unverified WHERE ticket=? ORDER BY length(message),message",
            (scan.ticket,),
        ).fetchall()
        for (body,) in _STRINGS.validate_python(rows):
            yield body

    def initial(self, room: Room, default: str) -> str:
        """The first observed room boundary survives changes to the new-room default."""
        rows = self._db.execute(
            "SELECT initial FROM boundary WHERE (service,space,room)=(?,?,?)", room.keys
        ).fetchall()
        return _STRINGS.validate_python(rows)[0][0] if rows else default

    def pending_edit(self, key: Address) -> bool:
        """Only a recorded original can invalidate that room's coverage."""
        with self._write() as db:
            return bool(
                db.execute(
                    """INSERT INTO refresh SELECT request_id FROM owner_input
                   WHERE (service,space,room,message)=(?,?,?,?)
                   ON CONFLICT(request_id) DO UPDATE SET request_id=excluded.request_id""",
                    (key.service, key.space, key.room, key.message),
                ).rowcount
            )

    def defer(self, scan: Scan, seconds: float) -> None:
        """Keep the original scan deadline distinct from the server's retry time."""
        with self._write() as db:
            _ = db.execute(
                "UPDATE boundary SET retry=max(retry,?) WHERE ticket=?",
                (time() + seconds, scan.ticket),
            )
        self.warn_due(scan)

    def waiting(self, service: str, space: str) -> set[str]:
        """Only retry outstanding rooms whose read limit has expired."""
        rows = self._db.execute(
            """SELECT room FROM boundary WHERE service=? AND space=?
               AND started IS NOT NULL AND retry<=?
               EXCEPT SELECT room FROM removed WHERE service=? AND space=?""",
            (service, space, time(), service, space),
        ).fetchall()
        return {room for (room,) in _STRINGS.validate_python(rows)}

    def covered(self, room: Room, last: str) -> bool:
        """Only a completed cursor can prove history coverage, never a live dispatch."""
        row = self._db.execute(
            """SELECT cursor FROM boundary WHERE (service,space,room)=(?,?,?)
               AND retry<=?""",
            (*room.keys, time()),
        ).fetchall()
        return bool(row) and int(_STRINGS.validate_python(row)[0][0]) >= int(last)

    def verified(self, room: Room) -> bool:
        """A restart loses the reader, not the outstanding history obligation."""
        return (
            self._db.execute(
                """SELECT 1 FROM boundary WHERE (service,space,room)=(?,?,?)
                   AND started IS NULL""",
                room.keys,
            ).fetchone()
            is not None
        )

    def exclude(self, room: Room) -> None:
        """Forget a failed discovery for a room outside the configured scope."""
        with self._write() as db:
            _ = db.execute(
                """DELETE FROM unverified WHERE ticket IN
                   (SELECT ticket FROM boundary WHERE (service,space,room)=(?,?,?))""",
                room.keys,
            )
            _ = db.execute(
                """DELETE FROM boundary WHERE (service,space,room)=(?,?,?)
                AND NOT EXISTS (SELECT 1 FROM work WHERE (service,space,room)=(?,?,?))""",
                (*room.keys, *room.keys),
            )

    def finish(self, scan: Scan, cursor: str) -> None:
        """A live message cannot advance this checkpoint; only a completed history can."""
        self.warn_due()
        with self._write() as db:
            result = db.execute(
                """UPDATE boundary SET cursor=?,started=NULL,ticket=NULL,retry=0
                   WHERE service=? AND space=? AND room=? AND cursor=? AND ticket=?""",
                (cursor, *scan.room.keys, scan.cursor, scan.ticket),
            )
            if not result.rowcount:
                raise LookupError(scan.ticket)

    def warn_due(self, failed: Scan | None = None) -> None:
        """Notify once per interruption, immediately on failure or after 30 seconds."""
        with self._write() as db:
            _ = db.execute(
                """INSERT INTO warning SELECT ticket,
                   service||':'||space||':'||room||' check history from '||cursor
                   FROM boundary WHERE started<=? OR ticket=? ON CONFLICT(ticket) DO NOTHING""",
                (time() - _ALERT_SECONDS, failed.ticket if failed else None),
            )

    def warnings(self) -> Iterator[tuple[str, str]]:
        """Room alerts are private even when no work has been created yet."""
        rows = self._db.execute("SELECT ticket,content FROM warning ORDER BY rowid").fetchall()
        yield from TypeAdapter(list[tuple[str, str]]).validate_python(rows)

    def rooms(self, service: str, space: str) -> set[str]:
        """Include known threads even when the discovery request fails after a restart."""
        rows = self._db.execute(
            """SELECT room FROM boundary WHERE service=? AND space=?
               UNION SELECT room FROM work WHERE service=? AND space=?
               EXCEPT SELECT room FROM removed WHERE service=? AND space=?""",
            (service, space, service, space, service, space),
        ).fetchall()
        return {room for (room,) in _STRINGS.validate_python(rows)}

    def remove_room(self, room: Room) -> None:
        """A confirmed deletion fences all originals without discarding their history."""
        with self._write() as db:
            _ = db.execute(
                "INSERT INTO removed(service,space,room) VALUES (?,?,?) ON CONFLICT DO NOTHING",
                room.keys,
            )
            _ = db.execute(
                """INSERT INTO stopped SELECT service,space,room,message FROM request
                   WHERE (service,space,room)=(?,?,?) AND message IS NOT NULL
                   ON CONFLICT DO NOTHING""",
                room.keys,
            )
            notices.forward_blocked(db)
            _ = db.execute(
                """UPDATE boundary SET started=NULL,ticket=NULL,retry=0
                   WHERE (service,space,room)=(?,?,?)""",
                room.keys,
            )
            _ = db.execute(
                """INSERT INTO warning VALUES (?,?) ON CONFLICT DO NOTHING""",
                (f"removed:{room.keys}", f"{room.space}/{room.room}: thread deleted, reply saved"),
            )

    def unfinished(self, room: Room) -> Iterator[Letter]:
        """Recheck unsent originals, including those already behind the cursor."""
        # Start with the open queues, not every original in the room's history.
        rows = self._db.execute(
            """WITH due(request_id) AS (
                   SELECT request_id FROM refresh
                   UNION SELECT request_id FROM request INDEXED BY unfinished WHERE finished=0
                   UNION SELECT request_id FROM pending_batch
                       JOIN publication USING(batch_id) JOIN sendable USING(batch_id)
                   UNION SELECT request_id FROM question JOIN part USING(part_id)
                       JOIN route USING(batch_id) WHERE reply IS NULL AND follow_up IS NULL
                       AND EXISTS (SELECT 1 FROM button b WHERE b.part_id=question.part_id)
               ), originals AS (
                   SELECT o.request_id FROM due d JOIN request s USING(request_id)
                   JOIN request o ON o.session_id=s.session_id
                        AND o.message=coalesce(s.letter->>'$.original',s.message)
                   UNION SELECT request_id FROM alarm WHERE NOT cancelled
                       AND spec->>'$.kind'='routine'
               )
               SELECT letter FROM originals CROSS JOIN owner_input r USING(request_id)
               WHERE (service,space,room)=(?,?,?)
               AND NOT EXISTS (SELECT 1 FROM stopped s WHERE
               (s.service,s.space,s.room,s.message)=(r.service,r.space,r.room,r.message))
               ORDER BY r.message""",
            room.keys,
        ).fetchall()
        for (raw,) in _STRINGS.validate_python(rows):
            yield Letter.model_validate_json(raw)

    def stop(self, source: Address) -> None:
        """Retain an early delete/cancel even if its original has not arrived yet."""
        key = (source.service, source.space, source.room, source.message)
        with self._write() as db:
            _ = db.execute("INSERT INTO stopped VALUES (?,?,?,?) ON CONFLICT DO NOTHING", key)
            notices.forward_blocked(db)

    def cancelling(self) -> Iterator[CallId]:
        """A stopped source still owns its session until the runner confirms exit."""
        rows = self._db.execute(
            """SELECT call_id FROM invocation JOIN standing USING(request_id)
               WHERE phase='running' AND NOT alive"""
        ).fetchall()
        for (call,) in _STRINGS.validate_python(rows):
            yield CallId(call)

    def stopped(self, call: CallId) -> bool:
        """Release only the cancelled invocation whose termination was observed."""
        with self._write() as db:
            return bool(
                db.execute(
                    """UPDATE invocation SET phase='replaced' WHERE phase='running'
                       AND call_id=? AND request_id IN (SELECT request_id FROM standing
                       WHERE NOT alive)""",
                    (call,),
                ).rowcount
            )

    def shelve(self, work: WorkId, part: PartId) -> bool:
        """A lead may close an unresolved answer, never infer a receipt or resend it."""
        with self._write() as db:
            return bool(
                db.execute(
                    """UPDATE part SET held=1 WHERE part_id=? AND posted IS NULL
                       AND held=0 AND batch_id IN (
                       SELECT batch_id FROM route JOIN work USING(session_id) WHERE work_id=?)""",
                    (part, work),
                ).rowcount
            )

    def release(self, work: WorkId, part: PartId) -> bool:
        """Free the whole publication for a receipt lookup, never for a blind POST."""
        with self._write() as db:
            return bool(
                db.execute(
                    """UPDATE part SET held=0,retry=limited WHERE held=1
                       AND batch_id=(SELECT batch_id FROM part JOIN route USING(batch_id)
                                     JOIN work USING(session_id) WHERE part_id=? AND work_id=?)
                       AND EXISTS (SELECT 1 FROM part rest WHERE rest.batch_id=part.batch_id
                                   AND rest.posted IS NULL)
                       AND NOT EXISTS (SELECT 1 FROM part rest JOIN proof USING(part_id)
                           WHERE rest.batch_id=part.batch_id AND rest.posted IS NULL)""",
                    (part, work),
                ).rowcount
            )

    def revise(self, letter: Letter, *, prioritize: bool = True) -> bool:
        """Replace queued content only. Running work keeps its original input snapshot."""
        key = letter.source
        with self._write() as db:
            matches = db.execute(
                """SELECT request_id,work_id,coalesce(latest,letter),
                   EXISTS (SELECT 1 FROM invocation i WHERE i.request_id=r.request_id AND
                     (phase='answered' OR EXISTS (SELECT 1 FROM dispatch WHERE call_id=i.call_id)
                      OR (phase='running' AND w.work_id IN (
                          SELECT work_id FROM policy WHERE config->>'$.manual'=1))))
                   FROM owner_input r JOIN work w USING(session_id)
                   LEFT JOIN changed USING(request_id)
                   WHERE (r.service,r.space,r.room,r.message)=(?,?,?,?)""",
                (key.service, key.space, key.room, key.message),
            ).fetchall()
            if not matches:
                return False
            [(request, work, raw, started)] = _ORIGINAL.validate_python(matches)
            _ = db.execute("DELETE FROM refresh WHERE request_id=?", (request,))
            old = Letter.model_validate_json(raw)
            if old.author != letter.author or old.conversation != letter.conversation:
                raise PermissionError(key.message)
            if old == letter:
                return True
            if not started:
                _ = db.execute(
                    "UPDATE request SET letter=? WHERE request_id=?",
                    (letter.model_dump_json(), request),
                )
                if prioritize:
                    notices.prioritize(db, request)
            else:
                _ = db.execute(
                    """INSERT INTO changed VALUES (?,?) ON CONFLICT(request_id)
                       DO UPDATE SET latest=excluded.latest""",
                    (request, letter.model_dump_json()),
                )
                self._record(
                    db,
                    Report(
                        work=WorkId(work),
                        event=f"edit:{request}:{uuid4().hex}",
                        content=f"{key.room}/{key.message}: edited after start; kept original",
                    ),
                )
            return True

    def echo(self, room: Room, parent: str | None, nonce: str, message: str) -> None:
        """Bind the bot's own create event to the exact pending part and parent."""
        with self._write() as db:
            _ = db.execute(
                """INSERT INTO proof SELECT part_id,? FROM part JOIN route USING(batch_id)
                   JOIN request USING(request_id) WHERE issued=1 AND substr(part_id,1,24)=?
                   AND (service,space,room)=(?,?,?)
                   AND coalesce(letter->>'$.original',message) IS ? ON CONFLICT DO NOTHING""",
                (message, nonce, *room.keys, parent),
            )

    def known(self, post: Post) -> frozenset[str]:
        """Exclude receipts for other parts in this room, regardless of reply parent."""
        key = post.source
        rows = self._db.execute(
            """SELECT p.message FROM proof p JOIN part USING(part_id)
               JOIN route USING(batch_id) JOIN request r USING(request_id)
               WHERE (r.service,r.space,r.room)=(?,?,?) AND p.part_id<>?""",
            (key.service, key.space, key.room, post.part),
        ).fetchall()
        return frozenset(message for (message,) in _STRINGS.validate_python(rows))

    def press(self, source: Address, code: str, interaction: str) -> bool:
        """Stage one click. A decision cannot be read until its post is confirmed."""
        with self._write() as db:
            update = db.execute(
                """UPDATE button SET interaction=?,clicked_on=?,follow=1
                   WHERE code=? AND interaction IS NULL
                   AND NOT EXISTS (SELECT 1 FROM button WHERE interaction=?)
                   AND NOT EXISTS (SELECT 1 FROM button b WHERE b.part_id=button.part_id
                     AND b.clicked_on=?)
                   AND part_id IN (SELECT part_id FROM question JOIN part USING(part_id)
                   JOIN route USING(batch_id)
                   JOIN standing r USING(request_id) WHERE alive AND (service,space,room)=(?,?,?)
                   AND NOT EXISTS (SELECT 1 FROM request e WHERE e.session_id=r.session_id
                       AND e.answer_to=? AND e.letter->>'$.author'=r.letter->>'$.author')
                   AND choice IS NULL AND reply IS NULL
                   AND issued=1 AND (posted IS NULL OR posted=?))""",
                (
                    interaction,
                    source.message,
                    code,
                    interaction,
                    source.message,
                    source.service,
                    source.space,
                    source.room,
                    source.message,
                    source.message,
                ),
            )
            return bool(update.rowcount)

    def unpainted(self) -> Iterator[tuple[str, str, str, str | None]]:
        """A closed question has no selected label. Never store the callback token."""
        rows = self._db.execute(
            """SELECT room,posted,coalesce(code,q.part_id),label FROM question q
               LEFT JOIN button b ON b.code=q.choice
               JOIN part p ON p.part_id=q.part_id JOIN route USING(batch_id)
               JOIN request USING(request_id) WHERE paint_due<=? AND posted IS NOT NULL
               AND (posted=clicked_on OR q.reply IS NOT NULL)""",
            (time(),),
        ).fetchall()
        yield from TypeAdapter(list[tuple[str, str, str, str | None]]).validate_python(rows)

    def painted(self, code: str, *, retry: bool) -> None:
        """Retry an idempotent display edit, not the selected task."""
        with self._write() as db:
            _ = db.execute(
                "UPDATE question SET paint_due=? WHERE coalesce(choice,part_id)=?",
                (time() + 30 if retry else None, code),
            )

    def clicks(self) -> Iterator[tuple[str, str, str]]:
        """Confirmed work, decision code and interaction number; no room-based guessing."""
        rows = self._db.execute(
            """SELECT work_id, code, interaction FROM button JOIN part USING(part_id)
               JOIN route USING(batch_id) JOIN work USING(session_id)
               JOIN question ON question.choice=button.code
               JOIN standing USING(request_id) WHERE posted=clicked_on AND alive"""
        ).fetchall()
        yield from TypeAdapter(list[tuple[str, str, str]]).validate_python(rows)

    def enable_check(self, work: WorkId, *, enabled: bool) -> None:
        """Inspection is a per-work opt-in, never a posting condition."""
        with self._write() as db:
            if not db.execute(
                "UPDATE work SET inspect=? WHERE work_id=?", (enabled, work)
            ).rowcount:
                raise LookupError(work)

    @staticmethod
    def _record(db: sqlite3.Connection, report: Report) -> None:
        """A replay may describe the same event in different words."""
        _ = db.execute(
            "INSERT INTO inbox VALUES (?,?,?) ON CONFLICT(work_id,event) DO NOTHING",
            (report.work, report.event, report.model_dump_json()),
        )
