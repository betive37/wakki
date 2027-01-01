"""Registered obligations and explicit decisions. No action is inferred from prose."""

from collections.abc import Iterator
from datetime import datetime, time, timedelta
from typing import Annotated, Final, Literal, Self
from uuid import uuid4
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from pydantic import Field, TypeAdapter, model_validator
from typing_extensions import override

from .discord import EPOCH_MS
from .domain import Address, CallId, PartId, Report, RequestId, Text, Value, WorkId
from .remote import Ticket
from .transport import fragments
from .work import Result, Work

_WARN_AFTER: Final = 30


class Routine(Value):
    """A local wall clock, optional IANA zone and ISO weekdays."""

    clock: Annotated[str, Field(pattern=r"^([01][0-9]|2[0-3]):[0-5][0-9]$")]
    zone: Text | None = None
    weekdays: Annotated[tuple[Annotated[int, Field(ge=1, le=7)], ...], Field(min_length=1)] = (
        1,
        2,
        3,
        4,
        5,
        6,
        7,
    )

    def slot(self, now: int, *, future: bool) -> int:
        """Skip nonexistent times and take only the first occurrence of a folded clock."""
        try:
            zone = ZoneInfo(self.zone) if self.zone else None
        except (ZoneInfoNotFoundError, OSError) as exc:
            raise ValueError(self.zone) from exc
        day = datetime.fromtimestamp(now, zone).date()
        clock = time.fromisoformat(self.clock)
        # A skipped weekly slot can move the next matching day into the second week.
        for offset in range(15):
            date = day + timedelta(days=offset if future else -offset)
            if date.isoweekday() in self.weekdays:
                local = datetime.combine(date, clock, zone)
                stamp = int(local.timestamp())
                if (stamp > now) == future and datetime.fromtimestamp(stamp, zone) == local:
                    return stamp
        raise ValueError(self.clock)


class Alarm(Value):
    """An explicit target and Unix deadline. Promises have a single due date."""

    key: Text
    request: RequestId
    kind: Literal["timer", "promise", "routine"]
    destination: Literal["lead", "room"]
    note: Text
    due: Annotated[int, Field(ge=0)]
    period: Annotated[int, Field(gt=0)] | None = None
    routine: Routine | None = None

    @model_validator(mode="after")
    def once(self) -> Self:
        """Recurring reminders are timers, not a series of inferred promises."""
        if (
            (self.kind == "routine") != bool(self.routine)
            or (self.kind != "timer" and self.period is not None)
            or (self.routine and self.destination != "room")
        ):
            raise ValueError(self.key)
        return self


class Decision(Value):
    """A posted question and its original work, never a text match."""

    part: PartId
    work: WorkId
    question: Text
    posted: Text
    status: Literal["open", "checking"]


class Agenda(Work):
    """Write deadline, occurrence and publication facts in a single transaction."""

    def _alert(self, request: str, cause: str, note: str) -> None:
        item = Alarm(
            key=uuid4().hex,
            request=RequestId(request),
            kind="timer",
            destination="room",
            due=0,
            note=note,
        )
        _ = self._db.execute(
            """INSERT INTO alarm(alarm_id,request_id,spec,cause)
               SELECT ?,request_id,?,? FROM owner_input WHERE request_id=?
               ON CONFLICT DO NOTHING""",
            (item.key, item.model_dump_json(), cause, request),
        )

    @override
    def record(self, result: Result) -> bool:
        """Never turn a private diagnostic or a substituted model's text into a post."""
        key = result.identity
        with self._write() as db:
            saved = super().record(result)
            if (
                saved
                and not result.answer()
                and db.execute(
                    """SELECT 1 FROM invocation WHERE call_id=? AND phase!='replaced'
                       AND NOT (? AND EXISTS (SELECT 1 FROM progress p
                         WHERE p.request_id=invocation.request_id AND destination='room'))""",
                    (key.call, result.confirmed),
                ).fetchone()
            ):
                self._alert(
                    key.request, f"runner:{key.call}", "I couldn't verify the final answer."
                )
            return saved

    def _record_episode(self, report: Report, episode: str) -> None:
        event = f"{report.event}:{episode}"
        self._record(self._db, report.model_copy(update={"event": event}))

    def runner_alert(self, call: CallId, report: Report) -> None:
        """Keep the episode through startup retries until dispatch or manual resume."""
        with self._write() as db:
            _ = db.execute(
                "INSERT INTO runner_alert(call_id) VALUES (?) ON CONFLICT DO NOTHING", (call,)
            )
            episode, request = TypeAdapter(tuple[str, str]).validate_python(
                db.execute(
                    """SELECT episode,request_id FROM runner_alert JOIN invocation USING(call_id)
                       WHERE call_id=?""",
                    (call,),
                ).fetchone()
            )
            self._record_episode(report, episode)
            self._alert(
                request,
                f"run:{episode}",
                "I couldn't verify that this task is running normally.",
            )

    def schedule(self, item: Alarm) -> bool:
        """Reject reuse of an externally supplied key for a different registration."""
        with self._write() as db:
            saved = db.execute("SELECT spec FROM alarm WHERE alarm_id=?", (item.key,)).fetchall()
            if saved:
                [(raw,)] = TypeAdapter(list[tuple[str]]).validate_python(saved)
                if Alarm.model_validate_json(raw) != item:
                    raise FileExistsError(item.key)
                return False
            return self._register_alarm(item)

    def _register_alarm(self, item: Alarm) -> bool:
        if not fragments(item.note):
            raise ValueError(item.key)
        if item.routine:
            _ = item.routine.slot(item.due, future=False)
            if not self._db.execute(
                """SELECT 1 FROM wake_origin r LEFT JOIN folder_input f USING(request_id)
                   WHERE request_id=? AND alive
                   AND instr(coalesce(f.body,r.letter)->>'$.content',?)""",
                (item.request, item.note),
            ).fetchone():
                raise ValueError(item.key)
        return bool(
            self._db.execute(
                """INSERT INTO alarm(alarm_id,request_id,spec) VALUES (?,?,?)
                   ON CONFLICT(alarm_id) DO NOTHING""",
                (item.key, item.request, item.model_dump_json()),
            ).rowcount
        )

    def cancel(self, key: str) -> bool | dict[str, bool | str]:
        """Stop later cycles without retracting an already issued occurrence."""
        with self._write() as db:
            row = TypeAdapter(tuple[int, int] | None).validate_python(
                db.execute(
                    """SELECT period IS NOT NULL, EXISTS (
                    SELECT 1 FROM tick t LEFT JOIN part ON batch_id=t.tick_id
                    WHERE t.alarm_id=a.alarm_id AND t.cycle=(
                        SELECT max(cycle) FROM tick WHERE alarm_id=a.alarm_id)
                    AND (t.destination='lead' OR issued=1))
                   FROM alarm a WHERE alarm_id=? AND NOT cancelled AND fulfilled_by IS NULL""",
                    (key,),
                ).fetchone()
            )
            if not row:
                return False
            recurring, issued = row
            if issued and not recurring:
                return False
            _ = db.execute("UPDATE alarm SET cancelled=1 WHERE alarm_id=?", (key,))
            if issued:
                return {"cancelled": True, "notice": "This reminder may already have been sent."}
            return True

    def fulfill(self, key: str, proof: Address) -> bool:
        """Close one promise using a confirmed result in its own room, never the note text."""
        with self._write() as db:
            rows = db.execute(
                """SELECT p.part_id,a.due,r.message,
                       (SELECT posted FROM part last WHERE last.batch_id=b.batch_id
                        ORDER BY position DESC LIMIT 1)
                   FROM alarm a JOIN request r USING(request_id)
                   JOIN request source ON (source.service,source.space,source.room)=
                      (r.service,r.space,r.room)
                   JOIN publication b ON b.request_id=source.request_id
                   JOIN part p ON p.batch_id=b.batch_id
                   WHERE a.alarm_id=? AND a.spec->>'$.kind'='promise' AND NOT a.cancelled
                   AND a.fulfilled_by IS NULL AND b.call_id IS NOT NULL
                   AND (r.service,r.space,r.room,p.posted)=(?,?,?,?)
                   AND NOT EXISTS (SELECT 1 FROM part rest WHERE rest.batch_id=b.batch_id
                                   AND rest.posted IS NULL)""",
                (key, proof.service, proof.space, proof.room, proof.message),
            ).fetchall()
            if len(rows) != 1:
                return False
            [(part, due, original, last)] = TypeAdapter(
                list[tuple[str, int, str, str]]
            ).validate_python(rows)
            if proof.service != "discord" or int(proof.message) <= int(original):
                return False
            posted_ms = (int(last) >> 22) + EPOCH_MS
            if posted_ms >= due * 1000:
                return False
            _ = db.execute("UPDATE alarm SET fulfilled_by=? WHERE alarm_id=?", (part, key))
            return True

    def obligation(self, key: str) -> tuple[bool, PartId | None]:
        """Cancellation and proof of fulfillment are distinct and mutually exclusive."""
        rows = self._db.execute(
            "SELECT cancelled,fulfilled_by FROM alarm WHERE alarm_id=?", (key,)
        ).fetchall()
        if not rows:
            raise LookupError(key)
        [(cancelled, part)] = TypeAdapter(list[tuple[int, str | None]]).validate_python(rows)
        return bool(cancelled), PartId(part) if part else None

    def late_promises(self, now: int) -> None:
        """Keep a private receipt for a public deadline missed during disconnection."""
        with self._write() as db:
            _ = db.execute(
                """INSERT INTO inbox
                SELECT work_id,'late:'||alarm_id,json_object('work',work_id,
                  'event','late:'||alarm_id,'content',alarm_id||': deadline passed while offline')
                FROM alarm a JOIN request USING(request_id) JOIN work USING(session_id)
                WHERE NOT cancelled AND fulfilled_by IS NULL AND due<=?
                  AND spec->>'$.kind'='promise' AND destination='room'
                  AND NOT EXISTS (SELECT 1 FROM tick t JOIN part p ON p.batch_id=t.tick_id
                                  WHERE t.alarm_id=a.alarm_id AND p.posted IS NOT NULL)
                ON CONFLICT DO NOTHING""",
                (now,),
            )

    def fire(self, now: int) -> int:
        """Coalesce missed periods at the last due slot, retaining the original cadence."""
        with self._write() as db:
            rows = db.execute(
                """WITH upcoming AS (
                    SELECT a.request_id, a.spec, coalesce((?-a.due)/a.period,0) AS cycle,
                           coalesce(max(t.cycle),-1) AS last
                    FROM alarm a LEFT JOIN tick t USING(alarm_id)
                    WHERE NOT a.cancelled AND a.fulfilled_by IS NULL AND a.due<=?
                    AND NOT EXISTS (SELECT 1 FROM tick pending
                    JOIN pending_batch p ON p.batch_id=pending.tick_id
                    WHERE pending.alarm_id=a.alarm_id)
                GROUP BY a.alarm_id)
                   SELECT spec,cycle,work_id,last FROM upcoming JOIN request USING(request_id)
                   JOIN work USING(session_id) WHERE (cycle>last OR spec->>'$.kind'='routine')
                   AND (spec->>'$.destination'='lead'
                        OR request_id IN (SELECT request_id FROM runnable))""",
                (now, now),
            ).fetchall()
            fired = 0
            for raw, index, work, last in TypeAdapter(
                list[tuple[str, int, str, int]]
            ).validate_python(rows):
                item = Alarm.model_validate_json(raw)
                cycle = index
                if item.routine:
                    cycle = item.routine.slot(now, future=False)
                    if cycle < item.due or cycle <= last:
                        continue
                    if db.execute(
                        """SELECT 1 FROM tick t JOIN standing s ON s.request_id=t.tick_id
                           WHERE t.alarm_id=? AND s.alive AND NOT s.finished""",
                        (item.key,),
                    ).fetchone():
                        continue
                tick = uuid4().hex
                _ = db.execute(
                    "INSERT INTO tick VALUES (?,?,?,?,?)",
                    (tick, item.key, item.request, item.destination, cycle),
                )
                fired += 1
                if item.routine:
                    _ = db.execute(
                        """INSERT INTO request(request_id,session_id,letter)
                           SELECT ?,session_id,json_set(json_remove(letter,
                             '$.context','$.attachments'),'$.source.message','tick:'||?,
                             '$.content',?,'$.original',message)
                           FROM request WHERE request_id=?""",
                        (tick, tick, item.note, item.request),
                    )
                elif item.destination == "lead":
                    self._record(
                        db,
                        Report(
                            work=WorkId(work),
                            event=f"alarm:{tick}",
                            content=f"{item.request}/{item.key}/{cycle}: {item.note}",
                        ),
                    )
                else:
                    _ = db.execute(
                        "INSERT INTO publication(batch_id,request_id,tick_id) VALUES (?,?,?)",
                        (tick, item.request, tick),
                    )
                    _ = db.executemany(
                        "INSERT INTO part(part_id,batch_id,position,body) VALUES (?,?,?,?)",
                        (
                            (uuid4().hex, tick, n, text)
                            for n, text in enumerate(fragments(item.note))
                        ),
                    )
            return fired

    def question(self, part: PartId) -> bool:
        """Text questions are opt-in. Button questions are registered with the answer."""
        with self._write() as db:
            return bool(
                db.execute(
                    """INSERT INTO question(part_id) SELECT part_id FROM part WHERE part_id=?
                   AND posted IS NOT NULL ON CONFLICT DO NOTHING""",
                    (part,),
                ).rowcount
            )

    def decisions(self) -> Iterator[Decision]:
        """Closed questions disappear from the list, not from the ledger."""
        rows = self._db.execute(
            """SELECT part_id,work_id,body,posted,checked FROM open_question
               JOIN standing USING(request_id)"""
        ).fetchall()
        for key, work, text, posted, checked in TypeAdapter(
            list[tuple[str, str, str, str, int]]
        ).validate_python(rows):
            yield Decision(
                part=PartId(key),
                work=WorkId(work),
                question=text,
                posted=posted,
                status="open" if checked else "checking",
            )

    def grounds(self, part: PartId, proof: Address) -> tuple[Address, ...] | None:
        """Exact originals a decision depends on, or None while either room is unconfirmed."""
        rows = self._db.execute(
            """SELECT service,space,room,coalesce(letter->>'$.original',message)
               FROM open_question JOIN request USING(request_id)
               WHERE part_id=?""",
            (part,),
        ).fetchall()
        if not rows:
            return ()
        [origin] = [
            Address.model_validate({"service": a, "space": b, "room": c, "message": d})
            for a, b, c, d in TypeAdapter(list[tuple[str, str, str, str]]).validate_python(rows)
        ]
        keys = (origin, proof) if origin != proof else (origin,)
        for key in keys:
            if self._db.execute(
                """SELECT 1 FROM boundary WHERE (service,space,room)=(?,?,?)
                   AND started IS NOT NULL""",
                (key.service, key.space, key.room),
            ).fetchone():
                return None
        if self._db.execute(
            """SELECT 1 FROM standing WHERE alive
               AND (service,space,room,message)=(?,?,?,?)""",
            (proof.service, proof.space, proof.room, proof.message),
        ).fetchone():
            return keys
        return ()

    def origin(self, call: CallId) -> Address:
        """The exact original that asked for this call."""
        [(raw,)] = TypeAdapter(list[tuple[str]]).validate_python(
            self._db.execute(
                """SELECT json_object('service',service,'space',space,'room',room,
                   'message',coalesce(letter->>'$.original',message))
                   FROM invocation JOIN request USING(request_id) WHERE call_id=?""",
                (call,),
            ).fetchall()
        )
        return Address.model_validate_json(raw)

    def standing(self, call: CallId) -> tuple[bool, bool]:
        """Whether the original of this call is alive, and whether its room is confirmed."""
        row = TypeAdapter(tuple[int, int] | None).validate_python(
            self._db.execute(
                """SELECT alive,checked FROM standing JOIN invocation USING(request_id)
                   WHERE call_id=?""",
                (call,),
            ).fetchone()
        )
        if row is None:
            raise LookupError(call)
        return bool(row[0]), bool(row[1])

    def resolve(self, part: PartId, proof: Address, *, by: WorkId | Literal["lead"]) -> bool:
        """Bind exactly one question to a later authenticated owner letter by explicit ID."""
        with self._write() as db:
            rows = db.execute(
                """SELECT q.posted,e.request_id,coalesce(r.letter->>'$.original',r.message)
                   FROM open_question q
                   JOIN runnable r ON q.request_id=r.request_id
                   JOIN runnable e ON (e.service,e.space)=(r.service,r.space)
                   WHERE q.part_id=? AND (e.service,e.space,e.room,e.message)=(?,?,?,?)
                   AND (e.letter->>'$.author')=(r.letter->>'$.author')
                   AND e.letter->>'$.original' IS NULL
                   AND (?='lead' OR (q.work_id=? AND e.session_id=r.session_id
                                     AND e.room=r.room))""",
                (part, proof.service, proof.space, proof.room, proof.message, by, by),
            ).fetchall()
            if not rows:
                return False
            [(posted, reply, origin)] = TypeAdapter(list[tuple[str, str, str]]).validate_python(
                rows
            )
            if proof.service != "discord" or int(proof.message) <= max(int(posted), int(origin)):
                return False
            _ = db.execute("UPDATE question SET reply=? WHERE part_id=?", (reply, part))
            return True

    def monitor(self, now: int) -> None:
        """Age is only a reason to alert, never proof of receipt or execution."""
        with self._write() as db:
            blocked = db.execute(
                """SELECT request_id FROM pending JOIN work USING(session_id)
                   JOIN policy USING(work_id) WHERE config->>'$.manual' IS NULL
                   AND message IS NOT NULL AND NOT EXISTS (
                     SELECT 1 FROM allowed_models m LEFT JOIN capacity c ON c.model=m.value
                     WHERE m.work_id=work.work_id AND coalesce(c.available,1))
                   AND NOT EXISTS (SELECT 1 FROM alarm a
                     WHERE a.request_id=pending.request_id AND a.cause='capacity')"""
            ).fetchall()
            for (request,) in TypeAdapter(list[tuple[str]]).validate_python(blocked):
                self._alert(request, "capacity", "Waiting for an available model.")
            waiting = db.execute(
                """SELECT r.request_id FROM executable r JOIN invocation i USING(session_id)
                   WHERE NOT r.finished AND r.message IS NOT NULL AND r.request_id!=i.request_id
                   AND i.phase='running' AND (i.call_id IN (SELECT call_id FROM runner_alert)
                    OR i.call_id IN (SELECT call_id FROM opening WHERE failures=4)
                    OR i.call_id IN (SELECT call_id FROM outcome))
                   AND NOT EXISTS (SELECT 1 FROM alarm a
                     WHERE a.request_id=r.request_id AND a.cause='waiting')"""
            ).fetchall()
            for (request,) in TypeAdapter(list[tuple[str]]).validate_python(waiting):
                self._alert(request, "waiting", "An earlier task is holding up this request.")
            rows = db.execute(
                """SELECT DISTINCT work_id,b.batch_id,b.request_id FROM publication b
                   JOIN part p USING(batch_id) JOIN sendable USING(batch_id)
                   JOIN request r USING(request_id) JOIN work USING(session_id)
                   LEFT JOIN stopped s USING(service,space,room,message)
                   WHERE p.posted IS NULL AND s.message IS NULL AND b.created<=?
                   AND b.batch_id IN (SELECT batch_id FROM pending_batch)""",
                (now - _WARN_AFTER,),
            ).fetchall()
            for work, batch, request in TypeAdapter(list[tuple[str, str, str]]).validate_python(
                rows
            ):
                self._record(
                    db,
                    Report(
                        work=WorkId(work),
                        event=f"undelivered:{batch}",
                        content=f"{request}/{batch}: not delivered",
                    ),
                )
                self._delivery_alert(batch)

    def _delivery_alert(self, batch: str) -> None:
        rows = self._db.execute(
            """SELECT request_id,cause FROM delivery_cause c WHERE batch_id=?
               AND NOT EXISTS (SELECT 1 FROM alarm a
                 WHERE a.request_id=c.request_id AND a.cause=c.cause)""",
            (batch,),
        ).fetchall()
        for request, cause in TypeAdapter(list[tuple[str, str]]).validate_python(rows):
            self._alert(
                request,
                cause,
                "Delivery was delayed or rejected. The message may already have arrived.",
            )

    def reserve(self, ticket: Ticket) -> bool:
        """A ticket is globally single-use, including while the original work is still running."""
        if not ticket.argv or not ticket.key or not ticket.server:
            raise ValueError(ticket.key)
        with self._write() as db:
            return bool(
                db.execute(
                    """INSERT INTO remote(ticket,call_id,digest) VALUES (?,?,?)
                   ON CONFLICT(ticket) DO NOTHING""",
                    (ticket.key, ticket.call, ticket.digest),
                ).rowcount
            )

    def reserved(self, ticket: Ticket) -> bool:
        """Distinguish a new submission from a running ticket during handoff."""
        return (
            self._db.execute("SELECT 1 FROM remote WHERE ticket=?", (ticket.key,)).fetchone()
            is not None
        )

    def failed_remote(self, ticket: Ticket) -> None:
        """Only the launcher's own negative receipt can prove non-execution."""
        with self._write():
            self._remote_report(ticket.key, "Remote job failed to start", event="not-started")

    def remote_exit(self, ticket: Ticket) -> int | None:
        """Unconfirmed exit is never success."""
        rows = self._db.execute(
            "SELECT exit_code FROM remote WHERE (ticket,call_id,digest)=(?,?,?)",
            (ticket.key, ticket.call, ticket.digest),
        ).fetchall()
        if not rows:
            raise LookupError(ticket.key)
        return TypeAdapter(list[tuple[int | None]]).validate_python(rows)[0][0]

    def finish_remote(self, ticket: Ticket, code: int) -> None:
        """Keep the original request link even after the local answer was posted."""
        with self._write() as db:
            previous = self.remote_exit(ticket)
            if previous is not None and previous != code:
                raise FileExistsError(ticket.key)
            _ = db.execute("UPDATE remote SET exit_code=? WHERE ticket=?", (code, ticket.key))
            self._remote_report(ticket.key, f"Exit code {code}", event="exit")

    def _remote_report(self, key: str, text: str, *, event: str) -> None:
        rows = self._db.execute(
            """SELECT work_id,request_id FROM remote JOIN invocation USING(call_id)
               JOIN work USING(session_id) WHERE ticket=?""",
            (key,),
        ).fetchall()
        [(work, request)] = TypeAdapter(list[tuple[str, str]]).validate_python(rows)
        self._record(
            self._db,
            Report(
                work=WorkId(work), event=f"remote:{event}:{key}", content=f"{request}/{key}: {text}"
            ),
        )

    def missing_remote(self, key: str | None = None) -> None:
        """Surface unfinished tickets at startup without attempting to repeat the command."""
        with self._write() as db:
            rows = db.execute(
                "SELECT ticket FROM remote WHERE exit_code IS NULL AND (? IS NULL OR ticket=?)",
                (key, key),
            ).fetchall()
            for (ticket,) in TypeAdapter(list[tuple[str]]).validate_python(rows):
                self._remote_report(ticket, "Remote exit unconfirmed", event="unconfirmed")
