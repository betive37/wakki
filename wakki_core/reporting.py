"""A work report has one destination, frozen at its first durable acceptance."""

import sqlite3
from collections.abc import Callable, Iterator
from typing import Annotated, Literal
from uuid import uuid4

from pydantic import Field, TypeAdapter

from .domain import CallId, Choices, Text, Upload, Value, WorkId, options
from .transport import fragments

Handler = Literal["work", "lead"]


class Progress(Value):
    """The call is bound by the local tool; the report does not select a room."""

    call: CallId
    event: Text
    needs: Literal["lead", "owner", "none"] = "none"
    content: Text
    files: Annotated[tuple[Upload, ...], Field(max_length=10)] = ()
    buttons: Choices = ()


class Envelope(Value):
    """The lead acknowledges this stable number, including after an uncertain attempt."""

    number: Text
    work: WorkId
    report: Progress


Lead = Callable[[Envelope], str | None]


def choices(db: sqlite3.Connection, part: str, buttons: Choices) -> None:
    """The actionable part, not a reused label, identifies a decision."""
    if buttons:
        _ = db.execute("INSERT INTO question(part_id) VALUES (?)", (part,))
        _ = db.executemany(
            "INSERT INTO button(code,label,part_id) VALUES (?,?,?)",
            ((code, label, part) for code, label in options(part, buttons)),
        )


def submit(db: sqlite3.Connection, item: Progress, handler: Handler) -> str:
    """Route exactly once inside the same write transaction as the public parts."""
    number = uuid4().hex
    inserted = db.execute(
        """INSERT INTO progress(report_id,request_id,handler,payload)
           SELECT ?,request_id,?,? FROM invocation WHERE call_id=? AND phase='running'
           ON CONFLICT(call_id,event) DO NOTHING RETURNING request_id,destination""",
        (number, handler, item.model_dump_json(), item.call),
    ).fetchall()
    if not inserted:
        prior = db.execute(
            "SELECT report_id,payload FROM progress WHERE call_id=? AND event=?",
            (item.call, item.event),
        ).fetchall()
        if not prior:
            raise LookupError(item.call)
        [(existing, raw)] = TypeAdapter(list[tuple[str, str]]).validate_python(prior)
        if Progress.model_validate_json(raw) != item:
            raise FileExistsError(item.event)
        return existing
    [(request, destination)] = TypeAdapter(list[tuple[str, str]]).validate_python(inserted)
    if destination == "room":
        _ = db.execute(
            "INSERT INTO publication(batch_id,request_id,report_id) VALUES (?,?,?)",
            (number, request, number),
        )
        # The server trims the body, and files alone are still a message.
        bodies = fragments(item.content) or ((item.content,) if item.files else ())
        parts = [(uuid4().hex, number, n, body) for n, body in enumerate(bodies)]
        _ = db.executemany(
            "INSERT INTO part(part_id,batch_id,position,body) VALUES (?,?,?,?)",
            parts,
        )
        choices(db, parts[-1][0], item.buttons)
        if item.files:
            _ = db.execute(
                "UPDATE part SET files=? WHERE batch_id=? AND position=?",
                (
                    TypeAdapter(tuple[Upload, ...]).dump_json(item.files).decode(),
                    number,
                    len(bodies) - 1,
                ),
            )
    return number


def pending(db: sqlite3.Connection) -> Iterator[Envelope]:
    """One pass over unacknowledged lead-only items. No public fallback."""
    rows = db.execute("""SELECT report_id,work_id,payload FROM progress p
        JOIN request USING(request_id) JOIN work USING(session_id)
        WHERE destination='lead' AND NOT EXISTS(
           SELECT 1 FROM lead_receipt a WHERE a.report_id=p.report_id)
        ORDER BY p.rowid""").fetchall()
    for number, work, raw in TypeAdapter(list[tuple[str, str, str]]).validate_python(rows):
        yield Envelope(number=number, work=WorkId(work), report=Progress.model_validate_json(raw))
