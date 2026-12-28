"""Apply local data to an existing session, inside the operator's receipt transaction."""

import sqlite3
from uuid import uuid4

from pydantic import TypeAdapter

from .domain import Batch, CallId, Destination, Notice, Update


def accept(db: sqlite3.Connection, number: str, raw: str) -> str:
    """Coalesce arrivals during one request, even across replacement calls."""
    notice = Notice.model_validate_json(raw)
    if not notice.content.strip():
        raise ValueError(number)
    rows = db.execute(
        """SELECT w.session_id,w.space,w.room,w.conversation,r.message,i.call_id
           FROM work w JOIN request r USING(session_id)
           LEFT JOIN invocation i ON i.session_id=w.session_id AND i.phase='running'
           WHERE w.work_id=? AND w.service='discord' AND r.message IS NOT NULL
             AND w.session_id NOT IN (SELECT session_id FROM unavailable_work)
           ORDER BY length(r.message) DESC,r.message DESC LIMIT 1""",
        (notice.target,),
    ).fetchall()
    if notice.target == "lead" or not rows:
        _ = db.execute("INSERT INTO warning VALUES (?,?)", (f"notice:{number}", raw))
        return "lead"
    [(session, space, room, conversation, after, call)] = TypeAdapter(
        list[tuple[str, str, str, str, str, str | None]]
    ).validate_python(rows)
    item = Update(number=number, content=notice.content)
    if db.execute(
        """UPDATE request SET letter=json_insert(letter,'$.items[#]',json(?))
           WHERE session_id=? AND message IS NULL AND finished=0
           AND letter->>'$.during' IN (SELECT call_id FROM invocation WHERE request_id=(
               SELECT request_id FROM invocation WHERE call_id=?))
           AND NOT EXISTS (SELECT 1 FROM invocation i WHERE i.request_id=request.request_id)""",
        (item.model_dump_json(), session, call),
    ).rowcount:
        return "work"
    batch = Batch(
        source=Destination(service="discord", space=space, room=room, after=after),
        conversation=conversation,
        during=CallId(call) if call else None,
        items=(item,),
    )
    _ = db.execute(
        "INSERT INTO request(request_id,session_id,letter) VALUES (?,?,?)",
        (uuid4().hex, session, batch.model_dump_json()),
    )
    return "work"


def prioritize(db: sqlite3.Connection, request: str) -> None:
    """A new or newly actionable owner input wins until the prompt is issued."""
    _ = db.execute(
        """UPDATE invocation SET phase='replaced' WHERE call_id IN (
               SELECT u.call_id FROM unissued_notice u JOIN work w USING(session_id)
               JOIN policy USING(work_id) JOIN request r USING(session_id)
               WHERE r.request_id=? AND config->>'$.manual' IS NULL
           )""",
        (request,),
    )


def forward_blocked(db: sqlite3.Connection) -> None:
    """A durable mailbox entry also fences a batch if the work is later resumed."""
    changed = db.execute(
        """INSERT INTO warning
           SELECT 'forward:'||r.request_id,
                  json_object('target',w.work_id,'items',r.letter->'$.items')
           FROM request r CROSS JOIN work w USING(session_id)
           JOIN unavailable_work USING(session_id)
           WHERE r.finished=0 AND r.message IS NULL
           AND NOT EXISTS (SELECT 1 FROM dispatch d JOIN invocation i USING(call_id)
                           WHERE i.request_id=r.request_id)
           ON CONFLICT DO NOTHING"""
    )
    if changed.rowcount:
        _ = db.execute(
            """UPDATE invocation SET phase='replaced' WHERE call_id IN (
                   SELECT call_id FROM unissued_notice
                   WHERE EXISTS (SELECT 1 FROM warning WHERE ticket='forward:'||request_id)
               )"""
        )
