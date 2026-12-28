"""A read-only work projection; no transcript, inbox, or uploaded content is exported."""

import sqlite3
from contextlib import closing
from pathlib import Path
from typing import Literal

from pydantic import TypeAdapter

from .domain import Value


class Card(Value):
    """Small work summary for a local status reader."""

    key: str
    title: str
    thread: str
    opened_ms: int
    agent: Literal["working", "idle", "gone"]
    live: bool
    status: Literal["open", "closed"]
    closed_ms: int | None
    dialogs: tuple[dict[str, str], ...]
    held_by: str | None


def snapshot(path: Path) -> bytes:
    """Use a single read snapshot, even if the writer owns the process lock."""
    if not path.exists():
        return b"[]"
    with closing(sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True)) as db:
        rows = db.execute(
            """SELECT w.work_id,w.service,w.room,coalesce(w.opened_ms,0),
               EXISTS(SELECT 1 FROM invocation i WHERE i.session_id=w.session_id
                      AND phase='running'),
               EXISTS(SELECT 1 FROM invocation i WHERE i.session_id=w.session_id
                       AND phase='running' AND (call_id IN (SELECT call_id FROM outcome)
                           OR call_id IN (SELECT call_id FROM runner_alert))),
               closed_ms,
               (SELECT json_group_array(part_id) FROM open_question q WHERE q.work_id=w.work_id)
               FROM work w LEFT JOIN removed USING(service,space,room) ORDER BY w.work_id"""
        ).fetchall()
    cards: list[Card] = []
    for key, service, room, opened, running, held, closed, dialogs in TypeAdapter(
        list[tuple[str, str, str, int, int, int, int | None, str]]
    ).validate_python(rows):
        live = bool(running and not held and closed is None)
        cards.append(
            Card(
                key=key,
                title=key,
                thread=f"{service}:{room}",
                opened_ms=opened,
                agent="gone" if closed is not None or held else ("working" if live else "idle"),
                live=live,
                status="open" if closed is None else "closed",
                closed_ms=closed,
                held_by="runner" if held else None,
                dialogs=tuple({"id": q} for q in TypeAdapter(list[str]).validate_json(dialogs)),
            )
        )
    return TypeAdapter(list[Card]).dump_json(cards)
