"""A read-only work projection; no transcript, inbox, or uploaded content is exported."""

import sqlite3
from contextlib import closing
from pathlib import Path
from typing import Literal

from pydantic import BaseModel, TypeAdapter

from .domain import Value


class Card(Value):
    """Small work summary for a local status reader."""

    key: str
    title: str
    thread: str
    room: str
    thread_id: str | None
    folder: str | None
    model: str | None
    last_report_ms: int | None
    open_questions: int
    opened_ms: int
    agent: Literal["working", "idle", "gone"]
    live: bool
    status: Literal["open", "closed"]
    closed_ms: int | None
    dialogs: tuple[dict[str, str], ...]
    held_by: str | None


class _Row(BaseModel):
    """Older ledgers can be read before their first writable startup."""

    work_id: str
    service: str
    room: str
    parent: str | None = None
    folder: str | None = None
    folder_missing: bool = False
    model: str | None
    last_report_ms: int | None = None
    opened_ms: int | None
    running: bool
    held: bool
    closed_ms: int | None
    dialogs: str


def snapshot(path: Path) -> bytes:
    """Use a single read snapshot, even if the writer owns the process lock."""
    if not path.exists():
        return b"[]"
    with closing(sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True)) as db:
        db.row_factory = sqlite3.Row
        rows: list[sqlite3.Row] = db.execute(
            """SELECT w.*,
               (SELECT model FROM invocation i WHERE i.session_id=w.session_id
                ORDER BY i.rowid DESC LIMIT 1) AS model,
               EXISTS(SELECT 1 FROM invocation i WHERE i.session_id=w.session_id
                      AND phase='running') AS running,
               EXISTS(SELECT 1 FROM invocation i WHERE i.session_id=w.session_id
                       AND phase='running' AND (call_id IN (SELECT call_id FROM outcome)
                           OR call_id IN (SELECT call_id FROM runner_alert))) AS held,
               closed_ms,
               (SELECT json_group_array(part_id) FROM open_question q
                WHERE q.work_id=w.work_id) AS dialogs
               FROM work w LEFT JOIN removed USING(service,space,room) ORDER BY w.work_id"""
        ).fetchall()
    cards: list[Card] = []
    for row in rows:
        work = _Row.model_validate(dict(row))
        questions = TypeAdapter(list[str]).validate_json(work.dialogs)
        held = "folder" if work.folder_missing else "runner" if work.held else None
        gone = work.closed_ms is not None or held is not None
        live = work.running and not gone
        cards.append(
            Card(
                key=work.work_id,
                title=work.work_id,
                thread=f"{work.service}:{work.room}",
                room=work.parent or work.room,
                thread_id=work.room if work.parent else None,
                folder=work.folder,
                model=work.model,
                last_report_ms=work.last_report_ms,
                open_questions=len(questions),
                opened_ms=work.opened_ms or 0,
                agent="gone" if gone else ("working" if live else "idle"),
                live=live,
                status="open" if work.closed_ms is None else "closed",
                closed_ms=work.closed_ms,
                held_by=held,
                dialogs=tuple({"id": q} for q in questions),
            )
        )
    return TypeAdapter(list[Card]).dump_json(cards)
