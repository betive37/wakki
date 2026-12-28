"""A durable, isolated Discord test peer. Every send appends, even a duplicate."""

import sqlite3
from collections.abc import Generator, Iterator
from contextlib import closing, contextmanager
from pathlib import Path
from time import time_ns
from typing import Final, Literal

from pydantic import TypeAdapter

from .discord import EPOCH_MS, Access, Created
from .domain import Answer, Job, Post, Receipt, Sink, Value
from .store import Store, ledger

_RECEIPTS: Final = TypeAdapter(list[tuple[int, str]])


class FakeDiscord:
    """Append-only accepted messages, independent of the hub and its transactions."""

    def __init__(self, db: sqlite3.Connection) -> None:
        """Create a receipt log where duplicate posts remain observable."""
        self._db: Final = db
        self.generation: str | None = None
        _ = db.execute(
            "CREATE TABLE IF NOT EXISTS accepted (id INTEGER PRIMARY KEY, payload TEXT NOT NULL)"
        )
        _ = db.execute(
            "CREATE INDEX IF NOT EXISTS by_part ON accepted(json_extract(payload,'$.part'))"
        )
        _ = db.execute(
            "CREATE TABLE IF NOT EXISTS sender(id INTEGER PRIMARY KEY, generation TEXT NOT NULL)"
        )

    def published(self, generation: str) -> bool:
        """Read direct writer evidence, not counts or approximate send times."""
        return (
            self._db.execute("SELECT 1 FROM sender WHERE generation=?", (generation,)).fetchone()
            is not None
        )

    def send(self, post: Post) -> Receipt:
        """Commit before acknowledging. There is deliberately no uniqueness on part."""
        clock = (time_ns() // 1_000_000 - EPOCH_MS) << 22
        with self._db as db:
            row = db.execute(
                """INSERT INTO accepted(id,payload)
                   VALUES (max(?,?,coalesce((SELECT max(id)+1 FROM accepted),0)),?)
                   RETURNING id,payload""",
                (clock, int(post.floor) + 1, post.model_dump_json()),
            ).fetchall()
            [(message, raw)] = _RECEIPTS.validate_python(row, strict=True)
            if self.generation is not None:
                _ = db.execute("INSERT INTO sender VALUES (?,?)", (message, self.generation))
        return Receipt(post=Post.model_validate_json(raw), message=str(message))

    def reconcile(self, post: Post) -> Receipt | Literal[False] | None:
        """The synchronous test peer can prove absence after a writer stops."""
        rows = self._db.execute(
            "SELECT id,payload FROM accepted WHERE json_extract(payload,'$.part')=?",
            (post.part,),
        ).fetchall()
        receipts = _RECEIPTS.validate_python(rows, strict=True)
        if not receipts:
            return False
        if len(receipts) != 1:
            return None
        message, raw = receipts[0]
        return Receipt(post=Post.model_validate_json(raw), message=str(message))

    def history(self) -> Iterator[Receipt]:
        """Expose every accepted payload in receiver order, not the hub's send count."""
        rows = self._db.execute("SELECT id,payload FROM accepted ORDER BY id").fetchall()
        for message, raw in _RECEIPTS.validate_python(rows, strict=True):
            yield Receipt(post=Post.model_validate_json(raw), message=str(message))


@contextmanager
def peer(path: Path) -> Generator[FakeDiscord, None, None]:
    """Use an independent database with synchronous commits for the test peer."""
    with closing(sqlite3.connect(path)) as db:
        _ = db.execute("PRAGMA synchronous=FULL")
        yield FakeDiscord(db)


class Replay(Value):
    """A re-readable gateway log and access scope. No credentials or network."""

    access: Access
    events: tuple[Created, ...]


def _respond(hub: Store, job: Job) -> None:
    """Supply deterministic, numbered parts in place of a live model."""
    letter = job.letter
    parts = (f"Received {letter.source.message}",)
    if letter.attachments:
        parts += (f"Attachments: {len(letter.attachments)}",)
    if not hub.answer(Answer(identity=job.identity, parts=parts)):
        raise LookupError(job.identity.call)


@contextmanager
def manual_ledger(path: Path) -> Generator[Store]:
    """Explicitly select the deterministic responder instead of an RPC process."""
    with ledger(path, policy="manual") as hub:
        yield hub


def replay(directory: Path, batch: Replay) -> None:
    """Run a gateway batch against the local durable peer."""
    directory.mkdir(parents=True, exist_ok=True)
    with manual_ledger(directory / "state.db") as hub, peer(directory / "discord.db") as receiver:
        process(hub, receiver, batch)


def process(hub: Store, receiver: Sink, batch: Replay) -> None:
    """Replay the source including reconnects, then recover calls and deliveries."""
    for event in batch.events:
        letter = batch.access.accept(event.d)
        if letter is not None:
            _ = hub.receive(letter)
    for active in hub.running():
        _respond(hub, active)
    while job := hub.claim("simulation"):
        _respond(hub, job)
    while hub.deliver(receiver):
        continue
