"""One-shot copy verifier. It cannot acquire a messenger or a send right."""

import sqlite3
import sys
from contextlib import closing
from enum import StrEnum
from pathlib import Path

from pydantic import TypeAdapter

from .domain import SessionId
from .work import same_session


class TransferError(RuntimeError):
    """The new generation cannot be proven equivalent."""


class _SessionError(TransferError):
    """The bound file cannot prove its own session number."""


class _Mismatch(StrEnum):
    REFERENCES = "foreign keys"
    INTEGRITY = "integrity"
    SCHEMA = "schema"


def verify(source: sqlite3.Connection, other: sqlite3.Connection, sessions: Path) -> None:
    """Check content, table definitions and implicit queue order, not just totals."""
    if other.execute("PRAGMA foreign_key_check").fetchone():
        raise TransferError(_Mismatch.REFERENCES)
    if other.execute("PRAGMA quick_check").fetchone() != ("ok",):
        raise TransferError(_Mismatch.INTEGRITY)
    for query in (
        "PRAGMA user_version",
        "SELECT type,name,sql FROM sqlite_schema ORDER BY type,name",
    ):
        if source.execute(query).fetchall() != other.execute(query).fetchall():
            raise TransferError(_Mismatch.SCHEMA)
    _compare_rows(source, other)
    bindings = TypeAdapter(list[tuple[str, str]]).validate_python(
        other.execute("SELECT session_id,file FROM binding").fetchall()
    )
    for session, file in bindings:
        path = Path(file).resolve()
        if not path.is_relative_to(sessions.resolve() / session) or not same_session(
            path, SessionId(session)
        ):
            raise _SessionError(session)


def _compare_rows(source: sqlite3.Connection, other: sqlite3.Connection) -> None:
    tables = TypeAdapter(list[tuple[str, str]]).validate_python(
        source.execute(
            """SELECT name,printf('SELECT rowid,* FROM "%w" ORDER BY rowid',name)
               FROM sqlite_schema WHERE type='table' ORDER BY name"""
        ).fetchall()
    )
    for name, query in tables:
        left = source.execute(query)
        right = other.execute(query)
        while rows := left.fetchmany(128):
            if rows != right.fetchmany(128):
                raise TransferError(name)
        if right.fetchone():
            raise TransferError(name)


def copy(source: Path, target: Path, sessions: Path) -> None:
    """Build a fresh detached generation. Never modify a previously active image."""
    target.touch(mode=0o600, exist_ok=False)
    with (
        closing(sqlite3.connect(source.as_uri() + "?mode=ro", uri=True)) as db,
        closing(sqlite3.connect(target)) as other,
    ):
        db.backup(other)
        verify(db, other, sessions)


if __name__ == "__main__":
    try:
        copy(Path(sys.argv[1]), Path(sys.argv[2]), Path(sys.argv[3]))
    except _SessionError as exc:
        _ = sys.stdout.write(str(exc))
        sys.exit(1)
