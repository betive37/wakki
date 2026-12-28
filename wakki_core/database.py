"""Retry SQLite lock contention, never a failed external operation or a disk error."""

import sqlite3
import sys
from collections.abc import Callable, Generator
from contextlib import contextmanager
from math import inf
from threading import Event
from time import monotonic, sleep
from types import TracebackType
from typing import TYPE_CHECKING, Literal, Self

from typing_extensions import override

from .effects import DRAIN_SECONDS, PausedError

if TYPE_CHECKING:
    from collections.abc import Mapping

    from _typeshed import SupportsLenAndGetItem


class Database(sqlite3.Connection):
    """Statements cannot cross an external wait."""

    patience: float = 2

    @override
    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
        /,
    ) -> Literal[False]:
        """Connection.__exit__ would roll back immediately on a busy COMMIT."""
        if self.in_transaction and exc_type is None:
            try:
                _ = self.execute("COMMIT")
            finally:
                if self.in_transaction:
                    self.rollback()
        _ = super().__exit__(exc_type, exc, tb)
        return False

    @override
    def execute(
        self, sql: str, parameters: "SupportsLenAndGetItem[object] | Mapping[str, object]" = (), /
    ) -> sqlite3.Cursor:
        """Retry only SQLite's own pre-completion contention codes."""
        start = monotonic()
        while True:
            try:
                return super().execute(sql, parameters)
            except sqlite3.OperationalError as exc:
                if (
                    getattr(exc, "sqlite_errorcode", 0) & 255
                    not in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED)
                    or monotonic() - start >= self.patience
                ):
                    raise
                self._wait(start)

    def _wait(self, _start: float) -> None:
        sleep(0.01)


class GateStoppedError(RuntimeError):
    """Shutdown could not finish because the inbox remained locked."""


class Gate(Database):
    """Retry the blocked SQL, not its caller (which may already have sent something)."""

    patience: float = inf
    warning_after: float = 10
    stopping: Event | None = None
    warn: Callable[[], None] | None = None
    _warned_at: float | None = None
    _depth: int = 0
    _stopping_since: float | None = None
    _expired: bool = False

    @override
    def __enter__(self) -> Self:
        _ = super().__enter__()
        self._depth += 1
        return self

    @override
    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
        /,
    ) -> Literal[False]:
        self._depth -= 1
        if self._depth:
            return False
        return super().__exit__(exc_type, exc, tb)

    @override
    def _wait(self, _start: float) -> None:
        now = monotonic()
        if self.stopping and self.stopping.is_set():
            if self._stopping_since is None:
                self._stopping_since = now
            if self._expired or now - max(_start, self._stopping_since) >= DRAIN_SECONDS:
                self._expired = True
                raise GateStoppedError
        if self._warned_at != _start and now - _start >= self.warning_after:
            self._warned_at = _start
            _ = sys.stderr.write("Lead alert: waiting for the gate.db lock\n")
            if self.warn:
                self.warn()
        super()._wait(_start)

    @contextmanager
    def approval(self) -> Generator[None]:
        """A permission check cannot wait out a competing transfer and then grant stale work."""
        self.patience = 0.08
        try:
            with self:
                _ = self.execute("BEGIN EXCLUSIVE")
                yield
        except sqlite3.OperationalError as exc:
            if getattr(exc, "sqlite_errorcode", 0) & 255 not in (
                sqlite3.SQLITE_BUSY,
                sqlite3.SQLITE_LOCKED,
            ):
                raise
            raise PausedError from exc
        finally:
            self.patience = inf
