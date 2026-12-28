"""Suspend only the item doing network I/O, never the ledger owner's event loop."""

import asyncio
import sqlite3
from collections.abc import Awaitable, Callable
from contextlib import AbstractContextManager, nullcontext
from time import monotonic
from typing import Final, TypeVar, cast

from greenlet import getcurrent, greenlet

_T = TypeVar("_T")
DRAIN_SECONDS: Final = 5.0


class PausedError(Exception):
    """No HTTP request was issued at this boundary."""


class _Item(greenlet):
    """A continuation on the writer thread, not another writer or another event loop."""

    def __init__(self, run: Callable[[], object], owner: "Effects") -> None:
        super().__init__(run)
        self.db: Final = owner.db
        self.owner: Final = owner
        self.epoch: Final = owner.epoch
        self.eligible: Callable[[], bool] = lambda: True


def outside(
    call: Callable[[], Awaitable[_T]],
    before: Callable[[], None] | None = None,
    limit: float = 5,
    *,
    issue_record: Callable[[], None] | None = None,
) -> _T:
    """Acquire a real transport slot before granting this particular HTTP operation."""
    item = getcurrent()
    if not isinstance(item, _Item) or item.db.in_transaction:
        raise sqlite3.ProgrammingError
    owner = item.owner

    async def issue() -> _T:
        async with owner.slots:
            if not owner.admit(item, before):
                raise PausedError
            if issue_record:
                issue_record()
            async with asyncio.timeout(limit) as clock:
                owner.clocks.add(clock)
                try:
                    return await call()
                finally:
                    owner.clocks.discard(clock)

    return suspend(asyncio.create_task(issue()))


def suspend(future: asyncio.Future[_T]) -> _T:
    """Yield an issued operation to the owner without retaining a transaction."""
    item = getcurrent()
    parent = item.parent
    if not isinstance(item, _Item) or parent is None or item.db.in_transaction:
        raise sqlite3.ProgrammingError
    _ = cast("object", parent.switch(future))
    return future.result()


class Effects:
    """One live handle per target; only the ledger determines what is due."""

    def __init__(self, db: sqlite3.Connection) -> None:
        """Keep transient continuations separate from durable receipts."""
        self.db: Final = db
        self.epoch: int = 0
        self.slots: Final = asyncio.Semaphore(32)
        self.connected: Callable[[], bool] = lambda: True
        self.approval: Callable[[], AbstractContextManager[None]] = nullcontext
        self.failed: Callable[[str, Exception, int], None] | None = None
        self.clocks: Final = set[asyncio.Timeout]()
        self._waiting: Final = dict[str, tuple[_Item, asyncio.Future[object]]]()
        self._failures: Final = dict[str, tuple[int, float]]()
        self.serving: bool = False
        self.closing: bool = False

    def admit(self, item: _Item | None = None, before: Callable[[], None] | None = None) -> bool:
        """Single admission decision on the writer, never inherited from queued work."""
        if self.closing:
            return False
        try:
            with self.approval():
                if not self.connected():
                    return False
                if item is not None and (item.epoch != self.epoch or not item.eligible()):
                    return False
                if before:
                    before()
        except PausedError:
            return False
        return True

    @staticmethod
    def guard(eligible: Callable[[], bool]) -> None:
        """Recheck this item on every HTTP leg, not just its last mutation."""
        item = getcurrent()
        if isinstance(item, _Item):
            item.eligible = eligible

    def submit(self, key: str, run: Callable[[], object]) -> object:
        """Start up to the first I/O boundary, preserving same-target order."""
        if key in self._waiting or (self.closing and not key.startswith(("command:", "event:"))):
            return None
        if key in self._failures and self._failures[key][1] > monotonic():
            return None
        if not self.serving:
            return run()
        return self._advance(key, _Item(run, self))

    def failed_item(self, key: str, exc: Exception) -> None:
        """Roll back and contain an external failure, or propagate a terminal store failure."""
        if self.failed is None:
            raise exc
        count = min(6, self._failures.get(key, (0, 0.0))[0] + 1)
        self.failed(key, exc, count)
        if not key.startswith("event:"):
            self._failures[key] = count, monotonic() + min(60, 1 << count)

    def _advance(self, key: str, item: _Item) -> object:
        item.parent = getcurrent()
        try:
            result = cast("object", item.switch())
        except PausedError:
            return None
        except Exception as exc:
            if self.failed is None:
                raise
            self.failed_item(key, exc)
            return None
        if item.dead:
            _ = self._failures.pop(key, None)
            return result
        self._waiting[key] = item, cast("asyncio.Future[object]", result)
        return None

    def waiting(self, prefix: str) -> list[str]:
        """In-flight keys must not use up the next admission window."""
        return [key.removeprefix(prefix) for key in self._waiting if key.startswith(prefix)]

    def active(self, key: str) -> bool:
        """A second event for a busy room needs a later coverage pass."""
        return key in self._waiting

    def collect(self) -> None:
        """Consume completions after queued disconnects and deletes have been applied."""
        for key, (item, future) in tuple(self._waiting.items()):
            if future.done():
                del self._waiting[key]
                _ = self._advance(key, item)

    async def drain(self, pump: Callable[[], None]) -> None:
        """Seal new submissions and reap started calls before moving the writer."""
        self.closing = True
        # A long upload keeps no other room waiting. Its successor reconciles the result.
        latest = asyncio.get_running_loop().time() + DRAIN_SECONDS
        for clock in self.clocks:
            if not clock.expired():
                clock.reschedule(min(clock.when() or latest, latest))
        while self._waiting:
            _ = await asyncio.wait(
                [future for _, future in self._waiting.values()],
                timeout=0.1,
                return_when=asyncio.FIRST_COMPLETED,
            )
            pump()
