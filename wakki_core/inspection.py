"""Opt-in inspection queue, with no dependency from publication on a verdict."""

import asyncio
from asyncio.subprocess import DEVNULL
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from pathlib import Path
from queue import Empty, SimpleQueue
from threading import Thread
from time import time
from typing import Final

import anyio
from pydantic import TypeAdapter

from .domain import CallId, Post
from .effects import Effects


@dataclass(frozen=True, slots=True)
class Check:
    """An immutable copy. The checker has no posting or editing capability."""

    call: CallId
    parts: tuple[Post, ...]


def external(executable: Path) -> Callable[[Check], str | None]:
    """Call the configured checker off the writer. Never publish its output."""

    async def run(check: Check) -> str | None:
        try:
            with anyio.fail_after(5):
                verdict = await anyio.run_process(
                    [str(executable)],
                    input=TypeAdapter(Check).dump_json(check),
                    stdout=DEVNULL,
                    stderr=DEVNULL,
                    check=False,
                )
        except TimeoutError:
            return "Checker timed out"
        return f"Pre-post check warning: exit {verdict.returncode}" if verdict.returncode else None

    return lambda check: anyio.run(run, check)


class Inspector:
    """A bounded single consumer: a stalled checker cannot stall the writer."""

    def __init__(self, inspect: Callable[[Check], str | None]) -> None:
        """The hub owner thread handles deadlines and all database writes."""
        self._inspect: Final = inspect
        self._results: Final[SimpleQueue[tuple[CallId, str | None, float]]] = SimpleQueue()
        self._worker: Thread | None = None

    def submit(self, check: Check, effects: Effects, eligible: Callable[[], bool]) -> None:
        """Dispatch, never wait. A busy service is reported privately."""
        if self._worker is not None and self._worker.is_alive():
            self._results.put((check.call, "Checker busy", time()))
            return
        loop = asyncio.get_running_loop() if effects.serving else None
        allowed = eligible()
        self._worker = Thread(target=self._run, args=(check, eligible, loop, allowed), daemon=True)
        self._worker.start()

    def _run(
        self,
        check: Check,
        eligible: Callable[[], bool],
        loop: asyncio.AbstractEventLoop | None,
        allowed: bool,  # noqa: FBT001 - thread target arguments are positional.
    ) -> None:
        async def approve() -> bool:
            return eligible()

        try:
            if loop:
                allowed = asyncio.run_coroutine_threadsafe(approve(), loop).result(timeout=5)
            result = self._inspect(check) if allowed else "Check skipped during shutdown"
        except (OSError, RuntimeError, ValueError):
            result = "Check failed"
        self._results.put((check.call, result, time()))

    def results(self) -> Iterator[tuple[CallId, str | None, float]]:
        """Retrieve only completed observations."""
        while True:
            try:
                yield self._results.get_nowait()
            except Empty:
                return
