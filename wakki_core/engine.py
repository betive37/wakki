"""Drive independent RPC streams and the single ledger writer on the same event loop."""

import asyncio
import os
from asyncio.subprocess import DEVNULL, PIPE, Process
from collections.abc import Callable
from contextlib import AbstractContextManager, ExitStack, nullcontext, suppress
from dataclasses import dataclass, field
from functools import partial
from pathlib import Path
from time import monotonic, time
from typing import TYPE_CHECKING, Final
from uuid import UUID

import anyio
from pydantic import ValidationError

from . import actions, inbound
from .domain import Assignment, CallId, Job, Letter, Report
from .effects import PausedError, suspend
from .protocol import Conversation, ProtocolError, ToolCall, Usage, Workspace, command, prompt
from .reporting import Handler, Lead
from .store import OutsideRootsError, Store
from .transport import Channels
from .work import Availability, ProfileError, Result, exited, same_session

if TYPE_CHECKING:
    import httpx2

_GRACE: Final = 120


@dataclass(slots=True)
class _Live:
    rpc: Conversation
    process: Process
    reader: asyncio.Task[bytes | None]
    startup_deadline: float
    cwd: Path
    resources: ExitStack = field(default_factory=ExitStack)
    result: Result | None = None
    aborting: bool = False
    deferred: bool = False
    paused: bool = False
    typing_due: float = 0

    def write(self, data: bytes) -> None:
        stream = self.process.stdin
        if stream is None or stream.is_closing():
            raise BrokenPipeError
        stream.write(data)

    def close(self) -> None:
        if self.process.stdin:
            self.process.stdin.close()


async def _read(process: Process) -> bytes | None:
    if process.stdout is None:
        raise ProtocolError(process.pid)
    line = await process.stdout.readline()
    if line:
        return line
    _ = await process.wait()
    return None


class Engine:
    """Only the operator supplies the executable and the session root."""

    def __init__(
        self, hub: Store, root: Path, executable: Path, *, lead: Lead | None = None
    ) -> None:
        """Only the ledger writer consumes process events."""
        self.hub: Final = hub
        self.client: httpx2.AsyncClient | None = None
        self.handler: Handler = "work"
        self.retiring: Callable[[Assignment], AbstractContextManager[None]] = lambda _: (
            nullcontext()
        )
        self._lead: Final = lead
        self.root: Final = root.resolve()
        self.exe: Final = executable.resolve()
        self._live: Final[dict[CallId, _Live]] = {}
        self._draining: bool = False
        self._deadline: float | None = None
        self._opening: Final[dict[CallId, str]] = {}
        self._samples: Final = dict[str, asyncio.Task[Availability | None]]()

    def _warn(self, job: Job, event: str, reason: str, *, held: bool = True) -> None:
        key = job.identity
        report = Report(
            work=key.work,
            event=f"run:{key.call}:{event}",
            content=f"{key.request}/{key.call}: {reason}",
        )
        if held:
            self.hub.runner_alert(key.call, report)
        else:
            self.hub.report(report)

    async def _usage(self, model: str) -> Availability | None:
        args = [
            str(self.exe),
            "usage",
            "--json",
            "--redact",
            "--no-extensions",
            "--provider",
            model.partition("/")[0],
        ]
        try:
            budget = 15.0
            if self._deadline is not None:
                budget = min(budget, self._deadline - asyncio.get_running_loop().time())
            with anyio.fail_after(max(0, budget)):
                if not self.hub.effects.admit():
                    # Leave the captured 429 pending for recovery, not a failed usage result.
                    raise PausedError
                try:
                    cwd = Path.cwd()
                except FileNotFoundError:
                    cwd = self.root
                    cwd.mkdir(mode=0o700, parents=True, exist_ok=True)
                response = await anyio.run_process(args, cwd=cwd, stderr=DEVNULL, check=False)
            if response.returncode == 0:
                return Usage.model_validate_json(response.stdout).sample(model)
        except (OSError, TimeoutError, ValidationError):
            return None
        return None

    async def refresh(self) -> None:
        """Only a fresh provider report can restore an exhausted model."""
        for model in self.hub.unavailable():
            await self._inspect(model)

    async def _inspect(self, model: str, result: Result | None = None) -> None:
        key = result.identity.call if result else model
        if self.hub.effects.serving:
            _ = self.hub.effects.submit(f"usage:{key}", partial(self._lookup, model, result))
        else:
            self._observed(await self._usage(model), result)

    def _lookup(self, model: str, result: Result | None) -> None:
        task = self._samples.get(model)
        if task is None or task.done():
            task = asyncio.create_task(self._usage(model))
            self._samples[model] = task
        try:
            self._observed(suspend(task), result)
        finally:
            if self._samples.get(model) is task:
                del self._samples[model]

    def _observed(self, sample: Availability | None, result: Result | None) -> None:
        if result is not None:
            if sample and not sample.available:
                result = result.model_copy(update={"status": "quota", "capacity": sample})
            self._settle(result)
        elif sample:
            self.hub.observe(sample)

    def _prepare(self, job: Job, directory: Path) -> tuple[Path, list[str]] | None:
        try:
            cwd = self.hub.working_directory(job.identity.work)
        except ValueError as exc:
            self.hub.missing_directory(job.identity, outside=isinstance(exc, OutsideRootsError))
            return None
        try:
            options = self.hub.runner_options(job.identity)
            directory.mkdir(mode=0o700, parents=True, exist_ok=True)
        except (OSError, ProfileError) as exc:
            if isinstance(exc, ProfileError):
                self._warn(job, exc.code, str(exc))
            self.hub.opening_failed(job.identity, time())
            return None
        return cwd, options

    def _session_free(self, key: Assignment) -> bool:
        for call, live in self._live.items():
            if live.rpc.job.identity.session == key.session:
                # A preempted reservation may still have a process opening the session.
                # Reap it in step() before due_openings retries the new reservation.
                if not live.deferred and self.hub.issued(call) is None:
                    live.deferred = True
                    live.close()
                    with suppress(ProcessLookupError):
                        live.process.terminate()
                return False
        return True

    async def start(self, job: Job) -> bool:
        """Never send the same prompt to a second process."""
        key = job.identity
        if (
            self._draining
            or key.call in self._live
            or key.session in self._opening.values()
            or not self.hub.can_open(key.call, time())
            or not self._session_free(key)
        ):
            return False
        directory = self.root / key.session
        prepared = self._prepare(job, directory)
        if prepared is None:
            return False
        cwd, options = prepared
        bound = self.hub.bound(key.session)
        if bound and (not bound.is_relative_to(directory) or not same_session(bound, key.session)):
            self._warn(job, "session", "Session file and ID do not match")
            return False
        source = ["--resume", str(bound)] if bound else ["--session-id", str(UUID(key.session))]
        argv = [
            str(self.exe),
            "--mode",
            "rpc",
            "--no-ui",
            "--no-title",
            "--session-dir",
            str(directory),
            "--model",
            key.model,
            *options,
            *source,
        ]
        self._opening[key.call] = key.session
        try:
            if not self.hub.effects.admit():
                return False
            process = await asyncio.create_subprocess_exec(
                *argv,
                cwd=cwd,
                env={**os.environ, "PWD": str(cwd)},
                stdin=PIPE,
                stdout=PIPE,
                stderr=DEVNULL,
                limit=64 * 1024 * 1024,
            )
        except OSError:
            self.hub.opening_failed(key, time())
            return False
        finally:
            del self._opening[key.call]
        self._live[key.call] = _Live(
            Conversation(job, directory, bound),
            process,
            asyncio.create_task(_read(process)),
            monotonic() + 30,
            cwd,
        )
        return True

    async def assign(self) -> Job | None:
        """Claim work using the current allowlist, then start precisely that session."""
        if self._draining or not self.hub.effects.admit():
            return None
        for retry in self.hub.due_openings(time()):
            if await self.start(retry):
                return retry
        job = self.hub.claim()
        if job:
            _ = await self.start(job)
        return job

    def _settle(self, result: Result) -> None:
        with self.retiring(result.identity):
            if self.hub.record(result) and (answer := result.answer()):
                _ = self.hub.answer(answer)

    async def _recover_one(self, job: Job) -> None:
        key = job.identity
        if key.call in self._live or not self.hub.managed(key.work):
            return
        receipt = self.hub.result(key.call)
        if receipt:
            self._settle(receipt)
            return
        pid = self.hub.issued(key.call)
        if not pid:
            _ = await self.start(job)
            return
        if not exited(pid):
            self._warn(job, "resume", "Exit or session unconfirmed, or resume interrupted")
            return
        observed = self.hub.captured(key.call)
        if observed and (observed.settled or not self.hub.planned(key.call)):
            await self._confirm(job, observed)
            return
        path = self.hub.bound(key.session)
        with self.retiring(key):
            if path is None or not same_session(path, key.session) or not self.hub.interrupted(key):
                self._warn(job, "resume", "Exit or session unconfirmed, or resume interrupted")
                return
        if not self._draining:
            following = self.hub.claim(target=key.request)
            if following:
                _ = await self.start(following)

    async def recover(self) -> None:
        """Recover terminal evidence first. Never replay the original request blindly."""
        self.cancel_stopped()
        for job in list(self.hub.running()):
            await self._recover_one(job)

    async def watch(self, now: int) -> None:
        """Run one maintenance pass; an old process may have exited since recovery."""
        _ = self.hub.fire(now)
        self.hub.monitor(now)
        if self._lead is not None:
            _ = self.hub.forward(self._lead)
        await self.recover()
        await self.refresh()

    def indicate(self, api: Channels) -> None:
        """Only our live children can refresh Discord's ten-second typing indicator."""
        now = monotonic()
        for call, live in self._live.items():
            if live.typing_due <= now and not (live.aborting or live.result or live.deferred):
                live.typing_due = now + 8
                room = live.rpc.job.payload.source.room
                _ = self.hub.effects.submit(
                    f"typing:{room}", partial(self._typing, api, call, room)
                )

    def _typing(self, api: Channels, call: CallId, room: str) -> None:
        self.hub.effects.guard(lambda: call in self._live and not self._live[call].aborting)
        api.signal(room)

    def cancel_stopped(self) -> None:
        """An abort acknowledgement is not process exit."""
        for call in self.hub.cancelling():
            if call in self._opening:
                continue
            live = self._live.get(call)
            if live is not None:
                if not live.aborting:
                    live.aborting = True
                    with suppress(BrokenPipeError):
                        live.write(command("abort", f"abort:{call}"))
                    live.close()
                continue
            pid = self.hub.issued(call)
            if pid is None or exited(pid):
                _ = self.hub.stopped(call)

    async def _finish(self, live: _Live) -> None:
        job = live.rpc.job
        key = job.identity
        if key.call in self.hub.cancelling():
            _ = self.hub.stopped(key.call)
            return
        if live.paused:
            return
        if live.deferred:
            self.hub.release_unsent(key.call)
            return
        result = self.hub.captured(key.call)
        if result is None or (not result.settled and self.hub.planned(key.call)):
            if self.hub.issued(key.call) is not None:
                await self._recover_one(job)
            elif live.aborting:
                # The dispatch commit authorizes the only prompt write. Before
                # that commit neither a prompt nor a stored stop ticket is possible.
                self.hub.release_unsent(key.call)
            else:
                self.hub.opening_failed(key, time())
            return
        await self._confirm(job, result)

    async def _confirm(self, job: Job, result: Result) -> None:
        key = job.identity
        if not result.settled:
            self._warn(job, "settlement", "Result received but session settlement unconfirmed")
            return
        if (result.status == "completed" or result.rate_limited) and not same_session(
            Path(result.file), key.session
        ):
            self._warn(job, "session", "Session file and ID do not match")
            return
        if result.status == "error" and result.rate_limited:
            await self._inspect(key.model, result)
        else:
            self._settle(result)

    def _dispatch(self, live: _Live, file: Path) -> None:
        key = live.rpc.job.identity
        files = None
        sent = False
        try:
            if (
                self.client
                and (snapshot := self.hub.job(key.call))
                and isinstance(snapshot.payload, Letter)
                and snapshot.payload.attachments
            ):
                live.startup_deadline = monotonic() + 30
                try:
                    files = inbound.fetch(self.client, snapshot, live.resources)
                except inbound.DeletedError:
                    self.hub.stop(snapshot.letter.source)
                    return
                if self._live.get(key.call) is not live or self.hub.job(key.call) != snapshot:
                    return
            job = self.hub.dispatch_job(key, file, live.process.pid)
            if not job:
                return
            if files:
                inbound.notify(self.hub, job, files)
            previous = self.hub.continuation(key.request)
            shared = self.hub.shared_folder(key.work)
            manifest = files.model_dump_json() if files else ""
            live.write(prompt(job, previous, file, Workspace(live.cwd, shared, manifest)))
            sent = True
        except BrokenPipeError:
            self._warn(live.rpc.job, "response", "Could not verify the runner response")
        finally:
            if not sent:
                live.close()
                live.deferred = self.hub.issued(key.call) is None

    def _handle(self, live: _Live, raw: bytes) -> None:
        key = live.rpc.job.identity
        if live.aborting or live.result:
            return
        try:
            event = live.rpc.receive(raw)
            if isinstance(event, (bytes, Path)) and not self.hub.effects.admit():
                live.paused = True
                live.close()
            elif isinstance(event, bytes):
                live.write(event)
            elif isinstance(event, Path):
                _ = self.hub.effects.submit(
                    f"dispatch:{key.call}", partial(self._dispatch, live, event)
                )
            elif isinstance(event, ToolCall):
                text, error = actions.result(self.hub, key, self.handler, event.arguments)
                live.write(
                    command(
                        "host_tool_result",
                        event.id,
                        isError=error,
                        result={"content": [{"type": "text", "text": text}]},
                    )
                )
            elif isinstance(event, Result):
                self.hub.capture(event)
                if event.settled:
                    live.result = event
                    live.close()
        except (BrokenPipeError, ValidationError, ProtocolError):
            live.close()
            self._warn(live.rpc.job, "response", "Could not verify the runner response")

    async def step(self, wait_seconds: float | None = 0) -> bool:
        """Handle one command event or a proven process exit."""
        self.cancel_stopped()
        if not self._live:
            return False
        for call, item in self._live.items():
            if self.hub.issued(call) is None and monotonic() >= item.startup_deadline:
                item.close()
                if item.process.returncode is None:
                    with suppress(ProcessLookupError):
                        item.process.terminate()
        done, _ = await asyncio.wait(
            [live.reader for live in self._live.values()],
            timeout=wait_seconds,
            return_when=asyncio.FIRST_COMPLETED,
        )
        for call, live in tuple(self._live.items()):
            if live.reader not in done:
                continue
            await self._complete(call, live)
        return bool(done)

    async def _complete(self, call: CallId, live: _Live) -> None:
        try:
            line = live.reader.result()
            if line is None:
                del self._live[call]
                live.close()
                live.resources.close()
                await self._finish(live)
            else:
                self._handle(live, line)
        except Exception as exc:
            if not self.hub.effects.serving:
                raise
            self.hub.effects.failed_item(f"rpc:{call}", exc)
            live.close()
            if call not in self._live:
                self._warn(live.rpc.job, "exit", "Check whether the runner exited")
        if call in self._live:
            live.reader = asyncio.create_task(_read(live.process))

    async def _wait_children(self, deadline: float, pump: Callable[[], None] | None) -> None:
        now = asyncio.get_running_loop().time
        while self._live and (remaining := deadline - now()) > 0:
            _ = await self.step(min(remaining, 1))
            if pump:
                pump()

    async def drain(
        self, seconds: float = _GRACE, *, pump: Callable[[], None] | None = None
    ) -> tuple[CallId, ...]:
        """Stop new claims, service active sessions, and return unresolved calls at the cap."""
        self._draining = True
        now = asyncio.get_running_loop().time
        deadline = now() + min(_GRACE, seconds)
        self._deadline = deadline
        await self._wait_children(deadline, pump)
        for live in self._live.values():
            if self.hub.issued(live.rpc.job.identity.call) is not None:
                self._warn(live.rpc.job, "restart", "Restart wait timed out", held=False)
        self._deadline = None
        pending = tuple(dict.fromkeys((*self._live, *self._opening, *self.hub.outstanding())))
        if pending:
            self._draining = False
        return pending

    async def quiesce(
        self, seconds: float = _GRACE, *, pump: Callable[[], None] | None = None
    ) -> bool:
        """Finish work, then request a clean RPC stop of only our own remaining children."""
        if not await self.drain(seconds, pump=pump):
            return True
        self._draining = True
        for live in self._live.values():
            if not live.result and not live.aborting:
                call = live.rpc.job.identity.call
                self.hub.plan_stop(call)
                if not self.hub.captured(call):
                    live.aborting = True
                with suppress(BrokenPipeError):
                    live.write(command("abort", f"handoff:{live.rpc.job.identity.call}"))
                live.close()
        now = asyncio.get_running_loop().time
        self._deadline = now() + 3
        await self._wait_children(self._deadline, pump)
        self._deadline = None
        if (
            self._live
            or self._opening
            or any(
                (pid := self.hub.issued(call)) is None or not exited(pid)
                for call in self.hub.outstanding()
            )
        ):
            self._draining = False
            return False
        return True

    @property
    def active(self) -> bool:
        """Whether the writer has a child to service."""
        return bool(self._live)
