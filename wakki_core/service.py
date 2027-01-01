"""One SDK connection, one ledger owner, and one configured Discord account."""

import asyncio
import json
import os
import signal
import sqlite3
import sys
import tomllib
from contextlib import closing
from functools import partial
from pathlib import Path
from queue import Empty, SimpleQueue
from threading import Event
from time import monotonic, time
from typing import ClassVar, Final
from uuid import uuid4

import discord
import httpx2
from pydantic import BaseModel, ConfigDict, Field, TypeAdapter, ValidationError

from . import requests
from .database import GateStoppedError
from .discord import Access, Snowflake
from .engine import Engine
from .gateway import Dispatch, Gateway
from .inspection import Inspector, external
from .intake import Intake
from .operator import Operator
from .reporting import Handler
from .store import (
    IncompatibleDatabaseError,
    InvalidFolderError,
    MissingLaunchDirectoryError,
    Store,
    checked_directory,
    saved_folders,
)
from .transport import Channels
from .trial import FencedError, Trial, trial
from .work import Policy, RoomProfile

API = "https://discord.com/api/v10/"
GRACE = 120.0
_BATCH: Final = 64
_HOLD: Final = 4
_CONTENTION: Final = (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED)
_NO_DIRECTORY: Final = "Launch directory removed; start from an existing directory."


class Settings(BaseModel):
    """Commands read a local operator file, never a message or a credential embedded in it."""

    model_config: ClassVar[ConfigDict] = ConfigDict(frozen=True, extra="forbid")
    root: Path
    runner: Path
    checker: Path | None = None
    executor: Path | None = None
    handler: Handler = "work"
    profile: str
    bot: Snowflake
    after: str = Field(pattern=r"^(0|[1-9][0-9]{0,19})$")
    access: Access
    folder_roots: tuple[Path, ...] = ()
    room_folders: dict[Snowflake, Path] = Field(default_factory=dict)
    room_profiles: dict[Snowflake, str] = Field(default_factory=dict)
    profile_configs: dict[str, Path] = Field(default_factory=dict)

    @classmethod
    def load(cls, path: Path, *, preflight: bool = True) -> "Settings":
        """Preflight without creating state, loading a credential, or contacting a host."""
        with path.open("rb") as file:
            config = cls.model_validate(tomllib.load(file), strict=False)
        if not config.access.rooms or config.bot == config.access.owner:
            raise ValueError
        for name in {config.profile, *config.room_profiles.values(), *config.profile_configs}:
            _ = Policy.load(name)
        root = (path.parent / config.root).resolve()
        rooms = config.room_folders.keys() | config.room_profiles.keys()
        if not rooms <= config.access.rooms:
            raise ValueError
        overlays = {
            name: (path.parent / file).absolute() for name, file in config.profile_configs.items()
        }
        updates: dict[str, object] = {
            "root": root,
            "profile_configs": overlays,
            "folder_roots": tuple((path.parent / root).resolve() for root in config.folder_roots),
            "room_folders": {
                room: (path.parent / folder).absolute()
                for room, folder in config.room_folders.items()
            },
        }
        for name, executable in (
            ("runner", config.runner),
            ("checker", config.checker),
            ("executor", config.executor),
        ):
            if executable is not None:
                resolved = (path.parent / executable).resolve(strict=preflight)
                if preflight and (not resolved.is_file() or not os.access(resolved, os.X_OK)):
                    raise ValueError
                updates[name] = resolved
        base = root if root.exists() else root.parent
        if not base.is_dir() or not os.access(base, os.W_OK | os.X_OK):
            raise ValueError
        result = config.model_copy(update=updates)
        if preflight:
            result.check_workspaces()
        return result

    def _workspace(self) -> tuple[Path, list[tuple[str, Path]]]:
        """Read the active generation, including pre-directory ledgers, without migrating it."""
        gate = self.root / "gate.db"
        if not gate.exists():
            return Path.cwd(), []
        with closing(sqlite3.connect(gate.as_uri() + "?mode=ro", uri=True)) as control:
            row = TypeAdapter(tuple[str] | None).validate_python(
                control.execute("SELECT generation FROM grant").fetchone()
            )
            if row is None:
                return Path.cwd(), []
            path = self.root / row[0]
            with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as db:
                _ = db.execute("BEGIN")
                return saved_folders(db, configured=bool(self.folder_roots or self.room_folders))

    def check_workspaces(self) -> None:
        """Check every configured profile file and effective channel directory offline."""
        if any(not p.is_file() or not os.access(p, os.R_OK) for p in self.profile_configs.values()):
            raise ValueError
        try:
            self.check_folders()
        except (FileNotFoundError, MissingLaunchDirectoryError) as exc:
            raise InvalidFolderError(_NO_DIRECTORY) from exc

    def check_folders(self) -> None:
        """Diagnose every unusable binding, not just the defaults for new rooms."""
        try:
            cwd, saved = self._workspace()
        except sqlite3.Error as exc:
            reason = "Could not read the active workspace"
            raise InvalidFolderError(reason) from exc
        roots = self.folder_roots or (cwd,)
        errors: list[str] = []
        for room in sorted(self.access.rooms):
            saved.append((room, self.room_folders.get(room, cwd)))
        for room, folder in saved:
            try:
                _ = checked_directory(folder, roots)
            except ValueError as exc:
                errors.append(f"Channel {room}: {exc}")
        if not all(os.access(folder, os.X_OK) and folder.is_dir() for folder in roots):
            errors.append("Folder root missing or inaccessible")
        if errors:
            raise InvalidFolderError("\n".join(dict.fromkeys(errors)))


class _Identity(BaseModel):
    id: Snowflake


class _Ready(BaseModel):
    user: _Identity


class Session:
    """The SDK and each outbound I/O wait are independent of the writer."""

    def __init__(self, settings: Settings, client: httpx2.AsyncClient) -> None:
        """Pin operator inputs for all reconnects and generations."""
        self.client: Final = client
        self.api: Channels = Channels(client, settings.access, settings.bot)
        self.policy: Policy = Policy.load(settings.profile)
        self.profiles: Final = {
            room: RoomProfile(name, Policy.load(name), settings.profile_configs.get(name))
            for room, name in settings.room_profiles.items()
        }
        self.settings: Final = settings
        self.queue: Final = SimpleQueue[Dispatch]()
        self.link: Final = Event()
        self.stopping: Final = Event()
        self.connected_count: int = 0
        self.online: bool = False
        self.retry_at: float = 0
        self.operator: Final = Operator(
            self.api, settings.handler, settings.executor, settings.checker is not None
        )
        self.inspector: Final = Inspector(external(settings.checker)) if settings.checker else None

    def enqueue(self, event: Dispatch) -> None:
        """The SDK can revoke admission even while the writer is processing its queue."""
        if event.t == "DISCONNECTED":
            self.link.clear()
        elif event.t in ("READY", "RESUMED"):
            self.connected_count += 1
            self.link.set()
        self.queue.put(event)

    def _event(self, intake: Intake, event: Dispatch) -> None:
        try:
            event.deliver(intake.event)
        except ValidationError:
            intake.mark_gap()

    def _consume(self, intake: Intake) -> None:
        for _ in range(_BATCH):
            try:
                event = self.queue.get_nowait()
            except Empty:
                break
            self._apply(intake, event)

    def _apply(self, intake: Intake, event: Dispatch) -> None:
        if event.t == "DISCONNECTED":
            self.online = False
            intake.hub.effects.epoch += 1
        if event.t == "LINK_FAILURE":
            intake.hub.fault("gateway", str(event.d))
            return
        if event.t == "INVALID":
            intake.mark_gap()
            return
        if event.t == "READY":
            try:
                if _Ready.model_validate(event.d).user.id != self.settings.bot:
                    raise FencedError
            except ValidationError:
                intake.mark_gap()
                return
        if event.t in ("READY", "RESUMED"):
            if not self.online:
                intake.hub.late_promises(int(time()))
            self.online = True
        _ = intake.hub.effects.submit(f"event:{id(event)}", partial(self._event, intake, event))

    def _pump(self, gate: Trial, engine: Engine, intake: Intake) -> None:
        hub = engine.hub
        self._consume(intake)
        self.operator.online = self.online
        self.operator.draining = gate.requested() or self.stopping.is_set() or hub.effects.closing
        hub.effects.collect()
        engine.cancel_stopped()
        if self.online and not self.operator.draining:
            engine.indicate(self.api)
        if self.online and monotonic() >= self.retry_at:
            intake.retry()
            self.retry_at = monotonic() + 1
        self.operator.consume(gate, hub)
        now = int(time())
        if not self.online or self.operator.draining:
            hub.late_promises(now)
        _ = hub.fire(now)
        hub.monitor(now)
        _ = hub.forward(gate.accept)
        intake.pump(self.inspector)
        gate.notify(hub)

    def _serving(self) -> bool:
        return self.online and not self.stopping.is_set()

    def _admit(self, gate: Trial) -> bool:
        return self._serving() and self.link.is_set() and not gate.requested()

    async def _drive_engine(self, gate: Trial, engine: Engine) -> bool:
        review = 0.0
        while not self.stopping.is_set():
            if self.online:
                if gate.requested():
                    if await engine.quiesce(gate.grace):
                        return True
                    gate.reject_transfer()
                if monotonic() >= review:
                    await engine.watch(int(time()))
                    review = monotonic() + 30
                if not gate.requested() and self._serving():
                    _ = await engine.assign()
            if engine.active:
                _ = await engine.step(0.1)
            else:
                await asyncio.sleep(0.1)
        # Stop admitting handoffs before the potentially long shutdown drain.
        _ = gate.close_requests()
        if not await engine.quiesce(gate.grace):
            raise FencedError
        return False

    @staticmethod
    def _failed(gate: Trial, hub: Store, key: str, exc: Exception, count: int) -> None:
        if isinstance(exc, (FencedError, GateStoppedError)):
            raise exc
        if getattr(exc, "sqlite_errorcode", 0) & 255 in (
            sqlite3.SQLITE_CORRUPT,
            sqlite3.SQLITE_NOTADB,
            sqlite3.SQLITE_FULL,
            sqlite3.SQLITE_IOERR,
            sqlite3.SQLITE_READONLY,
        ):
            raise exc
        gate.control.rollback()
        hub.fault(key, type(exc).__name__, hold=count >= _HOLD)
        if key.startswith("command:"):
            with gate.control as db:
                _ = db.execute(
                    """UPDATE operator_request SET retry=max(retry,?),
                    held=held OR (? AND action IN ('remote','edit'))
                    WHERE number=? AND result IS NULL""",
                    (time() + min(60, 1 << count), count >= _HOLD, key.removeprefix("command:")),
                )

    async def drive(self, gate: Trial, engine: Engine) -> bool:
        """Process receipts, incoming frames and deadlines even during slow runner calls."""
        hub = engine.hub
        hub.bind_folders(self.settings.folder_roots, self.settings.room_folders)
        hub.bind_profiles(self.profiles)
        hub.effects.serving = True
        engine.client = self.client
        engine.handler = self.settings.handler
        engine.retiring = partial(self.operator.retiring, gate, hub)

        hub.effects.connected = partial(self._admit, gate)
        hub.effects.approval = gate.control.approval
        gate.control.warn = hub.gate_warning
        hub.effects.failed = partial(self._failed, gate, hub)
        intake = Intake(hub, self.api, after=self.settings.after, before_post=gate.ready)
        if self.online:
            intake.recover()
        else:
            intake.event("DISCONNECTED", "{}")
        self.retry_at = 0.0
        task = asyncio.create_task(self._drive_engine(gate, engine))

        def pump() -> None:
            try:
                self._pump(gate, engine, intake)
            except sqlite3.OperationalError as exc:
                # Another process can hold the inbox briefly. The next turn repeats the work.
                if getattr(exc, "sqlite_errorcode", 0) & 255 not in _CONTENTION:
                    raise
                gate.control.rollback()

        try:
            while not task.done():
                pump()
                _ = await asyncio.wait((task,), timeout=0.04)
            return task.result()
        finally:
            if not task.done():
                _ = task.cancel()
                _ = await asyncio.gather(task, return_exceptions=True)
            await hub.effects.drain(pump)

    def write(self) -> None:
        """Hold the same root lock across both sides of a transfer."""
        config = self.settings
        with trial(config.root, config.access, connection=self) as gate:
            gate.grace = GRACE
            side, _, _ = gate.current()

            async def operate() -> None:
                async with self.client:
                    _ = await gate.operate(side, self.policy, config.runner, transfer=False)

            asyncio.run(operate())


def _verify_account(gateway: Gateway, bot: str) -> None:
    if gateway.user is None or str(gateway.user.id) != bot:
        raise FencedError


async def _connect(session: Session, credential: str) -> None:
    """Network outages are not writer termination requests."""
    failures = 0
    while not session.stopping.is_set():
        initial = session.connected_count
        try:
            async with Gateway(session.enqueue) as gateway:
                await gateway.login(credential)
                _verify_account(gateway, session.settings.bot)
                await gateway.connect(reconnect=False)
        except Exception as exc:
            if isinstance(
                exc, (FencedError, discord.LoginFailure, discord.PrivilegedIntentsRequired)
            ):
                raise
            session.enqueue(Dispatch(op=0, t="LINK_FAILURE", d=type(exc).__name__))
        if session.connected_count != initial:
            failures = 0
        session.enqueue(Dispatch(op=0, t="DISCONNECTED"))
        failures = min(5, failures + 1)
        await asyncio.sleep(1 << failures)


async def serve(settings: Settings, credential: str, stop: asyncio.Event) -> None:
    """Own a single writer independently of the SDK reconnect cycle."""
    if not credential:
        raise ValueError
    try:
        settings.check_folders()
    except FileNotFoundError:
        sys.exit(_NO_DIRECTORY)
    except IncompatibleDatabaseError as exc:
        sys.exit(str(exc))
    except InvalidFolderError as exc:
        _ = sys.stderr.write(f"{exc}\n")
    client = httpx2.AsyncClient(
        base_url=API, headers={"Authorization": f"Bot {credential}"}, trust_env=False, timeout=5
    )
    session = Session(settings, client)
    connection = asyncio.create_task(_connect(session, credential))
    writer = asyncio.create_task(asyncio.to_thread(session.write))
    finishing = asyncio.create_task(stop.wait())
    try:
        _ = await asyncio.wait((writer, connection, finishing), return_when=asyncio.FIRST_COMPLETED)
    finally:
        session.stopping.set()
        _ = finishing.cancel()
        _ = connection.cancel()
        results = await asyncio.gather(connection, writer, return_exceptions=True)
        for result in results:
            if isinstance(result, Exception):
                raise result


async def _run(settings: Settings, credential: str) -> None:
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop.set)
    await serve(settings, credential, stop)


def _submit(config: Settings, number: str, action: str, raw: str, *, wait: float = 0) -> None:
    try:
        result = requests.enqueue(config.root, number, action, raw, wait=wait)
    except (ValueError, FileExistsError):
        sys.exit("Invalid or conflicting request")
    except sqlite3.OperationalError as exc:
        reason = getattr(exc, "sqlite_errorname", "not started")
        sys.exit(f"Service inbox unavailable: {reason}")
    _ = sys.stdout.write(result + "\n")


def command(args: list[str]) -> None:
    """Keep credentials out of command arguments, configuration and subprocess environments."""
    if not args[1:]:
        sys.exit("wakki check|serve|transfer|resume|ask wakki.toml [side | call | number action]")
    try:
        config = Settings.load(Path(args[1]), preflight=args[0] == "check")
    except (IncompatibleDatabaseError, InvalidFolderError) as exc:
        sys.exit(str(exc))
    except (KeyError, ValueError, OSError):
        sys.exit("Invalid wakki configuration")
    match args:
        case ["check", _]:
            _ = sys.stdout.write("configuration ok; offline\n")
        case ["serve", _]:
            if sys.stdin.isatty():
                sys.exit("Supply the bot credential on a private input stream")
            asyncio.run(_run(config, sys.stdin.readline().strip()))
        case ["transfer", _, side] if side in ("blue", "green"):
            _submit(config, uuid4().hex, "transfer", json.dumps({"side": side}))
        case ["resume", _, call]:
            _submit(config, uuid4().hex, "resume", json.dumps({"call": call}))
        case ["ask", _, number, action]:
            _submit(config, number, action, sys.stdin.read() or "{}", wait=2)
        case _:
            sys.exit("Invalid command")
