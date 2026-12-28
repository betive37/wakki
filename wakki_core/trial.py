"""An isolated blue/green rehearsal. The copy worker never owns the delivery lock."""

import asyncio
import json
import sqlite3
import sys
from asyncio.subprocess import DEVNULL, PIPE
from collections.abc import Generator
from contextlib import closing, contextmanager, nullcontext, suppress
from fcntl import LOCK_EX, LOCK_NB, LOCK_SH, flock
from pathlib import Path
from threading import Event
from time import monotonic, time
from typing import Final, Literal, Protocol
from uuid import UUID, uuid4

from pydantic import TypeAdapter

from . import requests
from .database import Database, Gate
from .discord import Access
from .domain import Letter
from .engine import Engine
from .ownership import Action, Child, New, Old, Ownership, Published, Stored
from .reporting import Envelope
from .simulation import FakeDiscord, Replay, peer
from .state import Room
from .store import Store, ledger
from .transport import Channels
from .work import Policy, exited

Side = Literal["blue", "green"]
_LIMIT: Final = 10.0


class FencedError(RuntimeError):
    """No automatic send when ownership or an external effect is unresolved."""


def opposite(side: Side) -> Side:
    """Both directions follow exactly the same protocol."""
    return "green" if side == "blue" else "blue"


class Connection(Protocol):
    """The same generation controller drives either a batch or a connected session."""

    api: Channels
    policy: Policy
    stopping: Event

    async def drive(self, gate: "Trial", engine: Engine) -> bool:
        """Return True only after a requested handover has drained."""
        ...


class Trial:
    """All side operations run under one receiver-scoped process lock."""

    def __init__(
        self,
        root: Path,
        control: Gate,
        access: Access,
        receiver: FakeDiscord | Connection,
    ) -> None:
        """Use a private local receiver, not the real bot transport."""
        self.root: Final = root
        self.control: Final = control
        self.access: Final = access
        self._endpoint: Final = receiver
        self.sessions: Final = root / "sessions"
        self.grace: float = 120
        self._filled: set[Path] = set()

    @property
    def receiver(self) -> FakeDiscord:
        """The isolated test peer cannot be selected for a connected writer."""
        if not isinstance(self._endpoint, FakeDiscord):
            raise FencedError
        return self._endpoint

    @contextmanager
    def _ledger(self, path: Path) -> Generator[Store]:
        policy = None if isinstance(self._endpoint, FakeDiscord) else self._endpoint.policy
        with ledger(path, policy=policy) as hub:
            yield hub

    def current(self) -> tuple[Side, Path, str]:
        """Read the only grant. A stale side name cannot reactivate a stale database."""
        side, generation, phase = TypeAdapter(tuple[Side, str, str]).validate_python(
            self.control.execute("SELECT side,generation,phase FROM grant").fetchone()
        )
        return side, self.root / generation, phase

    def _set(self, phase: str, notice: str | None = None) -> None:
        with self.control as db:
            _ = db.execute("UPDATE grant SET phase=?", (phase,))
            if notice:
                _ = db.execute("INSERT INTO notice SELECT generation,? FROM grant", (notice,))

    def alerts(self) -> list[str]:
        """The private supervisor mailbox is independent of either work database."""
        return [
            text
            for (text,) in TypeAdapter(list[tuple[str]]).validate_python(
                self.control.execute("SELECT message FROM notice ORDER BY rowid").fetchall()
            )
        ]

    def private_events(self) -> list[str]:
        """Only event identifiers go to the local operator, never report bodies."""
        _, path, _ = self.current()
        with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as db:
            rows = db.execute("SELECT work_id,event FROM inbox ORDER BY rowid").fetchall()
        return [
            f"{work}:{event}"
            for work, event in TypeAdapter(list[tuple[str, str]]).validate_python(rows)
        ]

    def accept(self, envelope: Envelope) -> str | None:
        """Publish to the lead mailbox once; an unavailable mailbox never acknowledges."""
        try:
            with self.control as db:
                cur = db.execute(
                    """INSERT INTO mailbox VALUES (?,?) ON CONFLICT(number)
                    DO UPDATE SET body=excluded.body WHERE body=excluded.body""",
                    (envelope.number, envelope.model_dump_json()),
                )
                if not cur.rowcount:
                    raise FileExistsError(envelope.number)
        except sqlite3.OperationalError:
            return None
        return envelope.number

    def feed(self, batch: Replay) -> None:
        """Capture owner history outside either generation, even during a pause."""
        if batch.access != self.access:
            raise PermissionError(batch.access.guild)
        self._filled.clear()
        with self.control as db:
            for event in batch.events:
                if item := self.access.accept(event.d):
                    _ = db.execute(
                        "INSERT INTO history VALUES (?,?,?) ON CONFLICT DO NOTHING",
                        (item.source.room, item.source.message, item.model_dump_json()),
                    )

    def _fill(self, hub: Store, policy: Policy, deadline: float | None = None) -> None:
        for room in self.access.rooms:
            scan = hub.begin(Room("discord", self.access.guild, room), "0")
            rows = TypeAdapter(list[tuple[str]]).validate_python(
                self.control.execute(
                    """SELECT letter FROM history WHERE room=? ORDER BY length(message),message""",
                    (room,),
                ).fetchall()
            )
            high = int(scan.cursor)
            for (raw,) in rows:
                if deadline is not None and monotonic() >= deadline:
                    raise TimeoutError
                item = Letter.model_validate_json(raw)
                _ = hub.receive(item, initial=policy)
                high = max(high, int(item.source.message))
            hub.finish(scan, str(high))

    @contextmanager
    def writer(self, side: Side, policy: Policy, *, activating: bool = False) -> Generator[Store]:
        """A runner can only open the active generation after overlapping history."""
        active, path, phase = self.current()
        if (
            side != active
            or phase != ("activating" if activating else "open")
            or not path.is_file()
        ):
            raise FencedError(side)
        old: Old = "stopped" if activating else "active"
        new: New = "active" if activating else "absent"
        if self._decision(path, old, new) not in ("keep", "keep_new"):
            self._set(phase if activating else "blocked", "외부 효과 확인 전 발송 차단")
            raise FencedError(side)
        with ledger(path, policy=policy) as hub:
            if isinstance(self._endpoint, FakeDiscord):
                self.receiver.generation = path.name
                if path not in self._filled:
                    self._fill(hub, policy)
                    self._filled.add(path)
            yield hub

    @staticmethod
    def _child(hub: Store) -> Child:
        for call in hub.outstanding():
            pid = hub.issued(call)
            if pid is None:
                return "unknown"
            if not exited(pid):
                return "live"
        return "dead"

    def _decision(self, path: Path, old: Old, new: New) -> Action:
        published: Published = "unknown" if old == "stopped" else "no"
        child: Child = "unknown"
        stored: Stored = "unknown"
        try:
            if old == "stopped" and isinstance(self._endpoint, FakeDiscord):
                published = "yes" if self.receiver.published(path.name) else "no"
            elif old == "stopped":
                published = "no" if self.current()[2] == "activating" else "unknown"
            if path.is_file():
                with self._ledger(path) as hub:
                    child = self._child(hub)
                    stored = "confirmed"
        except (OSError, sqlite3.Error):
            stored = "unknown"
        return Ownership(old, new, child, published, stored).decide()

    async def _copy(self, path: Path, target: Path) -> str | None:
        child = await asyncio.create_subprocess_exec(
            sys.executable,
            "-m",
            "wakki_core.transfer",
            str(path),
            str(target),
            str(self.sessions),
            stdin=DEVNULL,
            stdout=PIPE,
        )
        try:
            data, _ = await child.communicate()
            if child.returncode == 0:
                return None
            detail = f" (세션 {UUID(data.decode('ascii')).hex})" if data else ""
            return f"사본 대조 실패: 기존 판으로 복귀{detail}"
        finally:
            if child.returncode is None:
                with suppress(ProcessLookupError):
                    child.kill()
                with suppress(TimeoutError):
                    _ = await asyncio.wait_for(child.wait(), 0.5)

    def _abandon(self, target: Path, reason: str) -> None:
        """Return to the incumbent and drop only the copy that never became a generation."""
        self._set("open", reason)
        self._filled.discard(target)
        with suppress(OSError):
            for suffix in ("", "-wal", "-shm", ".lock"):
                Path(str(target) + suffix).unlink(missing_ok=True)

    @property
    def stopping(self) -> bool:
        """The connection owns shutdown, including while the writer is between sides."""
        stop = self.control.stopping
        return stop is not None and stop.is_set()

    async def switch(
        self, side: Side, policy: Policy, *, budget: float = _LIMIT, activate: bool = False
    ) -> Side | None:
        """Only the supervisor may commit ownership; the child has no publication API."""
        active, path, phase = self.current()
        if active != side or phase not in {"open", "blocked"} or not path.is_file():
            raise FencedError(side)
        self._set("checking")
        action = self._decision(path, "fenced", "absent")
        if action != "restore":
            phase = "open" if action == "wait" else "blocked"
            self._set(phase, "외부 효과 또는 실행 중 자식 확인 필요")
            return side if action == "wait" else None
        self._set("copying")
        # Waiting for the gate is not time spent copying a generation.
        deadline = monotonic() + min(budget, _LIMIT - 1)
        next_side = opposite(side)
        name = f"{next_side}-{uuid4().hex}.db"
        target = self.root / name
        try:
            if self.stopping or monotonic() >= deadline:
                raise TimeoutError
            async with asyncio.timeout(deadline - monotonic()):
                if reason := await self._copy(path, target):
                    self._abandon(target, reason)
                    return side
                if isinstance(self._endpoint, FakeDiscord) and path not in self._filled:
                    with ledger(target) as hub:
                        self._fill(hub, policy, deadline)
                self._filled.add(target)
                if monotonic() >= deadline:
                    raise TimeoutError
        except (OSError, sqlite3.Error, ValueError):
            self._abandon(target, "전환 실패 또는 상한 도달: 기존 판으로 복귀")
            return side
        except asyncio.CancelledError:
            self._abandon(target, "전환 중단: 발송 전 기존 판으로 복귀")
            raise
        if self._decision(target, "fenced", "ready") != "activate" or monotonic() >= deadline:
            self._abandon(target, "최종 사본 대조 실패·시간 초과: 기존 판으로 복귀")
            return side
        return self._promote(path, target, next_side, activate=activate)

    def _promote(self, path: Path, target: Path, next_side: Side, *, activate: bool) -> Side:
        """Check shutdown after obtaining the write lock, before retiring the old owner."""
        with self.control as db:
            _ = db.execute("BEGIN EXCLUSIVE")
            if self.stopping:
                self._abandon(target, "종료 중 전환 취소: 기존 판 유지")
                return opposite(next_side)
            _ = db.execute("DELETE FROM change WHERE generation=?", (path.name,))
            _ = db.execute("INSERT INTO retired VALUES (?)", (path.name,))
            _ = db.execute(
                "UPDATE grant SET phase=?,side=?,generation=?",
                ("activating" if activate else "open", next_side, target.name),
            )
        return next_side

    def uncertain(self) -> None:
        """Only return to the former owner if the receiver proves no new send."""
        side, path, _ = self.current()
        action = self._decision(path, "stopped", "failed")
        if action == "restore":
            with self.control as db:
                _ = db.execute("DELETE FROM change WHERE generation=?", (path.name,))
                _ = db.execute("UPDATE grant SET side=?,phase='open'", (opposite(side),))
                _ = db.execute(
                    "INSERT INTO notice SELECT generation,? FROM grant",
                    ("새 판 미발송 확인: 최신 원장으로 기존 판 복귀",),
                )
            return
        if action in ("wait", "check"):
            self._set("activating", "기동 중단: 자식 종료·대조 후 재확인")
        else:
            self._set("incident", "새 판 기동 중단: 발송 이력 확인 필요")

    def interrupted(self) -> None:
        """Recover only before an activation whose source was already reconciled."""
        if not isinstance(self._endpoint, FakeDiscord):
            # A locked inbox may have outlasted the previous writer's shutdown deadline.
            self._cancel_transfers()
        _, path, phase = self.current()
        if phase in ("copying", "checking", "blocked"):
            new: New = "copying" if phase == "copying" else "absent"
            if self._decision(path, "fenced", new) == "restore":
                self._set("open", "전환 중단: 발송 전 기존 판으로 복귀")
            else:
                self._set("blocked", "대조 중단: 발송 확인 필요")
        elif phase == "activating":
            self.uncertain()

    def _pump(self, hub: Store) -> None:
        _ = hub.forward(self.accept)
        self.notify(hub)
        _ = hub.fire(int(time()))
        hub.monitor(int(time()))
        _ = hub.deliver(self.receiver)
        _, path, phase = self.current()
        if phase == "activating" and self.receiver.published(path.name):
            self._set("open")

    def prune(self) -> None:
        """Keep the last verified fallback and only remove generations we retired."""
        rows = self.control.execute(
            """SELECT generation FROM retired WHERE generation NOT IN (SELECT generation FROM grant)
               ORDER BY rowid DESC LIMIT -1 OFFSET 1"""
        ).fetchall()
        for (name,) in TypeAdapter(list[tuple[str]]).validate_python(rows):
            path = self.root / name
            if path.parent != self.root:
                raise FencedError(name)
            try:
                with path.with_suffix(".db.lock").open("ab") as guard:
                    flock(guard, LOCK_EX | LOCK_NB)
                    for suffix in ("", "-wal", "-shm", ".lock"):
                        Path(str(path) + suffix).unlink(missing_ok=True)
            except OSError:
                continue
            with self.control as db:
                _ = db.execute("DELETE FROM retired WHERE generation=?", (name,))

    def ready(self) -> None:
        """Fence automatic rollback at the first possible external publication."""
        if self.current()[2] == "activating":
            self._set("open")

    def reject_transfer(self) -> None:
        """Keep the current generation serving when a child cannot be retired."""
        self._consume()
        self._set(self.current()[2], "자식 종료 미확인: 전환 취소")

    def notify(self, hub: Store) -> None:
        """Persist private warnings and alarms under their own stable delivery numbers."""
        for number, body in hub.private_pending():
            try:
                with self.control as db:
                    _ = db.execute(
                        "INSERT INTO mailbox VALUES (?,?) ON CONFLICT DO NOTHING", (number, body)
                    )
                    if db.execute(
                        "SELECT body FROM mailbox WHERE number=?", (number,)
                    ).fetchone() != (body,):
                        raise FileExistsError(number)
            except sqlite3.OperationalError:
                return
            hub.ack_private(number)

    async def _service(
        self, side: Side, policy: Policy, runner: Path, *, stop: bool, activating: bool = False
    ) -> bool:
        with self.writer(side, policy, activating=activating) as hub:
            engine = Engine(hub, self.sessions, runner, lead=self.accept)
            try:
                if not isinstance(self._endpoint, FakeDiscord):
                    return await self._endpoint.drive(self, engine)
                return await self._serve(hub, engine, stop=stop)
            finally:
                self.control.warn = None
                if engine.active and (activating or self.stopping) and not await engine.quiesce(0):
                    raise FencedError
                self.notify(hub)

    async def _serve(self, hub: Store, engine: Engine, *, stop: bool) -> bool:
        hub.missing_remote()
        if not stop and not self.requested():
            self._pump(hub)
            await engine.watch(int(time()))
        review = monotonic() + 30
        while True:
            if stop or self.requested():
                if await engine.quiesce(self.grace, pump=lambda: self._pump(hub)):
                    return True
                self.reject_transfer()
                stop = False
            if monotonic() >= review:
                await engine.watch(int(time()))
                review = monotonic() + 30
            if not engine.active and not await engine.assign():
                break
            if engine.active:
                _ = await engine.step(1)
                self._pump(hub)
        while hub.deliver(self.receiver):
            continue
        return stop or self.close_requests()

    def _cancel_transfers(self) -> None:
        with self.control as db:
            _ = db.execute("DELETE FROM change")
            _ = db.execute(
                """UPDATE operator_request
                   SET result=json_object('number',number,'state','done','result',json('false'))
                   WHERE action='transfer' AND (result IS NULL OR
                   (issued AND generation=(SELECT generation FROM grant)
                    AND result->>'$.result'))"""
            )

    def close_requests(self) -> bool:
        """Seal admission and inspect the final request in the same transaction."""
        with self.control as db:
            _ = db.execute("DELETE FROM accepting")
            if self.stopping:
                self._cancel_transfers()
                return False
            return self.requested()

    def admit(self) -> None:
        """Make the live generation eligible to receive an external command."""
        with self.control as db:
            if not self.stopping:
                _ = db.execute("INSERT OR IGNORE INTO accepting SELECT generation FROM grant")

    def requested(self) -> bool:
        """An in-flight service only accepts a request addressed to its generation."""
        return (
            self.control.execute("SELECT 1 FROM change JOIN grant USING(generation)").fetchone()
            is not None
        )

    def _consume(self) -> None:
        with self.control as db:
            _ = db.execute("DELETE FROM change WHERE generation=(SELECT generation FROM grant)")

    async def _handoff(self, side: Side, policy: Policy) -> Side:
        _ = self.close_requests()
        if self.stopping:
            return side
        result = await self.switch(side, policy, activate=True)
        if result == side:
            self._consume()
        if result is None:
            raise FencedError(side)
        return result

    async def operate(self, side: Side, policy: Policy, runner: Path, *, transfer: bool) -> Side:
        """A failed pre-activation check immediately returns control to the incumbent."""
        changing = self.current()[2] == "blocked" and transfer
        if not changing:
            changing = await self._service(side, policy, runner, stop=transfer)
        while changing and not self.stopping:
            result = await self._handoff(side, policy)
            try:
                self.prune()
                self.admit()
                if self.stopping:
                    return result
                changing = await self._service(
                    result, policy, runner, stop=False, activating=result != side
                )
            except (
                OSError,
                sqlite3.Error,
                ValueError,
                RuntimeError,
                LookupError,
                asyncio.CancelledError,
            ):
                if self.stopping:
                    raise
                if result == side or self.current()[2] != "activating":
                    raise
                self.uncertain()
                task = asyncio.current_task()
                if self.current()[2] != "open" or task is None or task.cancelling():
                    raise
                result = side
                changing = await self._service(side, policy, runner, stop=False)
            if result != side and self.current()[2] == "activating":
                self._set("open")
            side = result
        return side


@contextmanager
def trial(
    root: Path, access: Access, *, side: Side | None = None, connection: Connection | None = None
) -> Generator[Trial]:
    """Pin each writer root to one receiver and one authorized scope."""
    root = root.resolve()
    root.mkdir(mode=0o700, parents=True, exist_ok=True)
    with (
        (root / "writer.lock").open("ab") as guard,
        closing(sqlite3.connect(root / "gate.db", timeout=0, factory=Gate)) as db,
    ):
        flock(guard, LOCK_EX | LOCK_NB)
        if connection:
            db.stopping = connection.stopping
        schema = """CREATE TABLE IF NOT EXISTS grant (
            singleton INTEGER PRIMARY KEY CHECK(singleton=1),side TEXT NOT NULL,
            generation TEXT NOT NULL,phase TEXT NOT NULL,scope TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS notice(generation TEXT NOT NULL,message TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS mailbox(number TEXT PRIMARY KEY,body TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS change(generation TEXT PRIMARY KEY);
            CREATE TABLE IF NOT EXISTS retired(generation TEXT PRIMARY KEY);
            CREATE TABLE IF NOT EXISTS accepting(generation TEXT PRIMARY KEY);
            DELETE FROM accepting;
            CREATE TABLE IF NOT EXISTS endpoint(kind TEXT PRIMARY KEY);
            CREATE TABLE IF NOT EXISTS history(room TEXT,message TEXT,letter TEXT NOT NULL,
                PRIMARY KEY(room,message))"""
        for statement in schema.split(";"):
            _ = db.execute(statement)
        saved = TypeAdapter(list[tuple[str]]).validate_python(
            db.execute("SELECT scope FROM grant").fetchall()
        )
        receiver = root / "discord.db"
        kind = "simulation" if connection is None else f"discord:{connection.api.bot}"
        if saved and db.execute("SELECT kind FROM endpoint").fetchone() not in ((kind,), None):
            raise FencedError(access.guild)
        if saved and connection and not db.execute("SELECT 1 FROM endpoint").fetchone():
            raise FencedError(access.guild)
        if not saved:
            if side == "green":
                raise FencedError(side)
            with ledger(root / "blue.db", policy=connection.policy if connection else None), db:
                _ = db.execute("INSERT INTO endpoint VALUES (?)", (kind,))
                _ = db.execute(
                    "INSERT INTO grant VALUES (1,'blue','blue.db','open',?)",
                    (access.model_dump_json(),),
                )
        elif Access.model_validate_json(saved[0][0]) != access or (
            not connection and not receiver.is_file()
        ):
            raise FencedError(access.guild)
        with db:
            _ = db.execute("INSERT OR IGNORE INTO endpoint VALUES (?)", (kind,))
        requests.install(db)
        with peer(receiver) if connection is None else nullcontext(connection) as sink:
            gate = Trial(root, db, access, sink)
            gate.interrupted()
            gate.prune()
            if side is not None and gate.current()[0] != side:
                raise FencedError(side)
            gate.admit()
            try:
                yield gate
            finally:
                _ = gate.close_requests()


def request(root: Path, side: Side) -> bool:
    """Request transfer from another process without trying to take its send right."""
    with (
        (root / "writer.lock").open("rb") as guard,
        closing(
            sqlite3.connect(
                (root / "gate.db").resolve().as_uri() + "?mode=rw",
                uri=True,
                timeout=0,
                factory=Database,
            )
        ) as db,
        db,
    ):
        db.patience = _LIMIT
        if db.execute("SELECT kind FROM endpoint").fetchone() != ("simulation",):
            # Only the connected writer can see SIGTERM before the next engine tick.
            try:
                reply = requests.enqueue(
                    root.resolve(), uuid4().hex, "transfer", json.dumps({"side": side}), wait=_LIMIT
                )
            except ValueError:
                return False
            receipt = TypeAdapter(dict[str, str | bool]).validate_json(reply)
            if receipt["state"] == "pending":
                raise TimeoutError(side)
            return receipt.get("result") is True
        _ = db.execute("BEGIN IMMEDIATE")
        try:
            flock(guard, LOCK_SH | LOCK_NB)
        except BlockingIOError:
            pass
        else:
            return False
        return bool(
            db.execute(
                """INSERT INTO change SELECT generation FROM grant JOIN accepting USING(generation)
            WHERE side=? AND phase IN ('open','activating') ON CONFLICT DO NOTHING""",
                (side,),
            ).rowcount
        )
