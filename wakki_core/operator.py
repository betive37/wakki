"""The writer consumes local, numbered instructions; Discord text cannot select an operation."""

from __future__ import annotations

import json
import sqlite3
from contextlib import contextmanager
from dataclasses import dataclass
from functools import partial
from http import HTTPStatus
from pathlib import Path
from time import time
from typing import TYPE_CHECKING, Final, Literal

import httpx2
from pydantic import TypeAdapter, ValidationError

from . import notices, requests
from .agenda import Alarm
from .board import snapshot
from .discord import Message, Snowflake
from .domain import (
    Address,
    Assignment,
    CallId,
    DeferredError,
    PartId,
    RefusedError,
    Report,
    Text,
    Value,
    WorkId,
)
from .effects import PausedError
from .remote import Ticket
from .reporting import Handler, Progress
from .transport import DiscordError, Sender
from .work import Policy, Verification

if TYPE_CHECKING:
    from collections.abc import Generator

    from .store import Store
    from .transport import Channels
    from .trial import Trial


class _Folder(Value):
    room: Snowflake
    folder: Text


class _PendingError(Exception):
    """Keep the original request pending until direct evidence is available."""

    def __init__(self, delay: float = 0.25) -> None:
        super().__init__()
        self.delay: float = delay


class _Key(Value):
    key: Text


class _Part(Value):
    part: PartId


class _Call(Value):
    call: CallId


class _Target(_Part):
    work: WorkId


class _Decision(_Part):
    proof: Address
    by: WorkId | Literal["lead"]


class _Proof(_Key):
    proof: Address


class _Inspection(Value):
    work: WorkId
    enabled: bool


class _Profile(Value):
    work: WorkId
    policy: Policy


class _Transfer(Value):
    side: Literal["blue", "green"]


class _Control(Value):
    target: Text
    exit_code: int | None = None


class _Launch(_Call):
    folder: Text
    server: Text
    argv: tuple[Text, ...]


_TEXT: Final = TypeAdapter(list[tuple[str, str]])
_OUTPUT: Final = TypeAdapter(object)
_LAST_RETRY: Final = 2


def _done(number: str, value: object) -> str:
    return _OUTPUT.dump_json({"number": number, "state": "done", "result": value}).decode()


def _resume(db: sqlite3.Connection, hub: Store, call: CallId) -> bool:
    rows = db.execute(
        """SELECT 1 FROM invocation i JOIN dispatch d USING(call_id)
        JOIN request r USING(request_id) WHERE call_id=? AND phase='running'
        AND NOT EXISTS (SELECT 1 FROM stopped s WHERE (s.service,s.space,s.room,s.message)=
            (r.service,r.space,r.room,r.message))
        AND NOT EXISTS (SELECT 1 FROM removed m WHERE (m.service,m.space,m.room)=
            (r.service,r.space,r.room))""",
        (call,),
    ).fetchall()
    if not rows:
        return hub.resume_opening(call)
    if not db.execute(
        "SELECT 1 FROM runnable JOIN invocation USING(request_id) WHERE call_id=?", (call,)
    ).fetchone():
        raise _PendingError
    return hub.resume_failure(call)


def _agenda(hub: Store, action: str, raw: str) -> object:
    if action == "schedule":
        return hub.schedule(Alarm.model_validate_json(raw))
    if action == "cancel":
        return hub.cancel(_Key.model_validate_json(raw).key)
    if action == "obligation":
        return hub.obligation(_Key.model_validate_json(raw).key)
    if action == "fulfill":
        proof = _Proof.model_validate_json(raw)
        return hub.fulfill(proof.key, proof.proof)
    if action == "question":
        return hub.question(_Part.model_validate_json(raw).part)
    if action == "resolve":
        decision = _Decision.model_validate_json(raw)
        if hub.grounds(decision.part, decision.proof) is None:
            raise _PendingError
        return hub.resolve(decision.part, decision.proof, by=decision.by)
    raise ValueError(action)


@dataclass(slots=True)
class Operator:
    """Serve one request stream across reconnects and both sides of a handover."""

    api: Channels
    handler: Handler
    executor: Path | None
    checking: bool
    online: bool = False
    draining: bool = False

    def _change(self, hub: Store, db: sqlite3.Connection, action: str, raw: str) -> object:
        if action == "resume":
            return _resume(db, hub, _Call.model_validate_json(raw).call)
        if action == "shelve":
            target = _Target.model_validate_json(raw)
            return hub.shelve(target.work, target.part)
        if action == "release":
            target = _Target.model_validate_json(raw)
            return hub.release(target.work, target.part)
        if action == "reconcile":
            target = _Target.model_validate_json(raw)
            return hub.recheck(target.work, target.part)
        return _agenda(hub, action, raw)

    def _apply(self, hub: Store, db: sqlite3.Connection, action: str, raw: str) -> object:
        if action == "folder":
            choice = _Folder.model_validate_json(raw)
            return hub.choose_folder(choice.room, Path(choice.folder))
        if action == "progress":
            return hub.progress(Progress.model_validate_json(raw), handler=self.handler)
        if action == "submit":
            return hub.submit(Verification.model_validate_json(raw))
        if action == "inspect":
            item = _Inspection.model_validate_json(raw)
            if item.enabled and not self.checking:
                raise ValueError(action)
            hub.enable_check(item.work, enabled=item.enabled)
            return item.enabled
        if action == "configure":
            profile = _Profile.model_validate_json(raw)
            hub.configure(profile.work, profile.policy)
            return profile.policy
        return self._change(hub, db, action, raw)

    @staticmethod
    def _await_room(hub: Store, raw: str) -> None:
        if not hub.reachable(requests.Edit.model_validate_json(raw).part):
            raise _PendingError

    def _edit(self, gate: Trial, hub: Store, number: str, raw: str) -> None:
        item = requests.Edit.model_validate_json(raw)
        room, message, work = hub.edit_target(item.part)
        control = gate.control
        sender = Sender(self.api, hub.known, before_post=gate.ready)
        hub.effects.guard(lambda: hub.reachable(item.part) and self._editable(control, number))
        row = TypeAdapter(tuple[str | None, int, bool] | None).validate_python(
            control.execute(
                """SELECT baseline,failures,corrected FROM operator_request
               WHERE number=? AND edit_part IS NOT NULL""",
                (number,),
            ).fetchone()
        )
        if row is None:
            return
        baseline, failures, corrected = row
        sent: list[str] = []
        try:
            if baseline is not None:
                self._check_correction(number, corrected=corrected)
                if sender.current(room, message) == baseline:
                    self._complete(control, number)
                    return
            saved = sender.edit(
                room, message, item.content, partial(self._permit, gate, number, sent)
            )
        except DeferredError as exc:
            if exc.limited:
                self._limit(control, item.part, number, exc.seconds, sent=bool(sent))
                return
            counted = bool(sent) or baseline is not None
            self._failed_edit(control, number, failures, delay=exc.seconds, counted=counted)
        except (ConnectionError, httpx2.TransportError, ValidationError):
            counted = bool(sent) or baseline is not None
            self._failed_edit(control, number, failures, delay=2, counted=counted)
        except RefusedError:
            self._complete(control, number, unknown=corrected)
        else:
            with control:
                _ = control.execute("BEGIN IMMEDIATE")
                # A newer goal can arrive during PATCH, even if the old one succeeded.
                if control.execute(
                    "SELECT 1 FROM operator_request WHERE number=? AND edit_part IS NOT NULL",
                    (number,),
                ).fetchone():
                    hub.edited(item.part, message, saved)
                    self._complete(control, number, saved)
            return
        hub.report(
            Report(work=work, event=f"edit:{number}", content=f"{number}: 게시 수정 확인 필요")
        )

    @staticmethod
    def _check_correction(number: str, *, corrected: bool) -> None:
        if corrected:
            raise RefusedError(number)

    @staticmethod
    def _complete(
        db: sqlite3.Connection, number: str, saved: str | None = None, *, unknown: bool = False
    ) -> None:
        # A receipt is immutable even when a later observation corrects the server value.
        db.create_function("request_hash", 1, requests.fingerprint)
        result = (
            _done(number, value=True)
            if saved is not None
            else json.dumps({"number": number, "state": "unknown" if unknown else "rejected"})
        )
        with db:
            _ = db.execute(
                """UPDATE operator_request SET result=coalesce(result,?),
                posted=posted OR ? IS NOT NULL,
                baseline=CASE WHEN result IS NULL AND observe_until>0 THEN ? END,
                payload=CASE WHEN result IS NULL AND observe_until>0 AND ? IS NOT NULL
                   THEN payload ELSE request_hash(payload) END,
                retry=observe_until,failures=0,held=0,
                observe_until=CASE WHEN result IS NULL OR observe_until>?
                    THEN observe_until ELSE 0 END,
                verify_after=CASE WHEN ? THEN verify_after ELSE 0 END
                WHERE number=? AND edit_part IS NOT NULL""",
                (result, saved, saved, saved, time(), unknown, number),
            )
            # Goals displaced or refused on arrival no longer need their text.
            _ = db.execute(
                """UPDATE operator_request SET payload=request_hash(payload) WHERE action='edit'
                   AND edit_part IS NULL AND result IS NOT NULL AND substr(payload,1,1)='{'"""
            )

    @classmethod
    def _failed_edit(
        cls, db: sqlite3.Connection, number: str, failures: int, *, delay: float, counted: bool
    ) -> None:
        # Only a PATCH that went out has an unknown result. A failed read before it just waits.
        # Once the receipt exists, watching for a late write is a bounded courtesy.
        if counted and failures >= _LAST_RETRY:
            cls._complete(db, number, unknown=True)
        else:
            # A failed PATCH can still land. Carry its deadline across the retry's GET.
            with db:
                _ = db.execute(
                    """UPDATE operator_request SET retry=?, failures=failures+?,
                    observe_until=max(observe_until,verify_after),verify_after=0
                    WHERE number=? AND edit_part IS NOT NULL""",
                    (time() + delay, counted, number),
                )

    @staticmethod
    def _limit(
        db: sqlite3.Connection, part: PartId, number: str, seconds: float, *, sent: bool
    ) -> None:
        # A 429 proves only that the request it answered had no effect.
        with db:
            _ = db.execute(
                """UPDATE operator_request SET limited=max(limited,?1),
                 verify_after=CASE WHEN number=?2 AND ?3 THEN 0 ELSE verify_after END,
                 corrected=CASE WHEN number=?2 AND ?3 THEN 0 ELSE corrected END
                 WHERE edit_part=?4""",
                (time() + seconds, number, sent, part),
            )

    @staticmethod
    def _editable(control: sqlite3.Connection, number: str) -> bool:
        return (
            control.execute(
                """SELECT 1 FROM operator_request WHERE number=? AND NOT held
              AND edit_part IS NOT NULL AND limited<=?
               AND (result IS NULL OR baseline IS NOT NULL)""",
                (number, time()),
            ).fetchone()
            is not None
        )

    @staticmethod
    def _permit(gate: Trial, number: str, sent: list[str]) -> None:
        gate.ready()
        with gate.control as db:
            if not db.execute(
                """UPDATE operator_request SET issued=1,corrected=baseline IS NOT NULL,
                   observe_until=max(verify_after,observe_until),verify_after=?
                   WHERE number=? AND edit_part IS NOT NULL AND NOT held AND limited<=?
                   AND (result IS NULL OR (baseline IS NOT NULL AND NOT corrected))""",
                (time() + requests.EDIT_WINDOW, number, time()),
            ).rowcount:
                raise _PendingError
        sent.append(number)

    def _status(self, gate: Trial, hub: Store) -> object:
        side, path, phase = gate.current()
        return {
            "side": side,
            "phase": phase,
            "online": self.online,
            "draining": self.draining,
            "cards": json.loads(snapshot(path)),
            "clicks": list(hub.clicks()),
            **hub.references(),
        }

    @staticmethod
    def _reserve(hub: Store, ticket: Ticket) -> None:
        if not hub.effects.admit() or not all(hub.standing(ticket.call)) or not hub.reserve(ticket):
            raise _PendingError

    def _remote(self, gate: Trial, hub: Store, number: str, raw: str) -> int | None:
        ticket = self._ticket(number, raw)
        if not self.executor:
            raise ValueError(number)
        if not hub.reserved(ticket):
            alive, checked = hub.standing(ticket.call)
            if not alive:
                raise RefusedError(number)
            if not checked:
                raise _PendingError
            self._confirm(hub, (hub.origin(ticket.call),))
            try:
                ticket.launch(gate.root, self.executor, partial(self._reserve, hub, ticket))
            except OSError:
                hub.missing_remote(number)
            with gate.control as db:
                _ = db.execute(
                    "UPDATE operator_request SET issued=1 WHERE number=? AND NOT issued",
                    (number,),
                )
        if (code := hub.remote_exit(ticket)) is not None:
            return code
        proof = ticket.observe(gate.root)
        if proof == "running":
            raise _PendingError
        if proof is None:
            hub.missing_remote(number)
            with gate.control as db:
                _ = db.execute("UPDATE operator_request SET held=1 WHERE number=?", (number,))
            raise _PendingError
        if proof.exit_code is None:
            hub.failed_remote(ticket)
            return None
        hub.finish_remote(ticket, proof.exit_code)
        return proof.exit_code

    @staticmethod
    def _ticket(number: str, raw: str) -> Ticket:
        item = _Launch.model_validate_json(raw)
        folder = Path(item.folder)
        if not item.argv or not folder.is_absolute():
            raise ValueError(number)
        return Ticket(number, item.call, folder, item.server, item.argv)

    def _control(self, gate: Trial, hub: Store, action: str, raw: str) -> bool:
        order = _Control.model_validate_json(raw)
        with gate.control as db:
            rows = db.execute(
                """SELECT action,payload FROM operator_request WHERE number=?
                   AND action IN ('remote','edit') AND result IS NULL
                   AND (action='edit' OR issued)
                   AND (NOT held OR ?!='reconcile' OR ? IS NOT NULL)""",
                (order.target, action, order.exit_code),
            ).fetchall()
            if not rows:
                return False
            [(kind, payload)] = _TEXT.validate_python(rows)
            if order.exit_code is not None:
                if kind != "remote" or action != "reconcile":
                    raise ValueError(order.target)
                ticket = self._ticket(order.target, payload)
                if ticket.observe(gate.root) is not None or not hub.reserved(ticket):
                    return False
                hub.finish_remote(ticket, order.exit_code)
            hold = action == "shelve"
            return bool(
                db.execute(
                    """UPDATE operator_request SET held=?,retry=limited
                       WHERE number=? AND result IS NULL
                       AND (action!='edit' OR ?='reconcile' OR held!=?)""",
                    (hold, order.target, action, hold),
                ).rowcount
            )

    def _run(self, gate: Trial, hub: Store, request: tuple[str, str, str, str]) -> str:
        number, action, raw, generation = request
        if action == "transfer":
            side = _Transfer.model_validate_json(raw).side
            if gate.stopping:
                return _done(number, value=False)
            saved = gate.control.execute(
                """INSERT INTO change SELECT generation FROM grant
                JOIN accepting USING(generation) WHERE side=? AND generation=?
                AND phase IN ('open','activating') ON CONFLICT DO NOTHING""",
                (side, generation),
            )
            if saved.rowcount:
                _ = gate.control.execute(
                    "UPDATE operator_request SET issued=1 WHERE number=?", (number,)
                )
            return _done(number, bool(saved.rowcount))
        if action == "status":
            return _done(number, self._status(gate, hub))
        if action == "alerts":
            mail = gate.control.execute("SELECT number,body FROM mailbox ORDER BY rowid").fetchall()
            return _done(
                number,
                {
                    "notices": gate.alerts(),
                    "mail": _TEXT.validate_python(mail),
                    "reports": list(hub.inbox()),
                    "warnings": list(hub.warnings()),
                },
            )
        if action == "decisions":
            return _done(number, list(hub.decisions()))
        return self._request(gate, hub, number, action, raw)

    def _confirm(self, hub: Store, originals: tuple[Address, ...] | None) -> None:
        # A gap can hide a deletion, so read the exact originals before acting on them.
        if originals is None:
            raise _PendingError
        epoch = hub.effects.epoch
        for key in originals:
            try:
                raw = self.api.get(f"channels/{key.room}/messages/{key.message}")
                found = Message.model_validate_json(raw)
                if (found.id, found.channel_id) != (key.message, key.room):
                    raise _PendingError(2)
            except ValidationError:
                raise _PendingError(2) from None
            except DiscordError as exc:
                if exc.status != HTTPStatus.NOT_FOUND:
                    denied = exc.status in (HTTPStatus.UNAUTHORIZED, HTTPStatus.FORBIDDEN)
                    raise _PendingError(30 if denied else 2) from None
                hub.stop(key)
            if epoch != hub.effects.epoch:
                # A reply from before a gap says nothing about a deletion inside it.
                raise _PendingError

    def _request(self, gate: Trial, hub: Store, number: str, action: str, raw: str) -> str:
        if action in ("reconcile", "shelve", "release") and "target" in json.loads(raw):
            return _done(number, self._control(gate, hub, action, raw))
        if action == "remote":
            return _done(number, self._remote(gate, hub, number, raw))
        if action == "resolve":
            order = _Decision.model_validate_json(raw)
            self._confirm(hub, hub.grounds(order.part, order.proof))

        def apply(db: sqlite3.Connection) -> str:
            if action == "notice":
                return _done(number, notices.accept(db, number, raw))
            return _done(number, self._apply(hub, db, action, raw))

        return hub.apply_once(number, action + ":" + raw, apply)

    @contextmanager
    def retiring(self, gate: Trial, hub: Store, key: Assignment) -> Generator[None]:
        """Keep accepted progress and the next batch on the correct side of retirement."""
        with gate.control as db:
            _ = db.execute("BEGIN IMMEDIATE")
            rows = db.execute(
                """SELECT number,action,payload,generation FROM operator_request
                   WHERE result IS NULL AND (
                       (action='progress' AND payload->>'$.call'=?)
                       OR (action='notice' AND payload->>'$.target'=?))
                   ORDER BY rowid""",
                (key.call, key.work),
            ).fetchall()
            for request in TypeAdapter(list[tuple[str, str, str, str]]).validate_python(rows):
                self._process(gate, hub, request)
            yield

    def consume(self, gate: Trial, hub: Store) -> None:
        """Run only on the active writer; snapshot reads do not open a second writer."""
        for request in requests.pending(gate.control, hub.effects.waiting("command:")):
            if hub.effects.closing and request[1] == "edit":
                # Its HTTP can no longer start here. The next writer resumes it.
                continue
            _ = hub.effects.submit(
                f"command:{request[0]}", partial(self._process, gate, hub, request)
            )

    def _process(self, gate: Trial, hub: Store, request: tuple[str, str, str, str]) -> None:
        db = gate.control
        number = request[0]
        delay = 0.25
        limited = False
        try:
            if request[1] == "edit":
                self._await_room(hub, request[2])
                self._edit(gate, hub, number, request[2])
                return
            result = self._run(gate, hub, request)
        except (RefusedError, LookupError, ValueError, sqlite3.IntegrityError, FileExistsError):
            result = json.dumps({"number": number, "state": "rejected"})
        except DeferredError as exc:
            result = None
            delay = max(1, exc.seconds)
            limited = exc.limited
        except _PendingError as exc:
            result = None
            delay = max(delay, exc.delay)
        except PausedError:
            result = None
        except (ConnectionError, httpx2.TransportError):
            result = None
            delay = 2
        requests.finish(db, number, result, delay=delay, limited=limited)
