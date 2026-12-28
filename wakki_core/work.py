"""Durable hand-off and settlement. Only direct runner evidence can unlock an answer."""

import sqlite3
import tomllib
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import Annotated, Final, Literal
from uuid import UUID

from pydantic import BaseModel, Field, TypeAdapter, ValidationError

from .domain import Answer, Assignment, CallId, Report, RequestId, SessionId, Text, Value, WorkId
from .state import State

Model = Annotated[str, Field(pattern=r"^[\w.-]+/[\w.-]+:[\w-]+$")]
_STR: Final = TypeAdapter(list[tuple[str]])


class ProfileError(ValueError):
    """Keep retryable profile failures distinct without inspecting their messages."""

    def __init__(self, message: str, *, code: str) -> None:
        """Expose a stable event code alongside the operator-facing reason."""
        super().__init__(message)
        self.code: Final = code


class _Header(BaseModel):
    type: str
    id: str | None = None


def same_session(path: Path, session: SessionId) -> bool:
    """A title can precede the session header. Never use the filename as evidence."""
    try:
        with path.open("rb") as stream:
            for line in stream:
                header = _Header.model_validate_json(line, strict=True)
                if header.type == "session":
                    return header.id == str(UUID(session))
                if header.type != "title":
                    return False
    except (OSError, ValidationError):
        return False
    return False


def exited(pid: int) -> bool:
    """Absence proves exit only on a readable procfs; ambiguity must not launch a duplicate."""
    proc = Path("/proc")
    try:
        _ = (proc / "self" / "stat").stat()
    except OSError:
        return False
    try:
        _ = (proc / str(pid)).stat()
    except FileNotFoundError:
        return True
    except OSError:
        return False
    return False


class Policy(Value):
    """One ordered allowlist; a single entry means no fallback."""

    models: Annotated[tuple[Model, ...], Field(min_length=1)]

    @classmethod
    def load(cls, name: str, file: Path | None = None) -> "Policy":
        """Categories are configuration keys, never inferred from a work description."""
        with (file or Path(__file__).with_name("profiles.toml")).open("rb") as stream:
            return cls.model_validate(tomllib.load(stream)[name], strict=False)


@dataclass(frozen=True, slots=True)
class RoomProfile:
    """Operator-owned limits, independent of a task's narrower selection."""

    name: str
    policy: Policy
    overlay: Path | None


class Availability(Value):
    """A provider observation; elapsed wall time is not proof of restored capacity."""

    model: Model
    sampled: int
    available: bool


class Result(Value):
    """One process, one prompt ticket, one terminal observation."""

    identity: Assignment
    file: Text
    status: Literal["completed", "quota", "error", "aborted"]
    models: tuple[Text, ...]
    parts: tuple[Text, ...] = ()
    response: str | None = None
    capacity: Availability | None = None
    settled: bool = True
    rate_limited: bool = False

    @property
    def confirmed(self) -> bool:
        """A settled response from only the assigned model, even if the text is empty."""
        return (
            self.status == "completed"
            and self.settled
            and bool(self.response)
            and set(self.models) == {self.identity.model}
        )

    def answer(self) -> Answer | None:
        """Reject a substituted model even if the final turn later switched back."""
        if self.confirmed and self.parts:
            return Answer(identity=self.identity, parts=self.parts)
        return None


class Verification(Value):
    """A check submitted against a single completed attempt, not its successor."""

    call: CallId
    check_id: Text
    exit_code: int
    evidence: Text


class Work(State):
    """Use the ledger's writer, not a parallel status cache."""

    profiles: dict[str, RoomProfile] | None = None

    def __init__(self, db: sqlite3.Connection) -> None:
        """Filter each task's ordered policy by the current connection's channel limits."""
        super().__init__(db)
        _ = db.execute("CREATE TEMP TABLE limits(channel TEXT PRIMARY KEY, policy TEXT NOT NULL)")
        _ = db.execute(
            """CREATE TEMP VIEW allowed_models AS
               SELECT w.work_id,m.key,m.value FROM work w JOIN policy USING(work_id)
               LEFT JOIN limits l ON l.channel=coalesce(w.parent,w.room),
               json_each(config,'$.models') m
               WHERE l.channel IS NULL OR m.value IN (
                   SELECT value FROM json_each(l.policy,'$.models'))"""
        )

    def bind_profiles(self, profiles: dict[str, RoomProfile]) -> None:
        """Reconcile existing work before any unsent invocation can open."""
        self.profiles = profiles
        with self._write() as db:
            _ = db.execute("DELETE FROM limits")
            _ = db.executemany(
                "INSERT INTO limits VALUES (?,?)",
                [(room, p.policy.model_dump_json()) for room, p in profiles.items()],
            )
            if profiles:
                self._reconcile_profiles()

    def _reconcile_profiles(self) -> None:
        _ = self._db.execute(
            """INSERT OR IGNORE INTO warning
               SELECT 'profile:'||work_id||':'||config||':'||l.policy,
                      room||': Channel profile excludes selected models; check task '||work_id
               FROM work w JOIN policy USING(work_id)
               JOIN limits l ON l.channel=coalesce(parent,room)
               WHERE EXISTS (SELECT value FROM json_each(config,'$.models')
                   EXCEPT SELECT value FROM allowed_models a WHERE a.work_id=w.work_id)"""
        )
        _ = self._db.execute(
            """UPDATE invocation SET phase='replaced' WHERE phase='running'
               AND NOT EXISTS (SELECT 1 FROM dispatch d WHERE d.call_id=invocation.call_id)
               AND EXISTS (SELECT 1 FROM work w JOIN limits l ON l.channel=coalesce(parent,room)
                   WHERE w.session_id=invocation.session_id AND invocation.model NOT IN (
                       SELECT value FROM allowed_models a WHERE a.work_id=w.work_id))"""
        )

    def learn_parent(self, room: str, parent: str) -> None:
        """Pre-directory ledgers have no parent until Discord confirms the thread."""
        with self._write() as db:
            changed = db.execute(
                "UPDATE work SET parent=? WHERE room=? AND parent IS NULL", (parent, room)
            ).rowcount
            if changed and self.profiles and parent in self.profiles:
                self._reconcile_profiles()

    def _profile(self, work: WorkId) -> RoomProfile | None:
        if not self.profiles:
            return None
        [(room,)] = _STR.validate_python(
            self._db.execute(
                "SELECT coalesce(parent,room) FROM work WHERE work_id=?", (work,)
            ).fetchall()
        )
        return self.profiles.get(room)

    def runner_options(self, key: Assignment) -> list[str]:
        """Validate a reservation again after a restart, before spawning any child."""
        profile = self._profile(key.work)
        if profile is None:
            return []
        if key.model not in profile.policy.models:
            reason = "Reserved model no longer allowed in this channel"
            raise ProfileError(reason, code="model-disallowed")
        path = profile.overlay
        if path is None:
            return []
        try:
            if path.is_file():
                with path.open("rb"):
                    return ["--config", str(path)]
        except OSError as exc:
            reason = "Profile configuration unreadable"
            raise ProfileError(reason, code="profile-unreadable") from exc
        reason = "Profile configuration unavailable"
        raise ProfileError(reason, code="profile-unavailable")

    def work_for(self, request: RequestId) -> WorkId:
        """Resolve a request through its original session."""
        rows = self._db.execute(
            "SELECT work_id FROM work JOIN request USING(session_id) WHERE request_id=?",
            (request,),
        ).fetchall()
        if not rows:
            raise LookupError(request)
        return WorkId(_STR.validate_python(rows)[0][0])

    def managed(self, work: WorkId) -> bool:
        """Configured jobs must pass through runner settlement."""
        return bool(
            self._db.execute(
                "SELECT 1 FROM policy WHERE work_id=? AND config->>'$.manual' IS NULL", (work,)
            ).fetchall()
        )

    def configure(self, work: WorkId, policy: Policy) -> None:
        """Select models for future claims without replacing a live process."""
        profile = self._profile(work)
        if profile and not set(policy.models) <= set(profile.policy.models):
            raise ValueError(work)
        with self._write() as db:
            _ = db.execute(
                """INSERT INTO policy VALUES (?,json_patch(?,json_object('profile',?)))
                   ON CONFLICT(work_id)
                   DO UPDATE SET config=excluded.config""",
                (work, policy.model_dump_json(), profile.name if profile else None),
            )

    def _capacity(self, sample: Availability) -> bool:
        change = self._db.execute(
            """INSERT INTO capacity VALUES (?,?,?) ON CONFLICT(model) DO UPDATE SET
               sampled=excluded.sampled,available=excluded.available
               WHERE capacity.sampled<excluded.sampled""",
            (sample.model, sample.sampled, sample.available),
        )
        return bool(change.rowcount)

    def observe(self, sample: Availability) -> None:
        """Later direct evidence supersedes previous quota data."""
        with self._write():
            _ = self._capacity(sample)

    def unavailable(self) -> Iterator[str]:
        """Only these models require a fresh usage query."""
        rows = self._db.execute("SELECT model FROM capacity WHERE available=0").fetchall()
        for (model,) in _STR.validate_python(rows):
            yield model

    def _select(self, fixed: str | None, target: RequestId | None) -> tuple[str, str] | None:
        if fixed is not None:
            rows = self._db.execute(
                """SELECT request_id FROM pending JOIN work USING(session_id)
                   JOIN policy USING(work_id) WHERE config->>'$.manual'=1
                   ORDER BY message IS NULL,length(message),message,ordinal LIMIT 1"""
            ).fetchall()
            return (_STR.validate_python(rows)[0][0], fixed) if rows else None
        rows = self._db.execute(
            """SELECT request_id,m.value FROM pending JOIN work USING(session_id)
               JOIN allowed_models m USING(work_id)
               WHERE (? IS NULL OR request_id=?) AND NOT EXISTS (
               SELECT 1 FROM capacity c WHERE c.model=m.value AND c.available=0)
               ORDER BY message IS NULL,
               EXISTS (SELECT 1 FROM invocation i WHERE i.request_id=pending.request_id)
               DESC,length(message),message,ordinal,
               coalesce((SELECT CASE WHEN o.status='quota' THEN -1 ELSE 1 END
                         FROM continuation c JOIN invocation i ON i.call_id=c.previous
                         LEFT JOIN outcome o ON o.call_id=c.previous
                         WHERE c.request_id=pending.request_id AND i.model=m.value),0) DESC,
               m.key LIMIT 1""",
            (target, target),
        ).fetchall()
        return TypeAdapter(list[tuple[str, str]]).validate_python(rows)[0] if rows else None

    def bound(self, session: SessionId) -> Path | None:
        """No newest-file or session-prefix fallback."""
        rows = self._db.execute(
            "SELECT file FROM binding WHERE session_id=?", (session,)
        ).fetchall()
        return Path(_STR.validate_python(rows)[0][0]) if rows else None

    def issued(self, call: CallId) -> int | None:
        """Return the exact process which was given this ticket."""
        rows = self._db.execute("SELECT pid FROM dispatch WHERE call_id=?", (call,)).fetchall()
        return TypeAdapter(list[tuple[int]]).validate_python(rows)[0][0] if rows else None

    def outstanding(self) -> Iterator[CallId]:
        """Include calls whose current owner predates this process or is being stopped."""
        rows = self._db.execute(
            """SELECT call_id FROM dispatch JOIN invocation USING(call_id)
               LEFT JOIN outcome USING(call_id) WHERE phase='running' AND receipt IS NULL"""
        ).fetchall()
        for (call,) in _STR.validate_python(rows):
            yield CallId(call)

    def issue(self, identity: Assignment, file: Path, pid: int) -> bool:
        """Commit the session and command before the first byte of the prompt."""
        with self._write() as db:
            matches = db.execute(
                """SELECT 1 FROM invocation JOIN executable USING(request_id,session_id)
                   JOIN work USING(session_id)
                   WHERE (call_id,session_id,work_id,request_id,model)=(?,?,?,?,?)
                   AND model IN (SELECT value FROM allowed_models a WHERE a.work_id=work.work_id)
                   AND phase='running' """,
                (identity.call, identity.session, identity.work, identity.request, identity.model),
            ).fetchall()
            if not matches or self.issued(identity.call) is not None:
                return False
            path = str(file.resolve())
            _ = db.execute(
                "INSERT INTO binding VALUES (?,?) ON CONFLICT(session_id) DO NOTHING",
                (identity.session, path),
            )
            _ = db.execute(
                "INSERT INTO dispatch VALUES (?,?,?,?,?)",
                (identity.call, identity.session, path, pid, self.continuation(identity.request)),
            )
            return True

    def release_unsent(self, call: CallId) -> None:
        """Release a reservation blocked by history repair or a changed policy before issue."""
        with self._write() as db:
            _ = db.execute(
                """UPDATE invocation SET phase='replaced' WHERE call_id=? AND phase='running'
                   AND NOT EXISTS (SELECT 1 FROM dispatch WHERE call_id=?)""",
                (call, call),
            )

    def continuation(self, request: RequestId) -> CallId | None:
        """Return the interrupted call or the confirmed quota boundary, if any."""
        rows = self._db.execute(
            "SELECT previous FROM continuation WHERE request_id=?",
            (request,),
        ).fetchall()
        return CallId(_STR.validate_python(rows)[0][0]) if rows else None

    def plan_stop(self, call: CallId) -> None:
        """Bind planned interruption to this invocation, never to a whole conversation."""
        with self._write() as db:
            _ = db.execute(
                """INSERT INTO planned_stop SELECT call_id FROM dispatch
                   WHERE call_id=? ON CONFLICT DO NOTHING""",
                (call,),
            )

    def planned(self, call: CallId) -> bool:
        """Only the explicit stop record permits resuming a non-settled observation."""
        return (
            self._db.execute("SELECT 1 FROM planned_stop WHERE call_id=?", (call,)).fetchone()
            is not None
        )

    def interrupted(self, identity: Assignment) -> bool:
        """After proven process exit and file verification, retire at most one lost call."""
        pid = self.issued(identity.call)
        observed = self.captured(identity.call)
        if not pid or not exited(pid):
            return False
        if observed and (observed.settled or not self.planned(identity.call)):
            return False
        with self._write() as db:
            inserted = db.execute(
                """INSERT INTO continuation SELECT request_id,call_id,
                   call_id NOT IN (SELECT call_id FROM planned_stop) FROM invocation
                   JOIN dispatch USING(call_id,session_id)
                   JOIN runnable USING(request_id,session_id)
                   JOIN work USING(session_id) WHERE phase='running' AND
                   (call_id,session_id,work_id,request_id,model)=(?,?,?,?,?)
                   AND NOT EXISTS (SELECT 1 FROM outcome WHERE call_id=?)
                   ON CONFLICT(request_id) DO UPDATE SET previous=excluded.previous,
                       resumed=max(continuation.resumed,excluded.resumed)
                   WHERE continuation.resumed=0 OR excluded.resumed=0""",
                (
                    identity.call,
                    identity.session,
                    identity.work,
                    identity.request,
                    identity.model,
                    identity.call,
                ),
            )
            if not inserted.rowcount:
                return False
            _ = db.execute(
                "UPDATE invocation SET phase='replaced' WHERE call_id=?", (identity.call,)
            )
            return True

    def result(self, call: CallId) -> Result | None:
        """A saved receipt can be settled after restart without a second model call."""
        rows = self._db.execute("SELECT receipt FROM outcome WHERE call_id=?", (call,)).fetchall()
        return Result.model_validate_json(_STR.validate_python(rows)[0][0]) if rows else None

    def _approved(self, answer: Answer) -> bool:
        result = self.result(answer.identity.call)
        return result is not None and result.answer() == answer

    def capture(self, result: Result) -> None:
        """Keep the terminal event across a crash before quiescence or child exit."""
        with self._write() as db:
            _ = db.execute(
                """INSERT INTO observation(call_id,receipt) VALUES (?,?)
                   ON CONFLICT(call_id) DO UPDATE SET receipt=excluded.receipt
                   WHERE observation.settled=0 AND excluded.settled=1""",
                (result.identity.call, result.model_dump_json()),
            )

    def captured(self, call: CallId) -> Result | None:
        """Only settlement can advance an observed terminal event."""
        rows = self._db.execute(
            "SELECT receipt FROM observation WHERE call_id=?", (call,)
        ).fetchall()
        return Result.model_validate_json(_STR.validate_python(rows)[0][0]) if rows else None

    def _interrupted_exit(self, call: CallId) -> bool:
        rows = self._db.execute(
            """SELECT i.session_id,d.file,d.pid FROM runner_alert JOIN dispatch d USING(call_id)
            JOIN invocation i USING(call_id) WHERE call_id=?""",
            (call,),
        ).fetchall()
        if not rows:
            return False
        [(session, path, pid)] = TypeAdapter(list[tuple[str, str, int]]).validate_python(rows)
        return exited(pid) and same_session(Path(path), SessionId(session))

    def resume_failure(self, call: CallId) -> bool:
        """A lead explicitly continues a failure after confirmed process exit."""
        with self._write() as db:
            result = self.result(call)
            if result and (result.answer() or not result.settled):
                return False
            if not result and not self._interrupted_exit(call):
                return False
            changed = db.execute(
                """UPDATE invocation SET phase='replaced' WHERE call_id=? AND phase='running'
                   AND request_id IN (SELECT request_id FROM runnable)""",
                (call,),
            )
            if not changed.rowcount:
                return False
            _ = db.execute(
                """INSERT INTO continuation SELECT request_id,call_id,1 FROM invocation
                   WHERE call_id=? ON CONFLICT(request_id)
                   DO UPDATE SET previous=excluded.previous""",
                (call,),
            )
            _ = db.execute("DELETE FROM runner_alert WHERE call_id=?", (call,))
            return True

    def _finish_empty(self, result: Result) -> None:
        # Recovery may find an older, confirmed outcome with no public parts.
        if result.confirmed and not result.parts:
            _ = self._db.execute(
                "UPDATE invocation SET phase='answered' WHERE call_id=? AND phase='running'",
                (result.identity.call,),
            )

    def record(self, result: Result) -> bool:
        """Persist terminal evidence, even when a provider substituted the wrong model."""
        key = result.identity
        with self._write() as db:
            previous = self.result(key.call)
            if previous:
                if previous != result:
                    return False
                self._finish_empty(previous)
                return True
            pid = self.issued(key.call)
            if not pid or not exited(pid) or not result.settled:
                return False
            stored = db.execute(
                """INSERT INTO outcome(call_id,receipt) SELECT call_id,? FROM invocation
                   JOIN dispatch USING(call_id,session_id) JOIN work USING(session_id)
                   WHERE phase='running' AND (call_id,session_id,work_id,request_id,model,file)
                   =(?,?,?,?,?,?) AND NOT EXISTS (SELECT 1 FROM stopped JOIN request
                   USING(service,space,room,message) WHERE request_id=invocation.request_id)""",
                (
                    result.model_dump_json(),
                    key.call,
                    key.session,
                    key.work,
                    key.request,
                    key.model,
                    result.file,
                ),
            )
            if not stored.rowcount:
                return False
            sample = result.capacity
            if (
                result.status == "quota"
                and sample
                and not sample.available
                and sample.model == key.model
                and not set(result.models) - {key.model}
                and (self._capacity(sample) or key.model in self.unavailable())
            ):
                _ = db.execute(
                    """INSERT INTO continuation VALUES (?,?,0) ON CONFLICT(request_id)
                       DO UPDATE SET previous=excluded.previous""",
                    (key.request, key.call),
                )
                _ = db.execute(
                    "UPDATE invocation SET phase='replaced' WHERE call_id=?", (key.call,)
                )
            if result.answer() is None:
                self._finish_empty(result)
                if (
                    result.confirmed
                    and db.execute(
                        "SELECT 1 FROM request WHERE request_id=? AND message IS NULL",
                        (key.request,),
                    ).fetchone()
                ):
                    return True
                reason = "Empty reply; nothing posted" if result.confirmed else result.status
                self._record(
                    db,
                    Report(
                        work=key.work,
                        event=f"runner:{key.call}",
                        content=f"{key.model}: {reason}, actual models: {result.models}",
                    ),
                )
            return True

    def submit(self, verification: Verification) -> bool:
        """A failed check reports evidence privately; it cannot veto the owner's reply."""
        with self._write() as db:
            result = self.result(verification.call)
            if not result or not result.answer():
                return False
            saved = db.execute(
                """INSERT INTO verification VALUES (?,?,?) ON CONFLICT(call_id,check_id)
                   DO UPDATE SET result=excluded.result
                   WHERE verification.result=excluded.result""",
                (verification.call, verification.check_id, verification.model_dump_json()),
            )
            if saved.rowcount and verification.exit_code:
                self._record(
                    db,
                    Report(
                        work=result.identity.work,
                        event=f"check:{verification.call}:{verification.check_id}",
                        content=verification.evidence,
                    ),
                )
            return bool(saved.rowcount)
