"""Single writer for all persistent changes, including the public send boundary."""

import json
import os
import sqlite3
from collections.abc import Generator, Iterator
from contextlib import closing, contextmanager
from fcntl import LOCK_EX, LOCK_NB, flock
from functools import cached_property, partial
from pathlib import Path
from time import time
from typing import Final, Literal
from uuid import uuid4

from pydantic import TypeAdapter
from typing_extensions import override

from . import notices, reporting
from .agenda import Agenda, Alarm
from .database import Database
from .discord import Snowflake
from .domain import (
    Answer,
    Assignment,
    Batch,
    CallId,
    DeferredError,
    Job,
    Letter,
    Occurrence,
    PartId,
    Post,
    ReadDeferredError,
    Receipt,
    RefusedError,
    Report,
    RequestId,
    Selection,
    SessionId,
    Sink,
    Upload,
    WorkId,
)
from .inspection import Check, Inspector
from .state import Scan
from .work import Policy

_VERSION: Final = 29
_FOLDER_VERSION: Final = 14
_WORKSPACE_VERSION: Final = 15
_INPUT_VERSION: Final = 16
_PINNED_VERSION: Final = 18
_NOTICES: Final = {
    "default": "Default folder unavailable. Restore it or send !folder /absolute/path.",
    "reserved": "Reserved folder unavailable. Restore it or select another folder locally.",
    "choice": "Folder missing or inaccessible. Edit the first line to !folder /absolute/path.",
    "outside": "Folder outside allowed roots. Use !folder /absolute/path with an allowed folder.",
    "restricted": "Assigned folder outside allowed roots. Update folder_roots and restart.",
    "assigned": "A local folder was selected. Remove the !folder line or correct its path.",
    "missing": "Assigned folder unavailable. Restore it to resume this task.",
    "confirmed": "Folder set for this thread.",
}
_HELD: Final = TypeAdapter(list[tuple[str, str, str]])
_CORRECTIONS: Final = TypeAdapter(dict[str, str])
_FILES: Final = TypeAdapter(tuple[Upload, ...])
_EXPIRY: Final = 5
_STRINGS: Final = TypeAdapter(list[tuple[str]])
_JOB: Final = TypeAdapter(tuple[str, str, str, str, str, str])
_INPUT: Final = TypeAdapter(Letter | Occurrence | Selection | Batch)
_TASK: Final = TypeAdapter(Letter | Occurrence | Selection)
_POSTS: Final = TypeAdapter(list[tuple[str, str, int, str, int, str, str, str, int]])


class IncompatibleDatabaseError(RuntimeError):
    """The ledger must not guess how to write a different schema."""


class ConflictingReceiptError(RuntimeError):
    """A messenger returned evidence for a different destination or payload."""


def _id() -> str:
    return uuid4().hex


class OutsideRootsError(ValueError):
    """A directory exists but the configured roots do not cover it."""


class InvalidFolderError(ValueError):
    """A folder needs attention but the ledger can still be opened."""


class MissingLaunchDirectoryError(InvalidFolderError):
    """Only a running service can keep using the saved workspace."""


def checked_directory(path: Path, roots: tuple[Path, ...]) -> Path:
    """Check the real target, including the final component of a symlink."""
    if not path.is_absolute():
        raise ValueError
    try:
        actual = path.resolve(strict=True)
    except (OSError, RuntimeError) as exc:
        reason = "Working directory unavailable"
        raise ValueError(reason) from exc
    if not any(actual.is_relative_to(root) for root in roots):
        reason = "Working directory not allowed: outside allowed roots"
        raise OutsideRootsError(reason)
    if not os.access(actual, os.X_OK) or not actual.is_dir():
        reason = "Working directory missing or inaccessible"
        raise ValueError(reason)
    return actual


def _directive(letter: Letter) -> tuple[Path | None, Letter]:
    line, _, body = letter.content.partition("\n")
    command, _, argument = line.partition(" ")
    if command != "!folder":
        return None, letter
    return Path(argument.strip()), letter.model_copy(update={"content": body})


def _stop_command(letter: Letter) -> bool:
    text = letter.content.strip().lower()
    return not letter.attachments and (
        text in ("!stop", "!멈춰") or text.rstrip(".!") in ("stop", "멈춰")
    )


def _body(letter: Letter) -> str | None:
    return letter.model_dump_json() if letter.content.strip() or letter.attachments else None


def _bound_input(raw: str) -> str | None:
    return _body(_directive(Letter.model_validate_json(raw))[1])


def select_folder(
    owners: dict[str, Path | None],
    local: tuple[Path | None, set[str]] | None,
    default: Path | None,
) -> tuple[str | None, Path] | None:
    """Choose among ordered directives. A present but unusable path is not an omission."""
    first = next(((key, path) for key, path in owners.items() if path is not None), None)
    if first:
        return first if local is None or first[1] == local[0] else None
    if local is not None:
        folder, corrected = local
        return (None, folder) if folder is not None and owners.keys() <= corrected else None
    return (None, default) if not owners and default is not None else None


def _pinned(db: sqlite3.Connection, version: int, directory: Path) -> bool:
    """Mirror the v16 and v18 bindings before upgrading an older ledger."""
    if version >= _PINNED_VERSION:
        return db.execute("SELECT 1 FROM workspace WHERE pinned").fetchone() is not None
    if version < _FOLDER_VERSION:
        return False
    if db.execute(
        """SELECT 1 WHERE EXISTS (SELECT 1 FROM work WHERE folder<>?)
           OR EXISTS (SELECT 1 FROM folder_choice)""",
        (str(directory),),
    ).fetchone():
        return True
    if version >= _INPUT_VERSION:
        return (
            db.execute("SELECT 1 FROM folder_input UNION ALL SELECT 1 FROM folder_hold").fetchone()
            is not None
        )
    if version == _WORKSPACE_VERSION:
        if db.execute(
            """SELECT 1 FROM folder_hold JOIN request USING(request_id)
               JOIN work USING(session_id) WHERE folder IS NULL"""
        ).fetchone():
            return True
        # v16 discards a rejected directive in an already bound room.
        rows = db.execute(
            """SELECT letter FROM request r JOIN work USING(session_id)
               LEFT JOIN folder_hold h USING(request_id)
               WHERE folder IS NOT NULL AND (h.request_id IS NULL
                   OR h.notice IN ('confirmed','missing')
                   OR EXISTS (SELECT 1 FROM invocation i JOIN dispatch USING(call_id)
                              WHERE i.request_id=r.request_id))"""
        )
    else:
        rows = db.execute(
            "SELECT letter FROM request JOIN work USING(session_id) WHERE folder IS NOT NULL"
        )
    return any(
        _directive(Letter.model_validate_json(raw))[0] is not None
        for (raw,) in _STRINGS.validate_python(rows)
    )


def _ledger_version(db: sqlite3.Connection) -> int:
    (version,) = TypeAdapter(tuple[int]).validate_python(
        db.execute("PRAGMA user_version").fetchone(), strict=True
    )
    if version not in range(_VERSION + 1):
        reason = f"Unsupported ledger version {version} (supported: 0 to {_VERSION})"
        raise IncompatibleDatabaseError(reason)
    return version


def saved_folders(
    db: sqlite3.Connection, *, configured: bool
) -> tuple[Path, list[tuple[str, Path]]]:
    """Predict the writer's initial bindings without upgrading this read-only snapshot."""
    version = _ledger_version(db)
    if version >= _WORKSPACE_VERSION:
        (directory,) = TypeAdapter(tuple[str]).validate_python(
            db.execute("SELECT directory FROM workspace").fetchone()
        )
        cwd = Path(directory)
    else:
        cwd = Path.cwd()
    if not configured and not _pinned(db, version, cwd):
        try:
            return Path.cwd() if version >= _WORKSPACE_VERSION else cwd, []
        except FileNotFoundError as exc:
            reason = "Launch directory removed; keeping saved folders."
            raise MissingLaunchDirectoryError(reason) from exc
    if version < _FOLDER_VERSION:
        rows = db.execute(
            "SELECT room,? FROM work WHERE room NOT IN (SELECT room FROM removed)", (str(cwd),)
        ).fetchall()
    else:
        rows = db.execute(
            "SELECT room,folder FROM work WHERE room NOT IN (SELECT room FROM removed)"
        ).fetchall()
    bindings = TypeAdapter(list[tuple[str, str | None]]).validate_python(rows)
    return cwd, [(room, Path(folder)) for room, folder in bindings if folder]


@contextmanager
def ledger(
    path: Path, *, policy: Policy | Literal["manual"] | None = None
) -> Generator["Store", None, None]:
    """Own the send right for this file across commits and external calls."""
    path = path.resolve()
    with path.with_suffix(path.suffix + ".lock").open("ab") as guard:
        flock(guard, LOCK_EX | LOCK_NB)
        with closing(
            sqlite3.connect(path, isolation_level=None, timeout=0.05, factory=Database)
        ) as db:
            _ = db.execute("PRAGMA foreign_keys=ON")
            _ = db.execute("PRAGMA synchronous=FULL")
            version = _ledger_version(db)
            mode = TypeAdapter(tuple[str]).validate_python(
                db.execute("PRAGMA journal_mode=WAL").fetchone()
            )
            if mode != ("wal",):
                raise IncompatibleDatabaseError(mode)
            if version == 0:
                schema = Path(__file__).with_name("schema.sql").read_text(encoding="utf-8")
                _ = db.executescript(schema)
            if 0 < version < _VERSION:
                backup = path.with_name(f"{path.name}.{_id()}.v{version}")
                with closing(sqlite3.connect(backup)) as copy:
                    db.backup(copy)
            config = (
                '{"manual":true}'
                if policy == "manual"
                else (policy or Policy.load("general")).model_dump_json()
            )
            db.create_function("initial_policy", 0, lambda: config)
            if version < _WORKSPACE_VERSION:
                directory = str(Path.cwd())
                db.create_function("initial_folder", 0, lambda: directory)
            if version < _INPUT_VERSION:
                db.create_function("bound_input", 1, _bound_input)
                db.create_function("had_folders", 0, lambda: version >= _FOLDER_VERSION)
            for step in range(max(version, 1) + 1, _VERSION + 1):
                script = Path(__file__).with_name(f"v{step}.sql").read_text(encoding="utf-8")
                _ = db.executescript(script)
            yield Store(db)


class Store(Agenda):
    """Changes relational facts; no separate mutable status snapshot."""

    folder_roots: tuple[Path, ...] = ()
    room_folders: dict[Snowflake, Path] | None = None

    def bind_folders(self, roots: tuple[Path, ...], rooms: dict[Snowflake, Path]) -> None:
        """Bind one service generation before any claim, including on handover."""
        self.folder_roots = roots
        self.room_folders = rooms
        with self._write() as db:
            if roots or rooms:
                _ = db.execute("UPDATE workspace SET pinned=1 WHERE NOT pinned")
            elif db.execute("SELECT 1 FROM workspace WHERE NOT pinned").fetchone():
                try:
                    cwd = Path.cwd()
                except FileNotFoundError:
                    _ = db.execute(
                        "INSERT OR IGNORE INTO warning VALUES ('folder:cwd',?)",
                        ("Launch directory removed; keeping saved folders.",),
                    )
                else:
                    _ = db.execute("UPDATE workspace SET directory=?", (str(cwd),))

    @cached_property
    def default_folder(self) -> Path:
        """Use the directory selected at service startup, not the console's working directory."""
        (directory,) = TypeAdapter(tuple[str]).validate_python(
            self._db.execute("SELECT directory FROM workspace").fetchone()
        )
        return Path(directory)

    def _checked(self, path: Path) -> Path:
        return checked_directory(path, self.folder_roots or (self.default_folder,))

    def folder_for(self, room: str) -> Path | None:
        """A Discord channel ID identifies the same destination across reconnects."""
        row = TypeAdapter(tuple[str] | None).validate_python(
            self._db.execute(
                """SELECT folder FROM work WHERE room=? AND folder IS NOT NULL
                   UNION ALL SELECT folder FROM folder_choice WHERE room=?""",
                (room, room),
            ).fetchone()
        )
        return Path(row[0]) if row else None

    def choose_folder(self, room: str, path: Path) -> str:
        """A local or direct owner choice can precede, but never move, a work."""
        folder = self._checked(path)
        with self._write() as db:
            if not db.execute(
                "SELECT 1 FROM work WHERE room=? AND folder IS NOT NULL", (room,)
            ).fetchone():
                held = db.execute(
                    """SELECT request_id,letter FROM folder_source
                       JOIN folder_hold USING(request_id) WHERE room=?""",
                    (room,),
                ).fetchall()
                corrections: dict[str, str] = {}
                for key, raw in TypeAdapter(list[tuple[str, str]]).validate_python(held):
                    letter = Letter.model_validate_json(raw)
                    choice = _directive(letter)[0]
                    if choice is not None and self._candidate(choice) is None:
                        corrections[key] = letter.content.partition("\n")[0]
                _ = db.execute(
                    """INSERT INTO folder_choice(room,folder,corrections) VALUES (?,?,?)
                       ON CONFLICT(room) DO UPDATE SET
                       folder=excluded.folder,corrections=excluded.corrections""",
                    (room, str(folder), _CORRECTIONS.dump_json(corrections).decode()),
                )
                _ = db.execute("UPDATE workspace SET pinned=1 WHERE NOT pinned")
                self._resolve_folder(room)
            elif self.folder_for(room) != folder:
                reason = "Working directory already assigned"
                raise ValueError(reason)
        return str(folder)

    def working_directory(self, work: WorkId) -> Path:
        """Each launch must still point at the exact folder accepted for this work."""
        (saved,) = TypeAdapter(tuple[str]).validate_python(
            self._db.execute("SELECT folder FROM work WHERE work_id=?", (work,)).fetchone()
        )
        if self._checked(Path(saved)) != Path(saved):
            raise ValueError
        return Path(saved)

    def shared_folder(self, work: WorkId) -> bool:
        """Only dispatched, still running calls count as peers; this never gates admission."""
        return (
            self._db.execute(
                """SELECT 1 FROM work JOIN invocation USING(session_id) JOIN dispatch USING(call_id)
                   WHERE phase='running' AND call_id NOT IN (SELECT call_id FROM outcome)
                   AND work_id<>? AND folder=(
                     SELECT folder FROM work WHERE work_id=?) LIMIT 1""",
                (work, work),
            ).fetchone()
            is not None
        )

    def _folder_notice(self, request: str, notice: str, *, public_only: bool = False) -> None:
        key = _id()
        if notice != "confirmed" and not public_only:
            _ = self._db.execute(
                """INSERT INTO warning SELECT ?,
                   room||'/'||coalesce(message,request_id)||': '||?
                   FROM request WHERE request_id=?""",
                (f"folder:{notice}:{key}", _NOTICES[notice], request),
            )
        _ = self._register_alarm(
            Alarm(
                key=key,
                request=RequestId(request),
                kind="timer",
                destination="room",
                due=0,
                note=_NOTICES[notice],
            )
        )

    def _candidate(self, path: Path) -> Path | None:
        try:
            return self._checked(path)
        except ValueError:
            return None

    def _reservation(
        self, room: str, letters: dict[str, Letter]
    ) -> tuple[Path | None, set[str]] | None:
        row = TypeAdapter(tuple[str, str] | None).validate_python(
            self._db.execute(
                "SELECT folder,corrections FROM folder_choice WHERE room=?", (room,)
            ).fetchone()
        )
        if row is None:
            return None
        folder = Path(row[0])
        saved = _CORRECTIONS.validate_json(row[1])
        covered = {
            key
            for key, letter in letters.items()
            if saved.get(key) == letter.content.partition("\n")[0]
        }
        return folder if self._candidate(folder) == folder else None, covered

    def _checked_choice(self, key: str, path: Path, outside: set[str]) -> Path | None:
        try:
            return self._checked(path)
        except OutsideRootsError:
            outside.add(key)
        except ValueError:
            return None
        return None

    def _hold_choices(
        self,
        choices: dict[str, Path],
        first: str,
        outside: set[str],
        local: tuple[Path | None, set[str]] | None,
    ) -> None:
        for request in choices or (first,):
            if local is not None and local[0] is None:
                notice = "reserved"
            elif request in outside:
                notice = "outside"
            elif local is not None:
                notice = "assigned"
            else:
                notice = "choice" if choices else "default"
            changed = self._db.execute(
                """INSERT INTO folder_hold(request_id,notice) VALUES (?,?) ON CONFLICT(request_id)
                   DO UPDATE SET notice=excluded.notice WHERE notice IS NOT excluded.notice""",
                (request, notice),
            )
            if not changed.rowcount:
                continue
            if self._db.execute(
                """UPDATE folder_hold SET notified=json_insert(notified,'$[#]',notice)
                   WHERE request_id=? AND notice NOT IN (SELECT value FROM json_each(notified))""",
                (request,),
            ).rowcount:
                self._folder_notice(request, notice)

    def _resolve_folder(self, room: str) -> None:
        """Interpret commands once, in the transaction that fixes the directory."""
        rows = _HELD.validate_python(
            self._db.execute(
                """SELECT r.request_id,r.letter,coalesce(w.parent,w.room)
                   FROM folder_source r JOIN work w USING(session_id)
                   JOIN boundary b ON (b.service,b.space,b.room)=(r.service,r.space,r.room)
                   WHERE r.room=? AND b.started IS NULL AND w.folder IS NULL
                   ORDER BY length(r.message),r.message""",
                (room,),
            ).fetchall()
        )
        if not rows:
            return
        letters = {key: Letter.model_validate_json(raw) for key, raw, _ in rows}
        requests = [(key, *_directive(letter)) for key, letter in letters.items()]
        local = self._reservation(room, letters)
        choices = {key: path for key, path, _ in requests if path is not None}
        first, _, parent = rows[0]
        outside: set[str] = set()
        checked = {key: self._checked_choice(key, path, outside) for key, path in choices.items()}
        fallback = None
        if not choices and local is None:
            default = (self.room_folders or {}).get(parent, self.default_folder)
            fallback = self._checked_choice(first, default, outside)
        selection = select_folder(checked, local, fallback)
        if selection is None:
            self._hold_choices(choices, first, outside, local)
            return
        selected, folder = selection
        if local or choices:
            _ = self._db.execute("UPDATE workspace SET pinned=1 WHERE NOT pinned")
        _ = self._db.execute(
            "UPDATE work SET folder=? WHERE room=? AND folder IS NULL", (str(folder), room)
        )
        _ = self._db.execute("DELETE FROM folder_choice WHERE room=?", (room,))
        for request, choice, body in requests:
            _ = self._db.execute("DELETE FROM folder_hold WHERE request_id=?", (request,))
            if choice is not None:
                effective = _body(body)
                _ = self._db.execute("INSERT INTO folder_input VALUES (?,?)", (request, effective))
                if request == selected and effective is None:
                    self._folder_notice(request, "confirmed")

    def _announce_missing(self, work: WorkId) -> None:
        row = TypeAdapter(tuple[str, str] | None).validate_python(
            self._db.execute(
                """SELECT request_id,folder_due FROM work JOIN standing USING(session_id)
                   WHERE work_id=? AND folder_due IS NOT NULL AND alive
                   AND finished=0 AND message IS NOT NULL
                   AND NOT EXISTS (SELECT 1 FROM folder_input f
                                   WHERE f.request_id=standing.request_id AND f.body IS NULL)
                   ORDER BY length(message),message LIMIT 1""",
                (work,),
            ).fetchone()
        )
        if row:
            self._folder_notice(*row, public_only=True)
            _ = self._db.execute("UPDATE work SET folder_due=NULL WHERE work_id=?", (work,))

    def missing_directory(self, identity: Assignment, *, outside: bool = False) -> None:
        """Pause the work, not its original or its unissued reservation."""
        with self._write() as db:
            notice = "restricted" if outside else "missing"
            if db.execute(
                """UPDATE work SET folder_missing=1,folder_due=?
                   WHERE work_id=? AND NOT folder_missing""",
                (notice, identity.work),
            ).rowcount:
                _ = db.execute(
                    "INSERT INTO warning VALUES (?,?)",
                    (f"folder:{notice}:{_id()}", f"{identity.work}: {_NOTICES[notice]}"),
                )
                self._announce_missing(identity.work)

    def retry_folders(self) -> None:
        """Retry missing directories in the existing room recovery pass."""
        rows = self._db.execute(
            "SELECT room,folder FROM work WHERE folder IS NULL OR folder_missing"
        ).fetchall()
        for room, folder in TypeAdapter(list[tuple[str, str | None]]).validate_python(rows):
            with self._write():
                if folder is None:
                    self._resolve_folder(room)
                elif self._candidate(Path(folder)) == Path(folder):
                    _ = self._db.execute("UPDATE work SET folder_missing=0 WHERE room=?", (room,))

    @override
    def finish(self, scan: Scan, cursor: str) -> None:
        """Complete verification and release the originals in one writer transaction."""
        with self._write():
            super().finish(scan, cursor)
            if scan.room.service == "discord":
                self._resolve_folder(scan.room.room)
                self._resolve_stops(scan.room.room)

    def _reply_chain(self, command: str, posted: str) -> tuple[set[str], bool]:
        """Follow the receipted call and its selected questions, not the latest room job."""
        rows = self._db.execute(
            """WITH RECURSIVE posts AS (
                   SELECT part_id,posted,coalesce(p.call_id,g.call_id) AS call_id
                   FROM part JOIN publication p USING(batch_id)
                   LEFT JOIN progress g USING(report_id)
               ), chain(request_id,call_id) AS (
                   SELECT i.request_id,i.call_id FROM posts JOIN invocation i USING(call_id)
                   WHERE posted=?
                   AND i.session_id=(SELECT session_id FROM request WHERE request_id=?)
                   UNION
                   SELECT q.follow_up,i.call_id FROM chain JOIN posts USING(call_id)
                   JOIN question q USING(part_id) LEFT JOIN invocation i ON i.request_id=q.follow_up
                   WHERE q.follow_up IS NOT NULL
               )
               SELECT DISTINCT chain.request_id,posts.part_id FROM chain
               LEFT JOIN posts USING(call_id)""",
            (posted, command),
        ).fetchall()
        targets: set[str] = set()
        closed = False
        for request, part in TypeAdapter(list[tuple[str, str | None]]).validate_python(rows):
            targets.add(request)
            if part is None:
                continue
            if self._db.execute(
                """UPDATE question SET reply=?,paint_due=0 WHERE part_id=?
                   AND reply IS NULL AND choice IS NULL
                   AND EXISTS (SELECT 1 FROM button WHERE part_id=question.part_id)""",
                (command, part),
            ).rowcount:
                closed = True
        return targets, closed

    def _resolve_stops(self, room: str) -> None:
        commands = self._db.execute(
            """SELECT request_id,letter,stop_ref FROM runnable
               WHERE room=? AND stop_ref IS NOT NULL AND finished=0
               ORDER BY length(message),message""",
            (room,),
        ).fetchall()
        for request, raw, reply in _HELD.validate_python(commands):
            self._accept_choices()
            ref = reply
            chain, closed = self._reply_chain(request, reply) if reply else (set[str](), False)
            key = Letter.model_validate_json(raw).source
            _ = self._db.execute(
                """UPDATE invocation SET phase='replaced' WHERE request_id=? AND phase='running'
                   AND call_id NOT IN (SELECT call_id FROM dispatch)""",
                (request,),
            )
            candidates = self._db.execute(
                """SELECT r.letter,w.folder FROM standing r JOIN work w USING(session_id)
                   JOIN (SELECT request_id,CASE WHEN letter->>'$.asked_by' IS NULL
                        THEN coalesce(letter->>'$.original',message) ELSE message END AS effective
                        FROM owner_input) o USING(request_id)
                   LEFT JOIN invocation i ON i.request_id=r.request_id AND i.phase='running'
                   WHERE r.session_id=(SELECT session_id FROM request WHERE request_id=?)
                   AND r.alive AND r.checked AND r.stop_ref IS NULL
                   AND (r.request_id IN (SELECT value FROM json_each(?4)) OR (
                       (length(o.effective),o.effective)<(length(?2),?2)
                       AND (?3!='' OR NOT EXISTS (SELECT 1 FROM invocation live
                            WHERE live.session_id=r.session_id AND live.phase='running'
                            AND live.request_id!=r.request_id))
                       AND (?3='' OR coalesce(r.letter->>'$.original',r.message)=?3 OR EXISTS (
                         SELECT 1 FROM publication p JOIN part USING(batch_id)
                         WHERE p.request_id=r.request_id AND posted=?3 AND p.tick_id IS NOT NULL))))
                   AND (NOT r.finished OR EXISTS (
                     SELECT 1 FROM publication p JOIN pending_batch USING(batch_id)
                     WHERE p.request_id=r.request_id AND call_id IS NOT NULL))
                   ORDER BY i.call_id IS NULL,r.finished DESC,length(r.message),r.message""",
                (request, key.message, ref, json.dumps(list(chain))),
            ).fetchall()
            note = "질문의 선택 버튼을 닫았습니다." if closed else "멈출 일이 없습니다."
            targets = TypeAdapter(list[tuple[str, str | None]]).validate_python(candidates)
            for source, folder in targets:
                letter = _TASK.validate_json(source)
                if folder is None:
                    choice, body = _directive(letter)
                    if choice is not None and _body(body) is None:
                        continue
                self.stop(letter.source)
                note = "멈춤을 요청했습니다. 이미 보낸 답은 도착할 수 있습니다."
                if not chain:
                    ref = letter.source.message
                    break
            if (
                not ref
                and self._db.execute(
                    """SELECT 1 FROM invocation JOIN request USING(request_id,session_id)
                       WHERE phase='running' AND message IS NULL AND session_id=(
                         SELECT session_id FROM request WHERE request_id=?)""",
                    (request,),
                ).fetchone()
            ):
                note = "외부 알림 작업은 이 명령으로 멈출 수 없습니다."
            self._alert(request, "stop", note)
            _ = self._db.execute(
                "UPDATE request SET finished=1,stop_ref=? WHERE request_id=?", (ref, request)
            )
            _ = self._db.execute("INSERT INTO folder_input VALUES (?,NULL)", (request,))

    def accept_owner(
        self, letter: Letter, parent: str | None, *, edit: bool = False, reply: str = ""
    ) -> None:
        """Save the authenticated original before evaluating its own first line."""
        key = letter.source
        address = (key.service, key.space, key.room, key.message)
        with self._write() as db:
            if db.execute(
                "SELECT 1 FROM stopped WHERE (service,space,room,message)=(?,?,?,?)",
                address,
            ).fetchone():
                return
            existing = TypeAdapter(tuple[str, str] | None).validate_python(
                db.execute(
                    """SELECT request_id,letter FROM request
                       WHERE (service,space,room,message)=(?,?,?,?)""",
                    address,
                ).fetchone()
            )
            if existing:
                if not edit or not self.revise(letter, prioritize=not _stop_command(letter)):
                    return
                request, raw = existing
                old = Letter.model_validate_json(raw)
                if (old.content, old.attachments) == (letter.content, letter.attachments):
                    return
            else:
                request = self.receive(letter, parent=parent, unassigned=True)
            ref = reply if _stop_command(letter) else None
            if ref is None and reply.isdecimal():
                _ = db.execute(
                    "UPDATE request SET answer_to=? WHERE request_id=? AND answer_to IS NULL",
                    (reply, request),
                )
            changed = db.execute(
                """UPDATE request SET stop_ref=? WHERE request_id=? AND finished=0
                   AND letter=? AND stop_ref IS NOT ?""",
                (ref, request, letter.model_dump_json(), ref),
            ).rowcount
            if changed and ref is not None:
                self._resolve_stops(key.room)
            self._resolve_folder(key.room)

    def gate_warning(self) -> None:
        """Record a distinct lock episode without cancelling the writer's transaction."""
        with self._write() as db:
            _ = db.execute(
                "INSERT INTO warning VALUES (?,?)", (f"gate:{_id()}", "Waiting for gate.db lock")
            )

    def fault(self, key: str, kind: str, *, hold: bool = False) -> None:
        """An unexpected item failure is never a negative delivery receipt."""
        self._db.rollback()
        with self._write() as db:
            _ = db.execute(
                "INSERT INTO warning VALUES (?,?) ON CONFLICT DO NOTHING",
                (f"fault:{key}", f"{key}: {kind} — check processing status"),
            )
            if hold and key.startswith("post:"):
                self._hold_post(key.removeprefix("post:"))

    def _hold_post(self, part: str) -> None:
        held = self._db.execute(
            "UPDATE part SET held=1 WHERE part_id=? AND posted IS NULL RETURNING batch_id",
            (part,),
        ).fetchall()
        for (batch,) in _STRINGS.validate_python(held):
            self._delivery_alert(batch)

    def edit_target(self, part: PartId) -> tuple[str, str, WorkId]:
        """Only a directly receipted part can be edited."""
        rows = self._db.execute(
            """SELECT r.room,p.posted,w.work_id FROM part p JOIN route USING(batch_id)
               JOIN request r USING(request_id) JOIN work w ON w.session_id=r.session_id
               WHERE p.part_id=? AND p.posted IS NOT NULL""",
            (part,),
        ).fetchall()
        if not rows:
            raise LookupError(part)
        [(room, message, work)] = TypeAdapter(list[tuple[str, str, str]]).validate_python(rows)
        return room, message, WorkId(work)

    def reachable(self, part: PartId) -> bool:
        """An existing answer can be corrected after its original is deleted, not during a gap."""
        row = TypeAdapter(tuple[int] | None).validate_python(
            self._db.execute(
                """SELECT checked FROM part JOIN route USING(batch_id)
                   JOIN standing USING(request_id) WHERE part_id=?""",
                (part,),
            ).fetchone()
        )
        if row is None:
            raise LookupError(part)
        return bool(row[0])

    def edited(self, part: PartId, message: str, content: str) -> None:
        """A delayed response can only update its original publication."""
        with self._write() as db:
            if not db.execute(
                "UPDATE part SET body=? WHERE part_id=? AND posted=?", (content, part, message)
            ).rowcount:
                raise ConflictingReceiptError(part)

    def recheck(self, work: WorkId, part: PartId) -> bool:
        """Request a receipt lookup; never clear the send marker or operator hold."""
        with self._write() as db:
            return bool(
                db.execute(
                    """UPDATE part SET retry=limited WHERE part_id=? AND held=0 AND issued=1
                   AND posted IS NULL AND batch_id IN (SELECT batch_id FROM route
                   JOIN work USING(session_id) WHERE work_id=?)""",
                    (part, work),
                ).rowcount
            )

    def references(self) -> dict[str, object]:
        """Expose the direct numbers an operator needs without exporting conversation bodies."""
        calls = self._db.execute("""SELECT r.request_id,work_id,r.session_id,r.room,r.message,
            i.call_id,i.phase,i.model,d.previous FROM request r JOIN work USING(session_id)
            LEFT JOIN invocation i USING(request_id,session_id) LEFT JOIN dispatch d USING(call_id)
            ORDER BY r.rowid,i.rowid""").fetchall()
        parts = self._db.execute("""SELECT request_id,part_id,batch_id,posted,issued,held,retry
            FROM part JOIN route USING(batch_id) ORDER BY part.rowid""").fetchall()
        return {
            "calls": TypeAdapter(list[tuple[str | None, ...]]).validate_python(calls),
            "parts": TypeAdapter(
                list[tuple[str, str, str, str | None, int, int, float]]
            ).validate_python(parts),
        }

    def receive(
        self,
        letter: Letter,
        *,
        initial: Policy | None = None,
        unassigned: bool = False,
        parent: str | None = None,
    ) -> RequestId:
        """Bind a verified original once, even when a redelivery has changed content."""
        key = letter.source
        room = (key.service, key.space, key.room)
        with self._write() as db:
            previous = _STRINGS.validate_python(
                db.execute(
                    """SELECT request_id FROM request
                       WHERE service=? AND space=? AND room=? AND message=?""",
                    (*room, key.message),
                ).fetchall()
            )
            if previous:
                return RequestId(previous[0][0])
            route = (*room, letter.conversation)
            _ = db.execute(
                """INSERT INTO work(
                       work_id,session_id,service,space,room,conversation,folder,parent)
                   VALUES (?,?,?,?,?,?,?,?)
                   ON CONFLICT(service,space,room,conversation) DO NOTHING""",
                (_id(), _id(), *route, None if unassigned else str(self.default_folder), parent),
            )
            profile = (self.profiles or {}).get(parent or key.room)
            policy = profile.policy if profile else initial
            _ = db.execute(
                """INSERT INTO policy SELECT work_id,
                   json_patch(coalesce(?,initial_policy()),json_object('profile',?)) FROM work
                   WHERE service=? AND space=? AND room=? AND conversation=?
                   ON CONFLICT(work_id) DO NOTHING""",
                (
                    policy.model_dump_json() if policy else None,
                    profile.name if profile else None,
                    *route,
                ),
            )
            request = RequestId(_id())
            _ = db.execute(
                """INSERT INTO request(request_id,session_id,letter)
                   SELECT ?,session_id,? FROM work
                   WHERE service=? AND space=? AND room=? AND conversation=?""",
                (request, letter.model_dump_json(), *route),
            )
            if not unassigned or not _stop_command(letter):
                notices.prioritize(db, request)
                self._announce_missing(self.work_for(request))
            return request

    def job(self, call: CallId) -> Job | None:
        """Read the current input, including edits made while the runner was opening."""
        rows = self._db.execute(
            """SELECT request_id,work_id,session_id,call_id,model,coalesce(f.body,letter)
               FROM invocation JOIN request USING(request_id,session_id) JOIN work USING(session_id)
               LEFT JOIN folder_input f USING(request_id)
               WHERE call_id=? AND phase <> 'replaced'""",
            (call,),
        ).fetchall()
        if not rows:
            return None
        request, work, session, invocation, model, raw = _JOB.validate_python(rows[0], strict=True)
        identity = Assignment(
            request=RequestId(request),
            work=WorkId(work),
            session=SessionId(session),
            call=CallId(invocation),
            model=model,
        )
        return Job(identity, _INPUT.validate_json(raw))

    def _accept_choices(self) -> None:
        rows = self._db.execute(
            """SELECT q.part_id,r.letter,b.interaction,b.label,i.call_id,
               (SELECT group_concat(body,'') FROM (
                    SELECT body FROM part WHERE batch_id=p.batch_id ORDER BY position))
               FROM question q JOIN button b ON b.code=q.choice JOIN part p ON p.part_id=q.part_id
               JOIN publication u ON u.batch_id=p.batch_id LEFT JOIN progress g USING(report_id)
               JOIN invocation i ON i.call_id=coalesce(u.call_id,g.call_id)
               JOIN standing r ON r.request_id=i.request_id
               WHERE q.follow_up IS NULL AND b.follow AND b.clicked_on=p.posted AND r.alive"""
        ).fetchall()
        for part, raw, click, label, call, body in TypeAdapter(
            list[tuple[str, str, str, str, str, str]]
        ).validate_python(rows):
            parent = _TASK.validate_json(raw)
            follow = self.receive(
                Selection(
                    source=parent.source.model_copy(update={"message": click}),
                    conversation=parent.conversation,
                    author=parent.author,
                    original=parent.original
                    if isinstance(parent, (Selection, Occurrence))
                    else parent.source.message,
                    question=body,
                    content=label,
                    asked_by=CallId(call),
                )
            )
            _ = self._db.execute("UPDATE question SET follow_up=? WHERE part_id=?", (follow, part))

    def claim(self, model: str | None = None, *, target: RequestId | None = None) -> Job | None:
        """Pick a queued request only if its directly bound session is idle."""
        with self._write() as db:
            self._accept_choices()
            notices.forward_blocked(db)
            selected = self._select(model, target)
            if selected is None:
                if self.profiles:
                    _ = db.execute(
                        """INSERT INTO warning
                           SELECT 'models:'||request_id,pending.room||'/'||
                               coalesce(message,request_id)||
                               ': No allowed model available; waiting for capacity'
                           FROM pending JOIN work w USING(session_id)
                           JOIN limits l ON l.channel=coalesce(w.parent,w.room)
                           WHERE EXISTS (SELECT 1 FROM allowed_models a WHERE a.work_id=w.work_id)
                           AND NOT EXISTS (
                               SELECT value FROM allowed_models a WHERE a.work_id=w.work_id
                               EXCEPT SELECT model FROM capacity WHERE available=0)
                           ON CONFLICT DO NOTHING"""
                    )
                return None
            request, chosen = selected
            call = CallId(_id())
            result = db.execute(
                """INSERT INTO invocation SELECT ?, r.request_id, r.session_id, ?, 'running'
                   FROM pending r WHERE r.request_id=?""",
                (call, chosen, request),
            )
            return self.job(call) if result.rowcount else None

    def can_open(self, call: CallId, now: float) -> bool:
        """Only a still-runnable and definitely unsent reservation may open."""
        return (
            self._db.execute(
                """SELECT 1 FROM invocation i JOIN executable USING(request_id,session_id)
               LEFT JOIN opening o USING(call_id) WHERE i.call_id=? AND i.phase='running'
               AND NOT EXISTS(SELECT 1 FROM dispatch WHERE call_id=i.call_id)
               AND (o.call_id IS NULL OR (o.retry<=?))""",
                (call, now),
            ).fetchone()
            is not None
        )

    def opening_failed(self, key: Assignment, now: float) -> None:
        """Persist a backoff only if the original was never issued."""
        with self._write() as db:
            call = key.call
            row = TypeAdapter(tuple[bool, str] | None).validate_python(
                db.execute(
                    """INSERT INTO opening(call_id,failures,retry)
                   SELECT call_id,1,?+1 FROM invocation i WHERE call_id=?
                   AND phase='running'
                   AND NOT EXISTS(SELECT 1 FROM dispatch WHERE call_id=i.call_id)
                   ON CONFLICT(call_id) DO UPDATE SET failures=min(4,failures+1),
                   retry=?+CASE WHEN failures>=3 THEN 60 ELSE (1<<failures) END
                   RETURNING failures=4,episode""",
                    (now, call, now),
                ).fetchone()
            )
            if row and row[0]:
                reason = "Input not sent: 4 failed starts. Retrying every 60s."
                self._record_episode(
                    Report(
                        work=key.work,
                        event=f"run:{call}:start",
                        content=f"{key.request}/{call}: {reason}",
                    ),
                    row[1],
                )
                if not db.execute("SELECT 1 FROM runner_alert WHERE call_id=?", (call,)).fetchone():
                    self._alert(
                        key.request,
                        f"start:{row[1]}",
                        "I couldn't start this task. I'll retry every minute.",
                    )

    def resume_opening(self, call: CallId) -> bool:
        """One manual retry budget, only after the unsent attempt budget was exhausted."""
        with self._write() as db:
            changed = db.execute(
                """DELETE FROM opening WHERE call_id=? AND failures=4 AND call_id IN
                   (SELECT call_id FROM invocation JOIN runnable USING(request_id,session_id)
                    WHERE phase='running' AND NOT EXISTS
                    (SELECT 1 FROM dispatch d WHERE d.call_id=invocation.call_id))""",
                (call,),
            )
            if not changed.rowcount:
                return False
            _ = db.execute("DELETE FROM runner_alert WHERE call_id=?", (call,))
            return True

    def due_openings(self, now: float) -> Iterator[Job]:
        """Do not wait for the periodic provider check to retry a failed launch."""
        rows = self._db.execute(
            """SELECT call_id FROM invocation i JOIN executable USING(request_id,session_id)
               LEFT JOIN opening o USING(call_id)
               WHERE phase='running' AND NOT EXISTS (SELECT 1 FROM dispatch d
               WHERE d.call_id=i.call_id) AND (o.call_id IS NULL OR (retry<=?))""",
            (now,),
        ).fetchall()
        for (call,) in _STRINGS.validate_python(rows):
            if job := self.job(CallId(call)):
                yield job

    def running(self) -> Iterator[Job]:
        """Return committed calls for reconciliation, never a new invocation."""
        for (call,) in _STRINGS.validate_python(
            self._db.execute("""SELECT call_id FROM invocation JOIN runnable USING(request_id)
                   WHERE phase='running'""").fetchall()
        ):
            job = self.job(CallId(call))
            if job is not None:
                yield job

    def dispatch_job(self, identity: Assignment, file: Path, pid: int) -> Job | None:
        """The dispatch commit freezes the latest original, not the earlier reservation."""
        with self._write():
            if not self.effects.admit() or not self.issue(identity, file, pid):
                return None
            return self.job(identity.call)

    def replace(self, previous: Assignment, model: str) -> Job | None:
        """Fence the confirmed stopped invocation before issuing a replacement."""
        with self._write() as db:
            job = self.job(previous.call)
            if job is None or job.identity != previous or self.managed(previous.work):
                return None
            changed = db.execute(
                """UPDATE invocation SET phase='replaced' WHERE call_id=? AND phase='running'
                   AND request_id IN (SELECT request_id FROM runnable)""",
                (previous.call,),
            )
            if not changed.rowcount:
                return None
            call = CallId(_id())
            _ = db.execute(
                "INSERT INTO invocation VALUES (?,?,?,?,'running')",
                (call, previous.request, previous.session, model),
            )
            return self.job(call)

    def answer(self, answer: Answer) -> bool:
        """Accept exactly one complete result from the current assigned runner."""
        identity = answer.identity
        with self._write() as db:
            job = self.job(identity.call)
            if job is None or job.identity != identity:
                return False
            if isinstance(job.payload, Batch) and answer.buttons:
                return False
            if self.managed(identity.work) and not self._approved(answer):
                return False
            changed = db.execute(
                """UPDATE invocation SET phase='answered' WHERE call_id=? AND phase='running'
                   AND EXISTS (SELECT 1 FROM standing r
                               WHERE r.request_id=invocation.request_id AND r.alive)""",
                (identity.call,),
            )
            if not changed.rowcount:
                parts = self._parts(identity.call)
                return bool(parts) and (
                    tuple(p.body for p in parts) == answer.parts
                    and parts[-1].files == answer.files
                    and parts[-1].buttons == answer.buttons
                )
            _ = db.execute(
                "INSERT INTO publication(batch_id,request_id,call_id) VALUES (?,?,?)",
                (identity.call, identity.request, identity.call),
            )
            for n, body in enumerate(answer.parts):
                part = _id()
                last = n == len(answer.parts) - 1
                files = _FILES.dump_json(answer.files if last else ()).decode()
                _ = db.execute(
                    "INSERT INTO part(part_id,batch_id,position,body,files) VALUES (?,?,?,?,?)",
                    (part, identity.call, n, body, files),
                )
                if last:
                    reporting.choices(db, part, answer.buttons)
            return True

    def progress(self, item: reporting.Progress, *, handler: reporting.Handler) -> str:
        """The hub supplies the configured handler, never the work session."""
        with self._write() as db:
            return reporting.submit(db, item, handler)

    def forward(self, lead: reporting.Lead) -> int:
        """Retry unconfirmed private reports on each pass without holding a write transaction."""
        accepted = 0
        for envelope in reporting.pending(self._db):
            try:
                receipt = lead(envelope)
            except OSError:
                continue
            if receipt == envelope.number:
                with self._write() as db:
                    accepted += db.execute(
                        "INSERT INTO lead_receipt(report_id) VALUES (?) ON CONFLICT DO NOTHING",
                        (receipt,),
                    ).rowcount
        return accepted

    def report(self, report: Report) -> None:
        """Keep private events out of the public delivery relation."""
        with self._write() as db:
            self._record(db, report)

    def private_pending(self) -> Iterator[tuple[str, str]]:
        """Keep scan warnings and alarm deliveries distinct from public progress."""
        rows = self._db.execute("""WITH events(number,body) AS (
            SELECT json_array('work',work_id,event),report FROM inbox
            UNION ALL SELECT json_array('scan',ticket),json_object('warning',content) FROM warning)
            SELECT number,body FROM events WHERE number NOT IN (
                SELECT number FROM private_receipt)""").fetchall()
        yield from TypeAdapter(list[tuple[str, str]]).validate_python(rows)

    def ack_private(self, number: str) -> None:
        """The lead mailbox has committed this exact private event."""
        with self._write() as db:
            _ = db.execute("INSERT OR IGNORE INTO private_receipt VALUES (?)", (number,))

    def inbox(self) -> Iterator[Report]:
        """Read the private event history for the lead session."""
        for (raw,) in _STRINGS.validate_python(
            self._db.execute("SELECT report FROM inbox ORDER BY rowid").fetchall()
        ):
            yield Report.model_validate_json(raw)

    def _post(self, raw: str, part: str, pos: int, body: str, files: str) -> Post:
        codes = self._db.execute(
            "SELECT label FROM button WHERE part_id=? ORDER BY rowid", (part,)
        ).fetchall()
        item = _INPUT.validate_json(raw)
        source = item.source
        if isinstance(item, (Occurrence, Selection)):
            source = item.source.model_copy(update={"message": item.original})
        return Post(
            source=source,
            part=PartId(part),
            position=pos,
            body=body,
            files=_FILES.validate_json(files),
            buttons=tuple(code for (code,) in _STRINGS.validate_python(codes)),
        )

    def _parts(self, call: CallId) -> tuple[Post, ...]:
        rows = self._db.execute(
            """SELECT letter,part_id,position,body,files FROM part JOIN route USING(batch_id)
               JOIN request USING(request_id) WHERE batch_id=? ORDER BY position""",
            (call,),
        ).fetchall()
        data = TypeAdapter(list[tuple[str, str, int, str, str]]).validate_python(rows)
        return tuple(
            self._post(raw, part, pos, body, files) for raw, part, pos, body, files in data
        )

    def _outgoing(self) -> Iterator[tuple[Post, bool, WorkId, CallId, bool]]:
        rows = self._db.execute(
            """WITH queue AS (
                   SELECT p.rowid AS ordinal, p.part_id, i.request_id,
                          row_number() OVER (PARTITION BY i.session_id,
                            CASE WHEN a.batch_id IS NOT NULL THEN i.request_id END
                            ORDER BY p.rowid) AS place
                   FROM part p JOIN route i USING(batch_id) JOIN sendable USING(batch_id)
                   JOIN runnable r ON i.request_id=r.request_id
                   JOIN pending_batch USING(batch_id) LEFT JOIN alert_batch a USING(batch_id)
                   WHERE p.posted IS NULL
               )
               SELECT letter,part_id,position,body,issued,work_id,files,batch_id,inspect FROM queue
               JOIN part USING(part_id) JOIN request USING(request_id) JOIN work USING(session_id)
               WHERE place=1 AND max(retry,limited)<=?
               ORDER BY ordinal""",
            (time(),),
        ).fetchall()
        for raw, part, pos, body, issued, work, files, call, inspect in _POSTS.validate_python(
            rows
        ):
            post = self._post(raw, part, pos, body, files)
            yield post, bool(issued), WorkId(work), CallId(call), bool(inspect)

    def _inspect(self, inspector: Inspector, call: CallId) -> None:
        if not self.effects.admit():
            return
        with self._write() as db:
            new = db.execute(
                "INSERT INTO inspection(batch_id,deadline) VALUES (?,?) ON CONFLICT DO NOTHING",
                (call, time() + _EXPIRY),
            )
        if new.rowcount:
            try:
                inspector.submit(
                    Check(call, self._parts(call)), self.effects, partial(self._inspectable, call)
                )
            except RuntimeError:
                self._finish_check(call, "Could not start the check")

    def _inspectable(self, call: CallId) -> bool:
        return (
            self.effects.admit()
            and self._db.execute(
                "SELECT 1 FROM route JOIN runnable USING(request_id) WHERE batch_id=?", (call,)
            ).fetchone()
            is not None
        )

    def _finish_check(self, call: CallId, notice: str | None, at: float = 0) -> None:
        with self._write() as db:
            changed = db.execute(
                """UPDATE inspection SET finished=1
                   WHERE batch_id=? AND finished=0 AND deadline>=?""",
                (call, at),
            )
            if changed.rowcount and notice:
                rows = db.execute(
                    "SELECT work_id FROM route JOIN work USING(session_id) WHERE batch_id=?",
                    (call,),
                ).fetchall()
                [(work,)] = _STRINGS.validate_python(rows)
                self._record(db, Report(work=WorkId(work), event=f"check:{call}", content=notice))

    def collect(self, inspector: Inspector | None) -> None:
        """Collect private check results and expire abandoned work even after a restart."""
        if inspector is not None:
            for key, message, at in inspector.results():
                self._finish_check(key, message, at)
        rows = self._db.execute(
            "SELECT batch_id FROM inspection WHERE deadline<=? AND finished=0", (time(),)
        ).fetchall()
        for (call,) in _STRINGS.validate_python(rows):
            self._finish_check(CallId(call), "Checker timed out")

    def _confirm(self, post: Post, receipt: Receipt) -> None:
        if receipt.post != post:
            raise ConflictingReceiptError(post.part)
        with self._write() as db:
            _ = db.executemany(
                "INSERT INTO proof VALUES (?,?) ON CONFLICT DO NOTHING",
                ((post.part, message) for message in (receipt.message, *receipt.duplicates)),
            )

    def _local_receipt(self, post: Post) -> Receipt | None:
        rows = self._db.execute(
            "SELECT posted FROM part WHERE part_id=? AND posted IS NOT NULL", (post.part,)
        ).fetchall()
        return Receipt(post=post, message=_STRINGS.validate_python(rows)[0][0]) if rows else None

    def _evidence(self, sink: Sink, post: Post) -> Receipt | Literal[False] | None:
        if known := self._local_receipt(post):
            return known
        evidence = sink.reconcile(post)
        # A Gateway receipt committed during the read supersedes its stale negative.
        with self._write():
            return evidence or self._local_receipt(post) or evidence

    def publishable(self, post: Post) -> bool:
        """Every write for this part, including reopening its thread, needs the same facts."""
        return (
            self._db.execute(
                "SELECT 1 FROM publishable JOIN part USING(part_id) WHERE part_id=? AND limited<=?",
                (post.part, time()),
            ).fetchone()
            is not None
        )

    def sendable(self, post: Post) -> bool:
        """Authorize this part after the last room lookup, in one writer transaction."""
        with self._write() as db:
            return bool(
                db.execute(
                    """UPDATE part SET issued=1 WHERE part_id=? AND limited<=?
                       AND part_id IN (SELECT part_id FROM publishable)""",
                    (post.part, time()),
                ).rowcount
            )

    def _settle_stopped(self, sink: Sink) -> None:
        rows = self._db.execute(
            """SELECT letter,part_id,position,body,files FROM part JOIN route USING(batch_id)
               JOIN request USING(request_id) JOIN stopped USING(service,space,room,message)
               WHERE issued=1 AND held=0 AND posted IS NULL AND retry<=?""",
            (time(),),
        ).fetchall()
        data = TypeAdapter(list[tuple[str, str, int, str, str]]).validate_python(rows)
        for raw, part, pos, body, files in data:
            post = self._post(raw, part, pos, body, files)
            _ = self.effects.submit(f"post:{part}", partial(self._settle_one, sink, post))

    def _settle_one(self, sink: Sink, post: Post) -> None:
        try:
            evidence = self._evidence(sink, post)
        except ReadDeferredError as exc:
            self._defer_read(post, exc.seconds, limit="history")
            return
        except RefusedError:
            evidence = False
        except (ConnectionError, TimeoutError):
            evidence = None
        if evidence is False:
            with self._write() as db:
                _ = db.execute(
                    "UPDATE part SET held=1 WHERE part_id=? AND issued=1 AND posted IS NULL",
                    (post.part,),
                )
        elif evidence is not None:
            self._confirm(post, evidence)
        else:
            self._defer_read(post, 60)

    def _defer_read(
        self, post: Post, seconds: float, *, limit: Literal["history", "send"] | None = None
    ) -> None:
        with self._write() as db:
            until = time() + seconds
            if limit == "history":
                # Recovery scans read the same message list as delivery reconciliation.
                key = post.source
                _ = db.execute(
                    """UPDATE boundary SET retry=max(retry,?)
                       WHERE (service,space,room)=(?,?,?)""",
                    (until, key.service, key.space, key.room),
                )
            _ = db.execute(
                """UPDATE part SET retry=max(retry,?),limited=max(limited,?)
                   WHERE part_id=? AND posted IS NULL""",
                (until, until if limit else 0, post.part),
            )

    def _unknown(self, post: Post, report: Report) -> None:
        with self._write() as db:
            _ = db.execute(
                """INSERT INTO attempt VALUES (?,1)
                ON CONFLICT(part_id) DO UPDATE SET failures=min(6,failures+1)""",
                (post.part,),
            )
            _ = db.execute(
                """UPDATE part SET retry=max(retry,?+min(60,1 << (
                SELECT failures FROM attempt WHERE part_id=?))) WHERE part_id=?""",
                (time(), post.part, post.part),
            )
            self._record(db, report)

    def _lost(self, sink: Sink, post: Post) -> Receipt | Literal[False] | None:
        try:
            return self._evidence(sink, post) or None
        except (ConnectionError, TimeoutError):
            return None

    def _dispatch(
        self, sink: Sink, post: Post, *, started: bool
    ) -> Receipt | Literal[False] | None:
        if started:
            evidence = self._evidence(sink, post)
            if evidence is not False:
                return evidence
            with self._write() as db:
                if db.execute(
                    """UPDATE part SET held=1 WHERE part_id=? AND position=0
                       AND posted IS NULL AND held=0
                       AND batch_id IN (SELECT tick_id FROM tick JOIN alarm USING(alarm_id)
                                        WHERE cancelled
                                           OR fulfilled_by IS NOT NULL)""",
                    (post.part,),
                ).rowcount:
                    return False
                if not db.execute(
                    """SELECT 1 FROM part JOIN pending_batch USING(batch_id)
                       WHERE part_id=? AND posted IS NULL""",
                    (post.part,),
                ).fetchone():
                    return False
        elif not self.effects.serving:
            with self._write() as db:
                _ = db.execute("UPDATE part SET issued=1 WHERE part_id=?", (post.part,))
        return sink.send(post)

    def _pending(self, part: PartId) -> bool:
        return (
            self._db.execute(
                """SELECT 1 FROM part JOIN pending_batch USING(batch_id)
               WHERE part_id=? AND posted IS NULL AND limited<=?""",
                (part, time()),
            ).fetchone()
            is not None
        )

    def _advance(self, sink: Sink, post: Post, work: WorkId, *, started: bool) -> bool:
        self.effects.guard(partial(self._pending, post.part))
        key = post.source
        origin = post.reply_to or post.part
        where = f"{key.service}:{key.space}/{key.room}/{origin} part {post.position + 1}"
        unknown = Report(
            work=work, event=f"unknown:{post.part}", content=f"Check delivery: {where}"
        )
        try:
            try:
                receipt = self._dispatch(sink, post, started=started)
            except (ConnectionError, TimeoutError):
                receipt = None if started else self._lost(sink, post)
        except RefusedError:
            notice = Report(work=work, event=f"refused:{post.part}", content=f"Rejected: {where}")
            with self._write() as db:
                self._hold_post(post.part)
                self._record(db, notice)
            return True
        except ReadDeferredError as exc:
            # The search resumes where it stopped, so a rate limit is not a failed search.
            with self._write() as db:
                self._defer_read(post, max(1, exc.seconds), limit="history")
                self._record(db, unknown)
            return False
        except DeferredError as exc:
            with self._write() as db:
                self._defer_read(post, exc.seconds, limit="send" if exc.limited else None)
                self._record(
                    db,
                    Report(
                        work=work,
                        event=f"deferred:{post.part}",
                        content=f"Waiting to retry post: {where}",
                    ),
                )
            return False
        if receipt is False:
            return False
        if receipt is None:
            self._unknown(post, unknown)
            return False
        self._confirm(post, receipt)
        return True

    def deliver(self, sink: Sink, inspector: Inspector | None = None) -> int:
        """Count advanced queues (posted or held), not accepted messages."""
        self.collect(inspector)
        self._settle_stopped(sink)
        advanced = 0
        for post, started, work, call, selected in self._outgoing():
            if selected and post.position == 0 and not started and inspector is not None:
                self._inspect(inspector, call)
            moved = self.effects.submit(
                f"post:{post.part}", partial(self._advance, sink, post, work, started=started)
            )
            advanced += int(bool(moved))
        return advanced
