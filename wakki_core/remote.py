"""A detached receipt writer owns exactly one reserved executor invocation."""

import asyncio
import hashlib
import json
import os
import sys
from collections.abc import Callable
from dataclasses import dataclass
from fcntl import LOCK_EX, LOCK_NB, flock
from pathlib import Path
from subprocess import DEVNULL
from tempfile import TemporaryFile
from threading import Thread
from typing import ClassVar, Literal

from pydantic import BaseModel, ConfigDict, ValidationError

from .domain import CallId


class Evidence(BaseModel):
    """A successful spawn is not evidence of completion."""

    model_config: ClassVar[ConfigDict] = ConfigDict(frozen=True, extra="forbid", strict=True)
    key: str
    call: CallId
    digest: str
    exit_code: int | None


class _Launch(BaseModel):
    executable: Path
    folder: Path
    server: str
    argv: tuple[str, ...]
    identity: Evidence


@dataclass(frozen=True, slots=True)
class Ticket:
    """Bind all executor inputs to one external number."""

    key: str
    call: CallId
    folder: Path
    server: str
    argv: tuple[str, ...]

    @property
    def digest(self) -> str:
        """Detect changed arguments without resolving a possibly removed directory."""
        return hashlib.sha256(
            json.dumps((str(self.folder), self.server, self.argv)).encode()
        ).hexdigest()

    @property
    def identity(self) -> Evidence:
        """The file's name is encoded, but the receipt contains the exact three keys."""
        return Evidence(key=self.key, call=self.call, digest=self.digest, exit_code=None)

    def path(self, root: Path) -> Path:
        """Never use a caller-supplied path component."""
        return root / "receipts" / hashlib.sha256(self.key.encode()).hexdigest()

    def launch(self, root: Path, executable: Path, permit: Callable[[], None]) -> None:
        """Pass a locked descriptor, not a PID estimate or credentials in arguments."""
        path = self.path(root)
        path.parent.mkdir(mode=0o700, exist_ok=True)
        request = _Launch(
            executable=executable,
            folder=self.folder,
            server=self.server,
            argv=self.argv,
            identity=self.identity,
        )
        permit()
        with path.with_suffix(".live").open("xb") as live, TemporaryFile(dir=path.parent) as data:
            flock(live, LOCK_EX | LOCK_NB)
            _ = data.write(request.model_dump_json().encode())
            _ = data.seek(0)
            # Separate the group at spawn, then the session before Python starts.
            # Not all supported Python builds expose POSIX_SPAWN_SETSID.
            detach = "/usr/bin/setsid"
            command = [sys.executable, "-m", "wakki_core.remote", str(path), "3"]
            writer = os.posix_spawn(
                detach,
                [detach, "--fork", "--wait", *command],
                os.environ,
                setpgroup=0,
                file_actions=[
                    (os.POSIX_SPAWN_DUP2, data.fileno(), 0),
                    (os.POSIX_SPAWN_DUP2, live.fileno(), 3),
                    (os.POSIX_SPAWN_OPEN, 1, os.devnull, os.O_WRONLY, 0),
                    (os.POSIX_SPAWN_DUP2, 1, 2),
                ],
            )
        Thread(target=os.waitpid, args=(writer, 0), daemon=True).start()

    def observe(self, root: Path) -> Evidence | Literal["running"] | None:
        """A validated atomic receipt supersedes a surviving descendant's inherited lock."""
        path = self.path(root)

        def receipt() -> Evidence | None:
            try:
                result = Evidence.model_validate_json(path.read_bytes())
            except (ValidationError, OSError):
                return None
            return (
                result if result.model_copy(update={"exit_code": None}) == self.identity else None
            )

        if proof := receipt():
            return proof
        try:
            with path.with_suffix(".live").open("rb") as live:
                flock(live, LOCK_EX | LOCK_NB)
        except BlockingIOError:
            return "running"
        except FileNotFoundError:
            pass
        return receipt()


async def _execute(path: Path, fd: int) -> None:
    request = _Launch.model_validate_json(sys.stdin.buffer.read())
    try:
        result = await asyncio.create_subprocess_exec(
            str(request.executable),
            "run",
            "--server",
            request.server,
            "--",
            *request.argv,
            cwd=request.folder,
            stdin=DEVNULL,
            pass_fds=(fd,),
        )
        evidence = request.identity.model_copy(update={"exit_code": await result.wait()})
    except OSError:
        evidence = request.identity
    tmp = path.with_suffix(".new")
    with tmp.open("xb") as stream:
        _ = stream.write(evidence.model_dump_json().encode())
        stream.flush()
        os.fsync(stream.fileno())
    _ = tmp.replace(path)
    directory = os.open(path.parent, os.O_DIRECTORY)
    try:
        os.fsync(directory)
    finally:
        os.close(directory)


if __name__ == "__main__":
    asyncio.run(_execute(Path(sys.argv[1]), int(sys.argv[2])))
