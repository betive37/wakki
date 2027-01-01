"""Run one repeatable fault scenario with python -um tests.chaos s1 (through s40)."""

import asyncio
import json
import os
import sqlite3
import sys
from asyncio.subprocess import PIPE, Process
from collections import Counter
from collections.abc import Callable
from contextlib import closing, suppress
from pathlib import Path
from random import Random
from tempfile import TemporaryDirectory
from time import time
from typing import Final, Literal, final

from aiohttp import web
from aiohttp.test_utils import TestServer
from pydantic import BaseModel, JsonValue, TypeAdapter

from .peer import BOT, REF, ROOT, THREAD, row
from .test_serve_surface import CLI, ERROR, UNKNOWN, Harness, Reply, View, files
from .traffic import FIRST, GUILD


class Message(BaseModel):
    id: str
    author: dict[str, JsonValue]
    content: str
    message_reference: dict[str, JsonValue] | None = None


class FaultSchedule(Random):
    """Use a single seeded stream for both operations and network timing."""

    def operation(
        self, *, abrupt: bool
    ) -> Literal["edit", "alarm", "gap", "transfer", "restart", "none"]:
        draw = self.random()
        if draw < 0.25:
            return "edit"
        if draw < 0.33:
            return "alarm"
        if draw < 0.42:
            return "gap"
        if draw < 0.47:
            return "transfer"
        return "restart" if draw < (0.56 if abrupt else 0.5) else "none"


@final
class Scenario(Harness):
    def __init__(self, root: Path, seed: int) -> None:
        super().__init__(root, "online")
        self.seed: Final = seed
        self.rng: Final = FaultSchedule(seed)
        self.faults: Final = Counter[str]()
        self.inputs: Final = list[tuple[str, str]]()
        self.deleted: Final = set[str]()
        self.edits: Final = list[str]()
        self.transfers: Final = dict[str, str]()
        self.sequence: int = 8000
        self.inject: bool = False
        self.peer.ambiguous = False
        self.peer.net.window = (8, 4.0)
        self.peer.net.messages[THREAD] = []

    async def http(self, req: web.Request) -> web.Response:
        route = req.match_info["tail"].partition("/")[0]
        if self.inject and route in {"channels", "guilds", "interactions"}:
            x = self.rng.random()
            await asyncio.sleep(self.rng.random() * 0.15)
            if x <= 0.22:
                return await self.fault(req, x)
        return await self.peer.http(req)

    async def fault(self, req: web.Request, x: float) -> web.Response:
        if x < 0.07:
            self.faults[req.method + "429"] += 1
            delay = round(self.rng.uniform(0.3, 2.5), 2)
            return web.json_response({"retry_after": delay}, status=429)
        if x < 0.12:
            self.faults[req.method + "503"] += 1
            return web.json_response({}, status=503)
        if x < 0.18:
            self.faults[req.method + "lost"] += 1
            _ = await self.peer.http(req)
            if req.transport:
                req.transport.close()
            return web.json_response({}, status=503)
        self.faults[req.method + "slow"] += 1
        await asyncio.sleep(self.rng.uniform(0.5, 6.5))
        return await self.peer.http(req)

    async def start(self) -> Process:
        self.mode("success")
        proc = await asyncio.create_subprocess_exec(
            str(CLI),
            "serve",
            str(self.config),
            stdin=PIPE,
            env={**os.environ, "PEER_CONTROL": str(self.root), "PYTHONPATH": str(self.root)},
        )
        assert proc.stdin
        proc.stdin.write(b"loopback\n")
        proc.stdin.close()
        return proc

    async def status(self, ready: Callable[[View], bool], limit: float = 20) -> View:
        async with asyncio.timeout(limit):
            while True:
                response = await self.reply("status", os.urandom(16).hex(), {})
                if response.state == "done":
                    view = View.model_validate(response.result)
                    if ready(view):
                        return view
                await asyncio.sleep(0.05)

    async def say(self, *, live: bool) -> None:
        self.sequence += self.rng.randint(1, 3)
        room = self.rng.choice((ROOT, UNKNOWN, ERROR, THREAD))
        uid = str(FIRST + self.sequence)
        msg = row(room, uid, f"q{self.sequence}")
        self.peer.net.messages[room].insert(0, msg)
        self.inputs.append((room, uid))
        if live:
            with suppress(ConnectionError):
                await self.peer.emit(self.ws, "MESSAGE_CREATE", {**msg, "guild_id": GUILD})

    async def gap(self) -> None:
        _ = await self.ws.close()
        for _ in range(self.rng.randint(1, 3)):
            await self.say(live=False)
        if self.rng.random() < 0.6:
            room, uid = self.inputs[-1]
            history = self.peer.net.messages[room]
            history.remove(next(m for m in history if m["id"] == uid))
            self.deleted.add(uid)
        self.ws = await asyncio.wait_for(self.peer.sockets.get(), 60)

    def admission(self, number: str) -> tuple[str, bool, bool]:
        uri = (self.root / "state" / "gate.db").as_uri() + "?mode=ro"
        with closing(sqlite3.connect(uri, uri=True)) as db:
            cursor = db.execute(
                """SELECT generation, EXISTS(SELECT 1 FROM grant JOIN accepting USING(generation)),
                          EXISTS(SELECT 1 FROM operator_request WHERE number=?)
                   FROM grant""",
                (number,),
            )
            return TypeAdapter(tuple[str, bool, bool]).validate_python(cursor.fetchone())

    async def transfer(self, step: int) -> None:
        side = (await self.status(lambda _: True)).side
        number = f"transfer-{step}"
        before, accepting, exists = self.admission(number)
        assert not exists
        proc = await asyncio.create_subprocess_exec(
            str(CLI),
            "ask",
            str(self.config),
            number,
            "transfer",
            stdin=PIPE,
            stdout=PIPE,
            stderr=PIPE,
        )
        out, err = await proc.communicate(json.dumps({"side": side}).encode())
        after, open_now, recorded = self.admission(number)
        if proc.returncode == 0:
            receipt = Reply.model_validate_json(out)
            assert recorded
            assert receipt.number == number
            assert receipt.state in {"pending", "done"}
            self.transfers[number] = receipt.state
        else:
            # A handoff can seal the old writer between status and submission.
            assert proc.returncode == 1, err
            assert err.strip() == b"Invalid or conflicting request", err
            assert not out
            assert not recorded
            assert not accepting or not open_now or before != after, (before, after)
            self.transfers[number] = "closed" if before == after else "changed"

    async def step(self, step: int, request: str, part: str) -> bool:
        await self.say(live=True)
        await asyncio.sleep(self.rng.uniform(0.05, 1.2))
        event = self.rng.operation(abrupt=self.seed > 20)
        if event == "edit":
            i = len(self.edits)
            self.edits.append(f"v{self.seed}-{i}")
            _ = await self.ask("edit", number=f"e{i}", part=part, content=self.edits[-1] + " \n")
        elif event == "alarm":
            _ = await self.ask(
                "schedule",
                request=request,
                kind="timer",
                key=f"a{step}",
                destination="room",
                note=f"alarm{step}",
                due=int(time()),
            )
        elif event == "gap":
            await self.gap()
        elif event == "transfer":
            await self.transfer(step)
        return event == "restart"

    async def exercise(self) -> None:
        proc = await self.start()
        try:
            self.ws = await asyncio.wait_for(self.peer.sockets.get(), 25)
            view = await self.status(lambda v: REF in posted(v))
            request = view.identity(REF)[0]
            part, message = view.publication(request)
            self.inject = True
            for step in range(36):
                if await self.step(step, request, part):
                    assert proc.returncode is None
                    if self.seed > 20:
                        proc.kill()
                    else:
                        proc.terminate()
                    assert await asyncio.wait_for(proc.wait(), 130) == (-9 if self.seed > 20 else 0)
                    for _ in range(2):
                        await self.say(live=False)
                    proc = await self.start()
                    self.ws = await asyncio.wait_for(self.peer.sockets.get(), 60)
                assert proc.returncode is None
            self.inject = False
            await self.audit(message)
        finally:
            if proc.returncode is None:
                proc.terminate()
                assert await asyncio.wait_for(proc.wait(), 20) == 0

    async def audit(self, message: str) -> None:
        expected = {uid for _, uid in self.inputs} - self.deleted
        _ = await self.status(lambda v: expected <= posted(v) and all(p[3] for p in v.parts), 70)
        # Leave a second observation window for delayed duplicate posts.
        await asyncio.sleep(16)
        replies: Counter[str] = Counter()
        alarms: Counter[str] = Counter()
        wrong: list[tuple[str, str]] = []
        visible = None
        view = await self.status(lambda _: True)
        calls = {c[5] for c in view.calls}
        auxiliary = {p[3] for p in view.parts if p[2] not in calls}
        for room, history in self.peer.net.messages.items():
            for item in history:
                msg = Message.model_validate(item)
                if msg.author["id"] != BOT:
                    continue
                ref = str((msg.message_reference or {}).get("message_id"))
                if msg.id not in auxiliary:
                    replies[ref] += 1
                if (room, ref) not in self.inputs and (room, ref) != (ROOT, REF):
                    wrong.append((room, msg.id))
                if room == ROOT and msg.id == message:
                    visible = msg.content
                if room == ROOT and msg.content.startswith("alarm"):
                    alarms[msg.content] += 1
        errors = {
            "missing": sorted(expected - replies.keys()),
            "duplicates": [u for u, count in replies.items() if u != REF and count > 1],
            "deleted": sorted(self.deleted.intersection(replies)),
            "wrong": wrong,
            "alarm_duplicates": [key for key, count in alarms.items() if count > 1],
            "unposted": [p[1] for p in view.parts if not p[3]],
        }
        result = {
            "seed": self.seed,
            "messages": len(expected),
            "gone": len(self.deleted),
            "faults": self.faults,
            "transfers": self.transfers,
            "last_edit": self.edits[-1:],
            "visible": visible,
            "errors": errors,
        }
        _ = sys.stdout.write(json.dumps(result) + "\n")
        assert not any(errors.values()), errors
        assert not self.edits or visible == self.edits[-1]


def posted(view: View) -> set[str]:
    answers = {p[2] for p in view.parts if p[3]}
    return {c[4] for c in view.calls if c[4] and c[5] in answers}


async def main(case: str) -> None:
    if case not in {f"s{i}" for i in range(1, 41)}:
        reason = "Expected a seed from s1 through s40"
        raise SystemExit(reason)
    with TemporaryDirectory() as directory:
        scenario = Scenario(Path(directory), int(case[1:]))
        app = web.Application()
        _ = app.router.add_get("/gateway", scenario.peer.gateway)
        _ = app.router.add_route("*", "/api/v10/{tail:.*}", scenario.http)
        async with TestServer(app, host="127.0.0.1") as server, asyncio.timeout(145):
            files(scenario.root, server)
            await scenario.exercise()


if __name__ == "__main__":
    asyncio.run(main(sys.argv[1]))
