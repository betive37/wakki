"""Exercise the installed console and a separate service, never a ledger handle."""

import asyncio
import json
import os
import sys
from asyncio.subprocess import PIPE
from collections.abc import AsyncGenerator, Callable
from contextlib import asynccontextmanager
from pathlib import Path
from time import monotonic, time
from typing import Final, TypedDict
from uuid import uuid4

import pytest
from aiohttp import web
from aiohttp.test_utils import BaseTestServer, TestServer
from pydantic import BaseModel, JsonValue, TypeAdapter
from typing_extensions import override

from .peer import BOT, REF, ROOT, THREAD, row
from .test_engine import EXE
from .test_service import LocalDiscord
from .traffic import FIRST, GUILD, OWNER, ROOMS

CLI: Final = Path(sys.executable).with_name("wakki")
UNKNOWN, ERROR = ROOMS[1:3]
BAD: Final = str(FIRST + 6)
FAILED: Final = str(FIRST + 7)
FOLLOW: Final = str(FIRST + 3000)
LONG: Final = str(FIRST + 4000)
NEW: Final = str(FIRST + 5000)
FINAL: Final = str(FIRST + 6000)
_STATES: Final = ("online", "offline", "draining", "unknown")


class AlarmInput(TypedDict):
    request: str
    kind: str
    destination: str
    note: str
    due: int


class Reply(BaseModel):
    number: str
    state: str
    result: JsonValue = None


class ComponentRow(BaseModel):
    type: int
    components: list[dict[str, JsonValue]]


class View(BaseModel):
    side: str
    phase: str
    online: bool
    draining: bool
    calls: list[
        tuple[str, str, str, str, str | None, str | None, str | None, str | None, str | None]
    ]
    parts: list[tuple[str, str, str, str | None, int, int, float]]
    cards: list[dict[str, JsonValue]]
    clicks: list[tuple[str, str, str]]

    def identity(self, message: str) -> tuple[str, str, str]:
        first = next(c for c in self.calls if c[4] == message and c[6] != "replaced")
        assert first[5]
        return first[0], first[1], first[5]

    def publication(self, request: str) -> tuple[str, str]:
        post = next(p for p in self.parts if p[0] == request)
        assert post[3]
        return post[1], post[3]


class Discord(LocalDiscord):
    def __init__(self) -> None:
        super().__init__()
        self.net.messages.update({ERROR: [], UNKNOWN: []})
        self.allow: Final = asyncio.Event()
        self.allow.set()
        self.ambiguous: bool = True
        self.limited: bool = True
        self.reads: list[float] = []
        self.fail_history: bool = False
        self.history_limits: int = 0

    @override
    async def gateway(self, req: web.Request) -> web.WebSocketResponse:
        _ = await self.allow.wait()
        return await super().gateway(req)

    @override
    async def http(self, req: web.Request) -> web.Response:
        path = req.match_info["tail"]
        if path == f"channels/{ERROR}/messages" and self.fail_history and req.method == "GET":
            self.history_limits += 1
            return web.json_response({"retry_after": 2}, status=429)
        if path == f"channels/{UNKNOWN}/messages" and self.ambiguous:
            if req.method == "POST":
                _ = await super().http(req)
                return web.json_response({}, status=503)
            if len(self.net.messages[UNKNOWN]) > 1:
                self.reads.append(monotonic())
                if self.limited:
                    self.limited = False
                    return web.json_response({"retry_after": 2}, status=429)
                return web.json_response({}, status=503)
        return await super().http(req)


def files(root: Path, server: BaseTestServer) -> None:
    # Only transport addresses are redirected. Deny any connection outside the loopback peer.
    api = str(server.make_url("/api/v10"))
    ws = str(server.make_url("/gateway").with_scheme("ws"))
    _ = (root / "sitecustomize.py").write_text(
        f"""import os, socket, sys
if os.path.basename(sys.argv[0]) == "wakki":
    import yarl
    from discord.http import Route
    from discord.gateway import DiscordWebSocket
    from wakki_core import service
    def local(event,args):
        if event == "socket.connect" and isinstance(args[1], tuple) and args[1][0] != "127.0.0.1":
            raise PermissionError("not a loopback address")
    sys.addaudithook(local)
    Route.BASE = {api!r}
    DiscordWebSocket.DEFAULT_GATEWAY = yarl.URL({ws!r})
    service.API = Route.BASE + "/"
""",
        encoding="utf-8",
    )
    for name, body in [
        ("checker", "cat >/dev/null; exit 7"),
        ("executor", f'echo "$@" >> "{root}/launches"; exit 0'),
    ]:
        exe = root / name
        _ = exe.write_text("#!/bin/sh\n" + body + "\n", encoding="utf-8")
        exe.chmod(0o700)
    _ = (root / "wakki.toml").write_text(
        f"""root = "state"
runner = "{EXE}"
profile = "general"
checker = "checker"
executor = "executor"
bot = "{BOT}"
after = "0"
[access]
owner = "{OWNER}"
guild = "{GUILD}"
rooms = ["{ROOT}","{UNKNOWN}","{ERROR}"]
""",
        encoding="utf-8",
    )
    os.mkfifo(root / "proceed")


class Harness:
    def __init__(self, root: Path, state: str) -> None:
        self.root: Final = root
        self.state: Final = state
        self.peer: Final = Discord()
        self.ws: web.WebSocketResponse = web.WebSocketResponse()
        self.config: Final = root / "wakki.toml"
        self.decision: dict[str, object] = {}
        self.proof: dict[int, str] = {}

    def mode(self, value: str) -> None:
        _ = (self.root / "mode").write_text(value, encoding="utf-8")

    @asynccontextmanager
    async def running(self, *, crash: bool = False) -> AsyncGenerator[None]:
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
        try:
            self.ws = await asyncio.wait_for(self.peer.sockets.get(), 12)
            yield
        finally:
            self.peer.allow.set()
            if (self.root / "seen").exists():
                await self.release()
            if proc.returncode is None:
                if crash:
                    proc.kill()
                else:
                    proc.terminate()
            assert await asyncio.wait_for(proc.wait(), 14) == (-9 if crash else 0)

    async def release(self) -> None:
        self.mode("success")
        (self.root / "seen").unlink()
        _ = await asyncio.to_thread(
            (self.root / "proceed").write_text, "continue", encoding="utf-8"
        )

    async def reply(self, op: str, key: str, args: dict[str, object]) -> Reply:
        proc = await asyncio.create_subprocess_exec(
            str(CLI), "ask", str(self.config), key, op, stdin=PIPE, stdout=PIPE
        )
        out, _ = await proc.communicate(json.dumps(args).encode())
        assert proc.returncode == 0, (op, out)
        reply = Reply.model_validate_json(out)
        assert reply.number == key
        return reply

    async def ask(self, op: str, *, number: str = "", **args: object) -> JsonValue:
        reply = await self.reply(op, number or uuid4().hex, args)
        assert reply.state != "rejected", (op, reply)
        return reply.result if reply.state == "done" else "pending"

    async def view(self) -> View:
        return View.model_validate(await self.ask("status"))

    async def until(self, test: Callable[[View], bool]) -> View:
        async with asyncio.timeout(18):
            while True:
                status = await self.view()
                if test(status):
                    return status

    async def emit(self, room: str, uid: str, body: str = "normal") -> None:
        msg = row(room, uid, body)
        self.peer.net.messages[room].insert(0, msg)
        await self.peer.emit(self.ws, "MESSAGE_CREATE", {**msg, "guild_id": GUILD})

    async def posted(self, room: str, uid: str) -> None:
        assert await asyncio.wait_for(self.peer.replies.get(), 12) == (room, uid)

    async def blocked(self, mode: str, uid: str) -> None:
        self.mode(mode)
        await self.emit(ROOT, uid)
        _ = await self.until(
            lambda v: (self.root / "seen").exists() and any(c[4] == uid for c in v.calls)
        )

    async def setup(self) -> View:
        await self.posted(ROOT, REF)
        await self.emit(ROOT, FOLLOW, "후속")
        await self.posted(ROOT, FOLLOW)
        await self.emit(UNKNOWN, BAD)
        await self.posted(UNKNOWN, BAD)
        self.mode("unsettled")
        await self.emit(ERROR, FAILED)
        async with asyncio.timeout(16):
            while True:
                notices = str(await self.ask("alerts"))
                if (
                    "unknown:" in notices
                    and "settlement unconfirmed" in notices
                    and len(self.peer.reads) >= 2
                ):
                    break
        assert len(self.peer.reads) > 1
        assert self.peer.reads[1] - self.peer.reads[0] >= 1.9
        if self.state != "unknown":
            initial = await self.view()
            request, work, _ = initial.identity(BAD)
            key = next(p[1] for p in initial.parts if p[0] == request)
            assert await self.ask("shelve", work=work, part=key) is True
        await self.blocked("barrier", LONG)
        self.mode("success")
        if self.state == "offline":
            self.peer.allow.clear()
            await self.ws.send_json({"op": 7, "d": None})
            _ = await self.until(lambda v: not v.online)
        elif self.state == "draining":
            assert await self.ask("transfer", side="blue") is True
            _ = await self.until(lambda v: v.draining)
        view = await self.view()
        assert view.online == (self.state != "offline")
        assert view.draining == (self.state == "draining")
        request, _, _ = view.identity(BAD)
        [issue] = [p for p in view.parts if p[0] == request]
        assert issue[3] is None
        assert bool(issue[5]) == (self.state != "unknown")
        self.proof[1] = (
            f"serve online={view.online} draining={view.draining} unresolved active={not issue[5]}"
        )
        return view

    async def agenda(self, view: View) -> None:
        req, work, call = view.identity(REF)
        part, posted = view.publication(req)
        address = {"service": "discord", "space": GUILD, "room": ROOT}
        settings: AlarmInput = {
            "kind": "promise",
            "request": req,
            "destination": "room",
            "note": "deadline",
            "due": int(time()) + 300,
        }
        assert await self.ask("schedule", key="early", **settings) is True
        assert await self.ask("fulfill", key="early", proof={**address, "message": posted}) is True
        assert await self.ask("obligation", key="early") == [False, part]
        assert await self.ask("schedule", key="withdraw", **settings) is True
        assert await self.ask("cancel", key="withdraw") is True
        assert await self.ask("obligation", key="withdraw") == [True, None]
        assert await self.ask("schedule", key="cross", **settings) is True
        settings["due"] = int(time())
        assert await self.ask("schedule", key="due", **settings) is True
        settings.update(kind="timer", destination="lead", note="private-timer")
        assert await self.ask("schedule", key="timer", **settings) is True
        self.proof[7] = "early=fulfilled; withdraw=cancelled; due=accepted; timer=accepted"
        assert await self.ask("question", part=part) is True
        assert posted in str(await self.ask("decisions"))
        # A disconnected or retiring writer cannot read the evidence, so it keeps the request.
        waiting = self.state in ("offline", "draining")
        self.decision = {"part": part, "proof": {**address, "message": FOLLOW}, "by": work}
        assert await self.ask("resolve", number="decide", **self.decision) == (
            "pending" if waiting else True
        )
        listed = str(await self.ask("decisions"))
        assert (posted in listed) == waiting
        if self.state == "offline":
            assert "checking" in listed
        self.proof[8] = f"posted={posted} evidence={FOLLOW}; waiting={waiting}"
        assert (
            await self.ask(
                "submit", call=call, check_id="verify", exit_code=1, evidence="private-check"
            )
            is True
        )

    async def reports(self, view: View) -> None:
        _, work, call = view.identity(LONG)
        assert await self.ask("inspect", work=work, enabled=True) is True
        assert await self.ask(
            "configure",
            work=work,
            policy={"models": [next(c[7] for c in view.calls if c[5] == call)]},
        )
        report = {
            "call": call,
            "event": "progress",
            "content": f"visible <@{OWNER}> <@777>",
            "needs": "owner",
            "buttons": ["go"],
            "files": [{"name": "sample.txt", "data": "d2Fra2k="}],
        }
        first = await self.ask("progress", number="live", **report)
        assert first
        assert first == await self.ask("progress", number="live", **report)
        assert await self.ask(
            "progress", call=call, event="private", needs="lead", content="only-lead"
        )
        alerts = str(await self.ask("alerts"))
        assert all(
            term in alerts for term in ("private-timer", "private-check", "only-lead", "unknown:")
        )
        self.proof[13] = "alerts: private-timer,private-check,only-lead,unknown"
        self.proof[5] = "runner hold + unknown publication privately reported"
        self.proof[9] = f"progress receipt reused={first}; private=1"
        live = await self.view()
        assert live.online == view.online
        assert live.draining == view.draining
        assert any(c[5] == call and c[6] == "running" for c in live.calls)
        assert live.cards
        assert live.parts
        self.proof[6] = f"{len(live.cards)} cards, {len(live.calls)} calls, {len(live.parts)} parts"
        visible = sum("visible" in str(p["content"]) for p in self.peer.net.sent)
        assert visible == int(view.online and not view.draining)
        self.proof[9] += f"; public before reconnect/transfer={visible}"
        if not view.online:
            assert "due: deadline passed while offline" in alerts
            async with asyncio.timeout(35):
                while f"discord:{GUILD}:{ROOT} check history from" not in alerts:
                    alerts = str(await self.ask("alerts"))
            self.proof[5] += "; 30s gap alert while offline"
        target = {
            "call": call,
            "server": "local",
            "argv": ["test", "run"],
            "folder": str(self.root),
        }
        expected = "pending" if self.state in ("offline", "draining") else 0
        assert await self.ask("remote", number="external", **target) == expected
        if expected == "pending":
            assert not (self.root / "launches").exists()
        self.proof[14] = f"remote={expected}"

    async def recovery(self, view: View) -> None:
        request, work, _ = view.identity(BAD)
        key = next(p[1] for p in view.parts if p[0] == request)
        if self.state != "unknown":
            assert await self.ask("release", work=work, part=key) is True
        assert await self.ask("shelve", work=work, part=key) is True
        assert any(p[1] == key and p[5] for p in (await self.view()).parts)
        assert await self.ask("release", work=work, part=key) is True
        self.proof[12] = "shelve=1 release=1"
        _, _, failed = view.identity(FAILED)
        resume = await self.ask("resume", number="continue", call=failed)
        # The invalid event requires a fresh scan. A draining writer cannot start it.
        assert resume == ("pending" if self.state in ("offline", "draining") else True)
        self.proof[11] = f"resume={resume}"
        if self.state != "draining":
            assert await self.ask("transfer", side="blue") is True
        else:
            assert await self.ask("transfer", side="blue") is False
        assert (await self.view()).draining
        self.proof[15] = "transfer pending, side=blue"
        if self.state == "offline":
            assert not any(p["content"] == "deadline" for p in self.peer.net.sent)
            self.peer.fail_history = True
            self.peer.allow.set()
            self.ws = await asyncio.wait_for(self.peer.sockets.get(), 20)
            _ = await self.until(lambda v: v.online)
            assert self.peer.history_limits == 0
        await self.release()
        if self.state == "offline":
            _ = await self.until(lambda v: v.side == "green" and self.peer.history_limits > 0)
            self.proof[11] += f"; history 429={self.peer.history_limits}"
            self.peer.fail_history = False
        latest = await self.until(
            lambda v: (
                v.side == "green" and any(c[8] == failed and c[6] == "answered" for c in v.calls)
            )
        )
        assert sum(c[8] == failed for c in latest.calls) == 1
        assert await self.ask("resume", number="continue", call=failed) is True
        _, _, original = view.identity(LONG)
        assert (
            await self.ask(
                "remote",
                number="external",
                call=original,
                folder=str(self.root),
                server="local",
                argv=["test", "run"],
            )
            == 0
        )
        assert (self.root / "launches").read_text(encoding="utf-8").splitlines() == [
            "run --server local -- test run"
        ]
        self.proof[14] += "; exit=0 launches=1"
        self.proof[11] += "; continuations=1"
        self.proof[15] += "; final side=green"
        self.proof[3] = "reserved → dispatched → answered, follow-up=1"
        await self.confirm_unknown(view, key)
        self.proof[12] += "; reconciled=1"

    async def confirm_unknown(self, view: View, key: str) -> None:
        self.peer.ambiguous = False
        history = self.peer.net.messages[UNKNOWN]
        [echo] = [m for m in history if m.get("nonce") == key[:24]]
        assert echo["content"] == "private-test-result"
        await self.peer.emit(self.ws, "MESSAGE_CREATE", {**echo, "guild_id": GUILD})
        _ = await self.until(lambda v: any(p[1] == key and p[3] == echo["id"] for p in v.parts))
        [batch] = [p[2] for p in view.parts if p[1] == key]
        late = f"undelivered:{batch}" in str(await self.ask("alerts"))
        if late:
            _ = await self.until(lambda _: len(history) >= 3)
        warning = "Delivery was delayed or rejected. The message may already have arrived."
        assert [m["content"] for m in history].count(warning) == int(late)
        assert len(history) == 2 + int(late)

    async def cross(self) -> None:
        view = await self.view()
        assert view.side == "green"
        for _ in range(100):
            if await self.ask("resolve", number="decide", **self.decision) is True:
                break
            await asyncio.sleep(0.1)
        assert await self.ask("decisions") == []
        self.proof[8] += "; closed after transfer, open=0"
        view = await self.until(
            lambda v: any(c[4] == "998" and p[2] == c[5] and p[3] for c in v.calls for p in v.parts)
        )
        request, work, _ = view.identity(LONG)
        [follow] = [c for c in view.calls if c[4] == "998" and c[6] == "answered"]
        [original] = [c for c in view.calls if c[4] == LONG and c[6] == "answered"]
        assert follow[0] != request
        assert follow[1:4] == original[1:4]
        [(part, published)] = [(p[1], p[3]) for p in view.parts if p[2] == original[5]]
        [continued] = [p[3] for p in view.parts if p[2] == follow[5]]
        assert published
        assert continued != published
        replies = [
            p["id"]
            for p in self.peer.net.messages[ROOT]
            if p.get("content") == "private-test-result"
            and TypeAdapter(dict[str, JsonValue]).validate_python(p["message_reference"])[
                "message_id"
            ]
            == LONG
        ]
        assert len(replies) == 2
        assert set(replies) == {published, continued}
        address = {"service": "discord", "space": GUILD, "room": ROOT}
        assert (
            await self.ask("fulfill", key="cross", proof={**address, "message": published}) is True
        )
        assert await self.ask("obligation", key="cross") == [False, part]
        assert await self.ask("question", part=part) is True
        assert (
            await self.ask("resolve", part=part, proof={**address, "message": REF}, by=work)
            is False
        )
        await self.emit(ROOT, FINAL)
        _ = await self.until(lambda v: any(c[4] == FINAL and c[6] == "answered" for c in v.calls))
        assert (
            await self.ask("resolve", part=part, proof={**address, "message": FINAL}, by=work)
            is True
        )
        assert part not in str(await self.ask("decisions"))
        self.proof[7] += f"; cross=fulfilled by {published}"
        self.proof[8] += f"; after transfer closed by {FINAL}"

    async def verify(self, view: View) -> None:
        peer = self.peer
        alerts = str(await self.ask("alerts"))
        if self.state == "offline":
            assert "due: deadline passed while offline" in alerts
            self.proof[7] += "; late retained"
        assert "check warning" in alerts
        self.proof[10] = "inspector exit=7; warning private, published"
        assert sum(p["content"] == "deadline" for p in peer.net.sent) == 1
        assert not any("private-check" in str(p) or "only-lead" in str(p) for p in peer.net.sent)
        [visible] = [p for p in peer.net.sent if "visible" in str(p["content"])]
        assert visible["allowed_mentions"] == {
            "users": [OWNER],
            "parse": [],
            "roles": [],
            "replied_user": False,
        }
        assert any(b"wakki" in r.content and b"sample.txt" in r.content for r in peer.net.requests)
        [buttons] = TypeAdapter(list[ComponentRow]).validate_python(visible["components"])
        assert buttons.type == 1
        code = buttons.components[0]["custom_id"]
        posted = next(
            p["id"] for p in peer.net.messages[ROOT] if p.get("nonce") == visible["nonce"]
        )
        click = {
            "guild_id": GUILD,
            "channel_id": ROOT,
            "id": "998",
            "token": "offline",
            "type": 3,
            "member": {"user": {"id": OWNER}},
            "message": {"id": posted, "author": {"id": BOT}},
            "data": {"component_type": 2, "custom_id": code},
        }
        await peer.emit(self.ws, "INTERACTION_CREATE", click)
        _ = await self.until(lambda v: any(c[2] == "998" for c in v.clicks))
        req, _, _ = view.identity(REF)
        part, target = view.publication(req)
        assert await self.ask("edit", part=part, content="edited") is True
        assert [p["content"] for p in peer.net.messages[ROOT] if p["id"] == target] == ["edited"]
        self.proof[4] = "file=sample.txt; owner-only mention; edit=true; click=998"
        assert len(view.cards) >= 3
        latest = await self.until(
            lambda v: any(c[4] == NEW and c[6] == "answered" for c in v.calls)
        )
        assert sum(c[4] == NEW and c[6] == "answered" for c in latest.calls) == 1
        self.proof[2] += "; eventual answers=1"

    async def gateway(self) -> None:
        peer = self.peer
        peer.net.messages[THREAD] = [row(THREAD, NEW)]
        if self.state == "offline":
            view = await self.view()
            assert not any(c[4] == NEW for c in view.calls)
            self.proof[2] = "archived thread added while offline; not yet assigned"
            return
        await peer.emit(self.ws, "MESSAGE_CREATE", {"guild_id": GUILD, "id": "broken"})
        peer.net.archived = False
        before = len(peer.net.requests)
        await peer.emit(self.ws, "THREAD_LIST_SYNC", {"threads": [peer.net.channel(THREAD)]})
        phase = "deferred" if self.state == "draining" else "answered"
        if self.state == "draining":
            assert not any(c[4] == NEW for c in (await self.view()).calls)
            assert not peer.net.requests[before:]
        else:
            _ = await self.until(lambda v: any(c[4] == NEW and c[6] == phase for c in v.calls))
        attempts = [r for r in peer.net.requests[before:] if r.url.path.endswith("/" + THREAD)]
        assert len(attempts) <= 1
        self.proof[2] = (
            f"invalid event survived; thread={THREAD}; phase={phase}; channel GET={len(attempts)}"
        )

    @asynccontextmanager
    async def server(self) -> AsyncGenerator[None]:
        app = web.Application()
        _ = app.router.add_get("/gateway", self.peer.gateway)
        _ = app.router.add_route("*", "/api/v10/{tail:.*}", self.peer.http)
        async with TestServer(app, host="127.0.0.1") as server, asyncio.timeout(150):
            files(self.root, server)
            yield

    async def run(self) -> None:
        async with self.server():
            async with self.running():
                view = await self.setup()
                await self.gateway()
                await self.agenda(view)
                await self.reports(view)
                await self.recovery(view)
                await self.verify(view)
                await self.cross()
            assert set(self.proof) == set(range(1, 16))
            _ = sys.stdout.write(
                "SURFACE " + json.dumps([self.state, self.proof], ensure_ascii=False) + "\n"
            )

    async def boundaries(self) -> None:
        async with self.server():
            async with self.running(crash=True):
                await self.posted(ROOT, REF)
                await self.blocked("before", LONG)
                self.peer.net.messages[ROOT][0]["content"] = "corrected-before-dispatch"
                await self.peer.emit(
                    self.ws, "MESSAGE_UPDATE", {"guild_id": GUILD, "id": LONG, "channel_id": ROOT}
                )
                _ = await self.until(
                    lambda _: any(
                        r.url.path.endswith("/messages/" + LONG) for r in self.peer.net.requests
                    )
                )
                await self.release()
                await self.posted(ROOT, LONG)
                assert "corrected-before-dispatch" in str(self.peer.net.sent[-1]["content"])
                view = await self.view()
                assert sum(c[4] == LONG for c in view.calls) == 1
                assert await self.ask("transfer", number="once", side="blue") is True
                _ = await self.until(lambda v: v.side == "green" and v.phase == "activating")
            async with self.running():
                view = await self.view()
                assert view.side == "blue"
                assert "restored the previous version" in str(await self.ask("alerts"))
                assert await self.ask("transfer", number="once", side="blue") is True
                assert (await self.view()).side == "blue"
                await self.emit(ROOT, NEW)
                await self.posted(ROOT, NEW)
                assert len(self.peer.net.sent) == 3

    async def cancel_during_transfer(self) -> None:
        async with self.server(), self.running():
            await self.posted(ROOT, REF)
            await self.blocked("barrier", LONG)
            before = await self.view()
            original, _, call = before.identity(LONG)
            assert await self.ask("transfer", side="blue") is True
            _ = await self.until(lambda v: v.draining)
            await self.peer.emit(
                self.ws, "MESSAGE_DELETE", {"guild_id": GUILD, "channel_id": ROOT, "id": LONG}
            )
            self.peer.allow.clear()
            await self.ws.send_json({"op": 7, "d": None})
            paused = await self.until(lambda v: v.draining and not v.online)
            assert paused.side == "blue"
            assert await self.ask(
                "schedule",
                request=before.identity(REF)[0],
                key="overlap",
                kind="timer",
                due=int(time()),
                note="private-overlap",
                destination="lead",
            )
            assert "private-overlap" in str(await self.ask("alerts"))
            await self.release()
            switched = await self.until(lambda v: v.side == "green")
            assert not switched.online
            assert any(c[5] == call and c[6] == "replaced" for c in switched.calls)
            self.peer.allow.set()
            self.ws = await asyncio.wait_for(self.peer.sockets.get(), 20)
            _ = await self.until(lambda v: v.online)
            await self.emit(ROOT, FINAL)
            await self.posted(ROOT, FINAL)
            assert not any(p[0] == original for p in (await self.view()).parts)
            assert len(self.peer.net.sent) == 2

    async def restart_pending(self) -> None:
        async with self.server():
            async with self.running(crash=True):
                await self.posted(ROOT, REF)
                await self.emit(UNKNOWN, BAD)
                await self.posted(UNKNOWN, BAD)
                old = await self.until(lambda v: any(p[4] and not p[3] and p[6] for p in v.parts))
                request, _, _ = old.identity(BAD)
                [issue] = [p for p in old.parts if p[0] == request]
                assert issue[6] > 0
                assert await self.ask("status", number="read-again")
            self.peer.limited = True
            async with self.running():
                await self.emit(ROOT, NEW)
                await self.posted(ROOT, NEW)
                _ = await self.until(lambda _: not self.peer.limited)
                assert self.peer.reads[1] - self.peer.reads[0] >= 1.9
                assert len(self.peer.net.messages[UNKNOWN]) == 2
                self.peer.ambiguous = False
                _ = await self.until(lambda v: any(p[1] == issue[1] and p[3] for p in v.parts))
                assert len(self.peer.net.messages[UNKNOWN]) == 2
                assert (await self.view()).online
                proc = await asyncio.create_subprocess_exec(
                    str(CLI),
                    "ask",
                    str(self.config),
                    "read-again",
                    "alerts",
                    stdin=PIPE,
                    stdout=PIPE,
                    stderr=PIPE,
                )
                _, error = await proc.communicate(b"{}")
                assert proc.returncode
                assert b"conflicting request" in error


def test_delete_and_disconnect_while_draining(tmp_path: Path) -> None:
    asyncio.run(Harness(tmp_path, "overlap").cancel_during_transfer())


def test_unknown_during_restart(tmp_path: Path) -> None:
    asyncio.run(Harness(tmp_path, "restart").restart_pending())


def test_edit_before_dispatch_and_recover_before_post(tmp_path: Path) -> None:
    asyncio.run(Harness(tmp_path, "boundaries").boundaries())


@pytest.mark.parametrize("state", _STATES)
def test_serve_surface(tmp_path: Path, state: str) -> None:
    asyncio.run(Harness(tmp_path, state).run())
