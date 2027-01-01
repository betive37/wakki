"""Exercise the real SDK and HTTP clients against loopback servers, never a bot."""

import asyncio
import json
import socket
import sqlite3
from contextlib import closing
from pathlib import Path
from time import time
from typing import Final

import httpx2
import pytest
from aiohttp import WSMessageTypeError, web
from aiohttp.test_utils import TestServer
from discord.gateway import DiscordWebSocket
from discord.http import Route
from pydantic import JsonValue, TypeAdapter

from wakki_core import service
from wakki_core.agenda import Alarm
from wakki_core.domain import Address
from wakki_core.engine import Engine
from wakki_core.gateway import Dispatch
from wakki_core.intake import Intake
from wakki_core.operator import Operator
from wakki_core.service import Settings, serve
from wakki_core.store import ledger
from wakki_core.transport import Channels
from wakki_core.trial import request, trial

from .peer import BOT, REF, ROOT, THREAD, Network, row
from .test_discord import ACCESS
from .test_engine import EXE, POLICY, launch, recorded
from .traffic import FIRST, GUILD, OWNER

_FRAME = TypeAdapter(dict[str, JsonValue])
_USER: Final = {"id": BOT, "username": "peer", "avatar": None, "discriminator": "0", "bot": True}


def sdk_reply(body: object) -> web.Response:
    return web.Response(body=json.dumps(body).encode(), content_type="application/json")


class LocalDiscord:
    def __init__(self) -> None:
        self.net: Final = Network()
        self.net.page = 100
        self.net.window = (5, 5.0)
        self.sockets: Final = asyncio.Queue[web.WebSocketResponse]()
        self.replies: Final = asyncio.Queue[tuple[str, str]]()
        self.seq: int = 0

    async def emit(self, ws: web.WebSocketResponse, kind: str, data: object) -> None:
        self.seq += 1
        await ws.send_json({"op": 0, "s": self.seq, "t": kind, "d": data})

    async def gateway(self, req: web.Request) -> web.WebSocketResponse:
        ws = web.WebSocketResponse()
        _ = await ws.prepare(req)
        await ws.send_json({"op": 10, "d": {"heartbeat_interval": 30000}})
        while not ws.closed:
            try:
                raw = await ws.receive_str()
            except WSMessageTypeError:
                break
            event = _FRAME.validate_json(raw)
            if event["op"] == 1:
                await ws.send_json({"op": 11, "d": None})
            elif event["op"] == 6:
                await self.emit(ws, "RESUMED", {})
                self.sockets.put_nowait(ws)
            elif event["op"] == 2:
                await self.emit(
                    ws,
                    "READY",
                    {
                        "v": 10,
                        "user": _USER,
                        "guilds": [],
                        "session_id": "loopback",
                        "application": {"id": BOT, "flags": 0},
                        "resume_gateway_url": str(req.url.with_scheme("ws")),
                    },
                )
                self.sockets.put_nowait(ws)
        return ws

    async def http(self, req: web.Request) -> web.Response:
        path = req.match_info["tail"]
        if path == "users/@me":
            return sdk_reply(_USER)
        if path == "oauth2/applications/@me":
            return sdk_reply(
                {
                    "id": BOT,
                    "name": "local",
                    "icon": None,
                    "description": "",
                    "owner": _USER,
                    "bot_public": False,
                    "bot_require_code_grant": False,
                    "verify_key": "00",
                    "flags": 0,
                }
            )
        request = httpx2.Request(
            req.method,
            str(req.url),
            content=await req.read(),
            headers={"content-type": req.headers.get("content-type", "")},
        )
        response = self.net.request(request)
        if req.method == "POST" and path.endswith("/messages") and response.is_success:
            payload = self.net.sent[-1]
            if "message_reference" in payload:
                ref = _FRAME.validate_python(payload["message_reference"])
                self.replies.put_nowait((path.split("/")[1], str(ref["message_id"])))
        return web.Response(
            body=response.content, status=response.status_code, content_type="application/json"
        )


def config(root: Path) -> Settings:
    path = root / "wakki.toml"
    _ = path.write_text(
        f"""root = "{root}/state"
runner = "{EXE}"
profile = "general"
bot = "{BOT}"
after = "0"
[access]
owner = "{OWNER}"
guild = "{GUILD}"
rooms = ["{ROOT}"]
""",
        encoding="utf-8",
    )
    return Settings.load(path)


def test_check_rejects_future_active_ledger_without_modifying_it(tmp_path: Path) -> None:
    settings = config(tmp_path)
    with trial(settings.root, ACCESS) as gate:
        _, path, _ = gate.current()
    with closing(sqlite3.connect(path)) as db:
        _ = db.execute("PRAGMA user_version=999")
    before = path.read_bytes()
    with pytest.raises(SystemExit, match="Unsupported ledger version 999"):
        service.command(["check", str(tmp_path / "wakki.toml")])
    assert path.read_bytes() == before


def loopback_only(patch: pytest.MonkeyPatch) -> None:
    resolve = socket.getaddrinfo

    def local_only(host: str, port: int, *args: int) -> object:
        assert host == "127.0.0.1"
        return resolve(host, port, *args)

    patch.setattr(socket, "getaddrinfo", local_only)


async def exercise(root: Path, patch: pytest.MonkeyPatch) -> None:
    peer = LocalDiscord()
    app = web.Application()
    _ = app.router.add_get("/gateway", peer.gateway)
    _ = app.router.add_route("*", "/api/v10/{tail:.*}", peer.http)
    settings = config(root)
    assert not settings.root.exists()
    async with TestServer(app, host="127.0.0.1") as server, asyncio.timeout(35):
        loopback_only(patch)
        base = str(server.make_url("/api/v10"))
        patch.setattr(service, "API", base + "/")
        patch.setattr(service, "GRACE", 0)
        patch.setattr(Route, "BASE", base)
        patch.setattr(
            DiscordWebSocket, "DEFAULT_GATEWAY", server.make_url("/gateway").with_scheme("ws")
        )
        patch.setenv("PEER_BEHAVIOR", "transfer_once")
        stop = asyncio.Event()
        async with asyncio.TaskGroup() as group:
            _ = group.create_task(serve(settings, "loopback", stop))
            ws = await peer.sockets.get()
            assert await peer.replies.get() == (ROOT, REF)
            live = row(ROOT, str(FIRST + 2))
            await peer.emit(
                ws,
                "MESSAGE_CREATE",
                {**live, "guild_id": GUILD, "author": {"id": BOT, "bot": True}},
            )
            await peer.emit(
                ws, "MESSAGE_CREATE", {**live, "guild_id": GUILD, "author": {"id": GUILD}}
            )
            peer.net.messages[ROOT].insert(0, live)
            for _ in range(2):
                await peer.emit(ws, "MESSAGE_CREATE", {**live, "guild_id": GUILD})
            assert await peer.replies.get() == (ROOT, str(FIRST + 2))
            new = row(THREAD, str(FIRST + 3))
            peer.net.messages[THREAD] = [new]
            peer.net.archived = False
            await peer.emit(ws, "THREAD_CREATE", peer.net.channel(THREAD))
            await peer.emit(ws, "MESSAGE_CREATE", {**new, "guild_id": GUILD})
            assert await peer.replies.get() == (THREAD, str(FIRST + 3))
            stop.set()
        patch.setenv("PEER_BEHAVIOR", "success")
        peer.net.messages[ROOT].insert(0, row(ROOT, str(FIRST + 4)))
        stop = asyncio.Event()
        async with asyncio.TaskGroup() as group:
            _ = group.create_task(serve(settings, "loopback", stop))
            assert await peer.replies.get() == (ROOT, str(FIRST + 4))
            stop.set()
    assert len(peer.net.sent) == 4
    assert peer.replies.empty()
    with closing(sqlite3.connect(settings.root / "gate.db")) as db:
        [(side, generation)] = TypeAdapter(list[tuple[str, str]]).validate_python(
            db.execute("SELECT side,generation FROM grant WHERE phase='open'").fetchall()
        )
        assert side == "green"
    with closing(sqlite3.connect(settings.root / generation)) as db:
        assert db.execute(
            "SELECT count(*) FROM dispatch WHERE previous IS NOT NULL"
        ).fetchone() == (1,)
        assert db.execute("SELECT count(*) FROM policy").fetchone() == (2,)
        assert db.execute("SELECT count(*) FROM pending").fetchone() == (0,)


def test_real_gateway_http_and_runner(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    asyncio.run(exercise(tmp_path, monkeypatch))


def test_one_operator_resumption_with_private_receipt(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    settings = config(tmp_path)

    async def recover() -> None:
        with trial(settings.root, ACCESS) as gate, gate.writer("blue", POLICY) as hub:
            with Network().client() as client:
                Intake(hub, Channels(client, ACCESS, BOT), after="0").recover()
            monkeypatch.setenv("PEER_BEHAVIOR", "error")
            engine = Engine(hub, gate.sessions, EXE)
            job = await launch(engine)
            assert hub.schedule(
                Alarm(
                    key="private",
                    request=job.identity.request,
                    kind="promise",
                    destination="lead",
                    due=123,
                    note="lead only",
                )
            )
            assert hub.fire(124) == 2
            pending = list(hub.private_pending())
            assert len(pending) == 2
            number, body = pending[0]
            with gate.control as db:
                _ = db.execute(
                    "INSERT INTO mailbox VALUES (?,json_set(?,'$.content','Earlier wording'))",
                    (number, body),
                )
            gate.notify(hub)
            assert not list(hub.private_pending())
            gate.notify(hub)
            assert gate.control.execute("SELECT count(*) FROM mailbox").fetchone() == (2,)
            assert gate.control.execute(
                "SELECT body->>'$.content' FROM mailbox WHERE number=?", (number,)
            ).fetchone() == ("Earlier wording",)
            assert not list(gate.receiver.history())
            assert hub.deliver(gate.receiver) == 1
            [failure] = gate.receiver.history()
            assert failure.post.source == job.letter.source
            assert failure.post.body == "I couldn't verify the final answer."
            for _ in range(2):
                service.command(["resume", str(tmp_path / "wakki.toml"), job.identity.call])
            with Network().client() as client:
                Operator(Channels(client, ACCESS, BOT), "work", None, checking=False).consume(
                    gate, hub
                )
            assert hub.continuation(job.identity.request) == job.identity.call
            monkeypatch.setenv("PEER_BEHAVIOR", "success")
            follow = await launch(engine)
            assert follow.identity.request == job.identity.request
            assert follow.identity.call != job.identity.call
            assert hub.deliver(gate.receiver) == 1
            assert [r.post.body for r in gate.receiver.history()] == [
                failure.post.body,
                "private-test-result",
            ]

    asyncio.run(recover())


def test_history_recovers_after_transfer_and_owner_closes_decision(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    net = Network()
    due = int(time()) + 300

    async def cross() -> None:
        with net.client() as client, trial(tmp_path, ACCESS) as gate:
            api = Channels(client, ACCESS, BOT)
            with gate.writer("blue", POLICY) as hub:
                intake = Intake(hub, api, after="0")
                intake.recover()
                intake.recover()
                monkeypatch.setenv("PEER_BEHAVIOR", "wait")
                engine = Engine(hub, gate.sessions, EXE)
                job = await engine.assign()
                assert job is not None
                old = job.identity
                while hub.issued(old.call) is None:
                    assert await engine.step(5)
                assert hub.schedule(
                    Alarm(
                        key="cross",
                        request=old.request,
                        kind="promise",
                        destination="room",
                        due=due,
                        note="return",
                    )
                )
                assert request(tmp_path, "blue")
                assert await engine.quiesce(0)
                assert hub.continuation(old.request) == old.call
            monkeypatch.setenv("PEER_BEHAVIOR", "success")
            assert await gate.operate("blue", POLICY, EXE, transfer=False) == "green"
            assert len(recorded(gate.sessions, job)) == 2
            [receipt] = list(gate.receiver.history())
            assert isinstance(receipt.post.source, Address)
            assert receipt.post.source.message == REF
            proof = receipt.post.source.model_copy(update={"message": receipt.message})
            part = receipt.post.part
            with gate.writer("green", POLICY) as hub:
                assert hub.fulfill("cross", proof)
                assert hub.question(part)
                assert not hub.resolve(part, receipt.post.source, by=old.work)
                evidence = proof.model_copy(update={"message": str(int(receipt.message) + 1)})
                live = row(ROOT, evidence.message, "그렇게 하자")
                net.messages[ROOT].insert(0, live)
                intake = Intake(hub, api, after="0")
                for _ in range(2):
                    Dispatch(op=0, t="MESSAGE_CREATE", d={**live, "guild_id": GUILD}).deliver(
                        intake.event
                    )
                assert hub.resolve(part, evidence, by=old.work)
                assert not hub.resolve(part, evidence, by=old.work)
        with trial(tmp_path, ACCESS) as gate, gate.writer("green", POLICY) as hub:
            assert not list(hub.decisions())
            assert hub.obligation("cross") == (False, part)
            assert hub.fire(due + 1) == 0
            assert hub.deliver(gate.receiver) == 0
            assert len(list(gate.receiver.history())) == 1

    asyncio.run(cross())


def test_policy_mandatory_at_commit(tmp_path: Path) -> None:
    path = tmp_path / "state.db"
    with Network().client() as client, ledger(path) as hub:
        Intake(hub, Channels(client, ACCESS, BOT), after="0").recover()
        job = hub.claim()
        assert job is not None
        assert job.identity.model == POLICY.models[0]
    with closing(sqlite3.connect(path)) as db, db:
        with pytest.raises(sqlite3.IntegrityError, match="cannot be removed"):
            _ = db.execute("DELETE FROM policy")
        _ = db.execute(
            """INSERT INTO work(work_id,session_id,service,space,room,conversation)
            VALUES ('x','y','discord','1','2','2')"""
        )
        with pytest.raises(sqlite3.IntegrityError, match="needs a policy"):
            _ = db.execute(
                "INSERT INTO request(request_id,session_id,letter) VALUES ('z','y','{}')"
            )
