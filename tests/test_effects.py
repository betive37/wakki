"""Black-box receipt and isolation tests against the installed server command."""

import asyncio
import json
import os
import sqlite3
from contextlib import closing
from pathlib import Path

from wakki_core import requests
from wakki_core.database import Database

from .peer import REF, ROOT
from .test_serve_surface import BAD, ERROR, LONG, UNKNOWN, Harness
from .traffic import GUILD


async def _detached(root: Path) -> None:
    h = Harness(root, "restart")
    async with h.server():
        release = root / "finish"
        launches = root / "launches"
        os.mkfifo(release)
        worker = root / "executor"
        _ = worker.write_text(
            f'#!/bin/sh\necho started >> "{launches}"\nread -r _ < "{release}"\nexit 17\n',
            encoding="utf-8",
        )
        async with h.running():
            await h.posted(ROOT, REF)
            await h.blocked("barrier", LONG)
            call = (await h.view()).identity(LONG)[2]

            async def ticket() -> object:
                return await h.ask(
                    "remote",
                    number="worker",
                    call=call,
                    server="local",
                    folder=str(root),
                    argv=["run"],
                )

            assert await ticket() == "pending"
            _ = await h.until(lambda _: launches.exists())
            await h.release()
            await h.posted(ROOT, LONG)
        async with h.running():
            assert await h.ask("transfer", side="blue") is True
            _ = await h.until(lambda v: v.side == "green" and v.online)
            await h.emit(ERROR, BAD)
            await h.posted(ERROR, BAD)
            assert await ticket() == "pending"
            with os.fdopen(os.open(release, os.O_WRONLY | os.O_NONBLOCK), "w") as signal:
                _ = signal.write("done\n")
            async with asyncio.timeout(10):
                while (code := await ticket()) == "pending":
                    _ = await h.view()
            assert code == 17
            assert await ticket() == 17
            assert launches.read_text(encoding="utf-8").splitlines() == ["started"]


def test_remote_survives_restart_and_transfer(tmp_path: Path) -> None:
    asyncio.run(_detached(tmp_path))


async def _lost_reply(root: Path) -> None:
    h = Harness(root, "online")
    async with h.server(), h.running():
        await h.posted(ROOT, REF)
        # The HTTP peer accepts the post but loses the acknowledgement. The
        # first history read gets 429, the next one 503. Do not send an echo.
        await h.emit(UNKNOWN, LONG)
        await h.posted(UNKNOWN, LONG)
        await h.emit(ERROR, BAD)
        await h.posted(ERROR, BAD)
        before = await h.until(lambda _: len(h.peer.reads) >= 2)
        request = before.identity(LONG)[0]
        assert any(p[0] == request and not p[3] and p[4] for p in before.parts)
        h.peer.ambiguous = False
        final = await h.until(lambda v: any(p[0] == request and bool(p[3]) for p in v.parts))
        assert final.publication(request)[1] == h.peer.net.messages[UNKNOWN][0]["id"]
        assert len(h.peer.net.sent) == 3


def test_probe_recovers_without_echo_or_operator(tmp_path: Path) -> None:
    asyncio.run(_lost_reply(tmp_path))


async def _unsent(root: Path) -> None:
    h = Harness(root, "online")
    launches = root / "launches"
    worker = root / "executor"
    _ = worker.write_text(f'#!/bin/sh\necho started >> "{launches}"\n', encoding="utf-8")
    worker.chmod(0o755)
    async with h.server(), h.running():
        await h.posted(ROOT, REF)
        net = h.peer.net
        view = await h.until(lambda v: any(c[6] == "answered" for c in v.calls))
        request, work, call = view.identity(REF)
        part, target = view.publication(request)
        # Four failed room reads outlast the three-attempt budget of a sent PATCH.
        net.faults[f"GET channels/{ROOT}"] = [(503, "{}")] * 4
        async with asyncio.timeout(18):
            while await h.ask("edit", number="edit", part=part, content="fixed") is not True:
                pass
        assert [m["content"] for m in net.messages[ROOT] if m["id"] == target] == ["fixed"]
        # A proxy may answer 429 without Discord's JSON. That says nothing about the evidence.
        assert await h.ask("question", part=part) is True
        net.faults[f"GET channels/{ROOT}/messages/{REF}"] = [(429, "error code: 1015")]
        proof = {"service": "discord", "space": GUILD, "room": ROOT, "message": REF}
        async with asyncio.timeout(12):
            while (
                closed := await h.ask("resolve", number="close", part=part, proof=proof, by=work)
            ) == "pending":
                pass
        assert isinstance(closed, bool)
        # The original vanished without an event. The direct read before launch finds out.
        net.messages[ROOT] = [m for m in net.messages[ROOT] if m["id"] != REF]
        order: dict[str, object] = {
            "call": call,
            "server": "local",
            "folder": str(root),
            "argv": ["run"],
        }
        async with asyncio.timeout(12):
            while (state := (await h.reply("remote", "late", order)).state) == "pending":
                pass
        assert state == "rejected"
        assert not launches.exists()


def test_unsent_work_waits_and_missing_original_never_launches(tmp_path: Path) -> None:
    asyncio.run(_unsent(tmp_path))


def test_a_console_of_another_version_can_still_queue_commands(tmp_path: Path) -> None:
    path = tmp_path / "gate.db"
    with closing(sqlite3.connect(path, factory=Database)) as db:
        _ = db.execute("CREATE TABLE grant(singleton INTEGER, generation TEXT)")
        requests.install(db)
    # An older console registers no functions of ours, so the stored schema may not need any.
    with closing(sqlite3.connect(path)) as console, console:
        for number, body in (("first", "A"), ("second", "B")):
            _ = console.execute(
                """INSERT INTO operator_request(number,action,payload,generation)
                   VALUES (?,'edit',?,'green')""",
                (number, json.dumps({"part": "a" * 32, "content": body})),
            )
        states = console.execute(
            "SELECT number,result->>'$.state' FROM operator_request ORDER BY number"
        ).fetchall()
    assert states == [("first", "superseded"), ("second", None)]


def test_paused_observation_waits_instead_of_returning_at_once(tmp_path: Path) -> None:
    with closing(sqlite3.connect(tmp_path / "gate.db", factory=Database)) as db:
        _ = db.execute("CREATE TABLE grant(singleton INTEGER, generation TEXT)")
        requests.install(db)
        body = json.dumps({"part": "a" * 32, "content": "B"})
        _ = db.execute(
            """INSERT INTO operator_request(number,action,payload,generation,result,baseline)
               VALUES ('edit','edit',?,'green','{"state":"done"}','B')""",
            (body,),
        )
        assert [r[0] for r in requests.pending(db, [])] == ["edit"]
        # Shutdown or a transfer stops the lookup. The receipt stays, and the next try is later.
        requests.finish(db, "edit", None, delay=60)
        assert requests.pending(db, []) == []
        assert db.execute("SELECT result,baseline,payload FROM operator_request").fetchall() == [
            ('{"state":"done"}', "B", body)
        ]
