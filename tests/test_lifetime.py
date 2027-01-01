"""Crash an isolated writer or retire it at each durable and RPC ownership boundary."""

import asyncio
import ctypes
import os
import sqlite3
import sys
import traceback
from contextlib import closing, suppress
from pathlib import Path
from typing import Final, Literal

import pytest
from pydantic import BaseModel, TypeAdapter

from wakki_core.board import Card, snapshot
from wakki_core.domain import Answer, Assignment, Job, Post, Receipt
from wakki_core.engine import Engine
from wakki_core.protocol import Conversation, ToolCall
from wakki_core.simulation import FakeDiscord
from wakki_core.store import Store
from wakki_core.trial import Trial, trial
from wakki_core.work import Result

from .test_engine import EXE, POLICY, complete, recorded
from .traffic import source

Mode = Literal["transfer", "crash", "restart"]
# R: reassign, C: continue session, K: keep result/publication, H: hold unknown.
# Columns are in the order given by Mode, independent of the implementation.
_EXPECT: Final = {
    "reserved": "RRR",
    "spawned": "RRR",
    "ready": "RRR",
    "set_auto_retry": "RRR",
    "set_host_tools": "RRR",
    "intent": "CCC",
    "get_state": "CCC",
    "prompt": "CCC",
    "message_end": "CCC",
    "prompt_result": "CHC",
    "session_settled": "KKK",
    "outcome": "KKK",
    "queued": "KKK",
    "sending": "KKK",
    "posted": "KKK",
    "confirmed": "KKK",
}
_MODES: Final[tuple[Mode, ...]] = ("transfer", "crash", "restart")
_CRASH: Final = 75


class BoundaryError(Exception):
    """Suspend after a real commit and before the next synchronous operation."""


class Frame(BaseModel):
    type: str
    command: str | None = None


async def at_frame(engine: Engine, target: str) -> None:
    original = Conversation.receive
    reached: list[str] = []

    def observe(rpc: Conversation, raw: bytes) -> bytes | Path | Result | ToolCall | None:
        frame = Frame.model_validate_json(raw)
        reached.append(frame.command or frame.type)
        return original(rpc, raw)

    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(Conversation, "receive", observe)
        while not reached or reached[-1] != target:
            assert await engine.step(5), (target, reached)


async def before_prompt(engine: Engine) -> None:
    issue = Store.dispatch_job

    def cut(hub: Store, identity: Assignment, file: Path, pid: int) -> Job | None:
        assert issue(hub, identity, file, pid)
        raise BoundaryError

    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(Store, "dispatch_job", cut)
        with pytest.raises(BoundaryError):
            await complete(engine)


async def before_queue(engine: Engine) -> None:
    def cut(hub: Store, answer: Answer) -> bool:
        assert hub.result(answer.identity.call) is not None
        raise BoundaryError

    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(Store, "answer", cut)
        with pytest.raises(BoundaryError):
            await complete(engine)


def publish(hub: Store, peer: FakeDiscord, stage: str) -> None:
    send = FakeDiscord.send

    def cut(receiver: FakeDiscord, post: Post) -> Receipt:
        if stage == "posted":
            _ = send(receiver, post)
        raise BoundaryError

    if stage == "confirmed":
        assert hub.deliver(peer) == 1
    elif stage != "queued":
        assert stage in {"sending", "posted"}
        with pytest.MonkeyPatch.context() as patch:
            patch.setattr(FakeDiscord, "send", cut)
            with pytest.raises(BoundaryError):
                _ = hub.deliver(peer)


async def advance(engine: Engine, job: Job, gate: Trial, stage: str) -> None:
    if stage == "reserved":
        return
    assert await engine.start(job)
    if stage == "spawned":
        assert engine.hub.issued(job.identity.call) is None
    elif stage == "intent":
        await before_prompt(engine)
    elif stage == "outcome":
        await before_queue(engine)
    elif stage in {"queued", "sending", "posted", "confirmed"}:
        await complete(engine)
        publish(engine.hub, gate.receiver, stage)
    else:
        await at_frame(engine, stage)


async def interrupt(root: Path, stage: str, mode: Mode) -> None:
    batch = source(1)
    with trial(root, batch.access) as gate:
        gate.feed(batch)
        with gate.writer("blue", POLICY) as hub:
            job = hub.claim()
            assert job is not None
            _ = (root / "ticket").write_text(job.identity.model_dump_json(), encoding="utf-8")
            engine = Engine(hub, gate.sessions, EXE)
            await advance(engine, job, gate, stage)
            if mode == "crash":
                os._exit(_CRASH)
            assert await engine.quiesce(0)
            if stage in {"spawned", "ready", "set_auto_retry", "set_host_tools"}:
                assert not list(hub.running())
                assert not list(hub.inbox())
        if mode == "transfer":
            assert await gate.switch("blue", POLICY) == "green"


def run_child(root: Path, stage: str) -> None:
    # The supervisor owns only this one test writer and any runner it orphans.
    subreaper = 36
    assert ctypes.CDLL(None).prctl(subreaper, 1, 0, 0, 0) == 0
    writer = os.fork()
    if writer == 0:
        try:
            asyncio.run(interrupt(root, stage, "crash"))
        finally:
            if sys.exception() is not None:
                traceback.print_exc()
            os._exit(1)
    _, status = os.waitpid(writer, 0)
    with suppress(ChildProcessError):
        while True:
            _ = os.waitpid(-1, 0)
    assert os.waitstatus_to_exitcode(status) == _CRASH


def crash(root: Path, stage: str) -> None:
    supervisor = os.fork()
    if supervisor == 0:
        try:
            run_child(root, stage)
        finally:
            if sys.exception() is not None:
                traceback.print_exc()
                os._exit(1)
            os._exit(0)
    _, status = os.waitpid(supervisor, 0)
    assert os.waitstatus_to_exitcode(status) == 0


def verify_calls(gate: Trial, job: Job, stage: str, route: str) -> int:
    calls = recorded(gate.sessions, job)
    assert all(c["request"] == job.identity.request for c in calls)
    originals = [c for c in calls if "previous" not in c]
    assert len(originals) == int(stage != "intent")
    if route == "C":
        assert len(calls) == len(originals) + 1
        assert calls[-1]["previous"] == job.identity.call
        assert calls[-1]["call"] != job.identity.call
        assert calls[-1]["instruction"] != job.letter.model_dump_json()
    else:
        assert len(calls) == 1
    if route == "R":
        assert not gate.private_events()
    else:
        assert not originals or originals[0]["call"] == job.identity.call
    return len(calls)


def verify_state(gate: Trial, job: Job, route: str, turn: int) -> tuple[Card, int]:
    _, path, phase = gate.current()
    assert phase == "open"
    [card] = TypeAdapter(list[Card]).validate_json(snapshot(path))
    assert not card.live
    assert card.agent != "working"
    assert (card.held_by == "runner") == (route == "H")
    posts = list(gate.receiver.history())
    # Recovery records an uncertain run after the pump. The next pass fires its alert.
    assert len(posts) == int(route != "H" or turn > 0)
    for receipt in posts:
        assert receipt.post.source == job.letter.source
    with closing(sqlite3.connect(path)) as db:
        assert db.execute("SELECT request_id,session_id FROM request").fetchall() == [
            (job.identity.request, job.identity.session)
        ]
        assert db.execute("SELECT posted FROM part").fetchall() == [(p.message,) for p in posts]
        [answers] = TypeAdapter(tuple[int]).validate_python(
            db.execute("SELECT count(call_id) FROM publication").fetchone()
        )
        assert answers == int(route != "H")
        assert db.execute("SELECT count(*) FROM pending").fetchone() == (0,)
        assert db.execute("SELECT count(*) FROM invocation WHERE phase='running'").fetchone() == (
            int(route == "H"),
        )
        if route == "H":
            assert gate.private_events()
            assert db.execute("SELECT count(*) FROM alarm WHERE cause IS NOT NULL").fetchone() == (
                1,
            )
            if turn:
                assert posts[0].post.body == "I couldn't verify that this task is running normally."
            assert db.execute("SELECT call_id FROM runner_alert").fetchall() == [
                (job.identity.call,)
            ]
    return card, answers


async def restart(root: Path, stage: str, mode: Mode) -> None:
    batch = source(1)
    original = batch.access.accept(batch.events[0].d)
    assert original is not None
    job = Job(Assignment.model_validate_json((root / "ticket").read_bytes()), original)
    side = "green" if mode == "transfer" else "blue"
    route = _EXPECT[stage][_MODES.index(mode)]
    observations: set[tuple[int, str, int, int, int]] = set()
    for turn in range(3 if route == "H" else 2):
        with trial(root, batch.access) as gate:
            assert await gate.operate(side, POLICY, EXE, transfer=False) == side
            calls = verify_calls(gate, job, stage, route)
            card, posts = verify_state(gate, job, route, turn)
            observations.add(
                (int(card.live), card.agent, int(card.held_by is not None), calls, posts)
            )
    [(live, agent, held, calls, posts)] = observations
    counts = f"live={live} agent={agent} held={held} calls={calls} answers={posts}"
    _ = sys.stdout.write(f"boundary={stage} mode={mode} route={route} {counts}\n")


@pytest.mark.parametrize("mode", _MODES)
@pytest.mark.parametrize("stage", _EXPECT)
def test_lifetime(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, stage: str, mode: Mode) -> None:
    if stage == "prompt_result":
        monkeypatch.setenv("PEER_BEHAVIOR", "wait_after_result")
    if mode == "crash":
        crash(tmp_path, stage)
    else:
        asyncio.run(interrupt(tmp_path, stage, mode))
    monkeypatch.setenv("PEER_BEHAVIOR", "success")
    asyncio.run(restart(tmp_path, stage, mode))
