"""Execution evidence and crash recovery against a real, isolated child process."""

import asyncio
import json
import os
import sqlite3
import sys
from contextlib import closing
from itertools import permutations, product
from pathlib import Path
from typing import Final
from uuid import UUID

import pytest
from pydantic import TypeAdapter

from wakki_core.board import Card, snapshot
from wakki_core.domain import Answer, CallId, Job, Letter, RequestId
from wakki_core.engine import Engine
from wakki_core.simulation import peer
from wakki_core.state import Room
from wakki_core.store import Store, ledger
from wakki_core.work import Availability, Policy, Result, Verification

from .traffic import source


@pytest.fixture
def anyio_backend() -> str:
    return "asyncio"


EXE: Final = Path(__file__).with_name("rpc_peer.py")
POLICY: Final = Policy.load("general")
PRIMARY, SECONDARY = POLICY.models


def letter(i: int = 0) -> Letter:
    batch = source(1)
    base = batch.access.accept(batch.events[0].d)
    assert base is not None
    return base.model_copy(
        update={"source": base.source.model_copy(update={"message": str(1000 + i)})}
    )


def register(hub: Store, i: int = 0, policy: Policy = POLICY) -> RequestId:
    request = hub.receive(letter(i))
    hub.configure(hub.work_for(request), policy)
    return request


async def complete(engine: Engine) -> None:
    while engine.active:
        assert await engine.step(10)


async def launch(engine: Engine) -> Job:
    job = await engine.assign()
    assert job is not None
    await complete(engine)
    return job


def recorded(root: Path, job: Job) -> list[dict[str, str]]:
    data = (root / job.identity.session / "received").read_text(encoding="utf-8")
    return [TypeAdapter(dict[str, str]).validate_json(line) for line in data.splitlines()]


def test_allowed_models_all_orderings(tmp_path: Path) -> None:
    assert Policy.load("research").models == (PRIMARY,)
    assert Policy.load("leet").models == (SECONDARY, PRIMARY)
    for n, (order, flags, reverse) in enumerate(
        product(permutations(POLICY.models), product((True, False), repeat=2), (True, False))
    ):
        with ledger(tmp_path / f"{n}.db") as hub:
            _ = register(hub, policy=Policy(models=order))
            for model, enabled in zip(order, flags, strict=True):
                earlier = Availability(model=model, available=not enabled, sampled=1)
                later = Availability(model=model, available=enabled, sampled=2)
                for item in (earlier, later) if not reverse else (later, earlier):
                    hub.observe(item)
            expected = next((m for m, b in zip(order, flags, strict=True) if b), None)
            assert hub.claim("unapproved") is None
            job = hub.claim()
            assert (job.identity.model if job else None) == expected


@pytest.mark.anyio
async def test_same_session_reopens_exact_file_and_checks_are_private(tmp_path: Path) -> None:
    path = tmp_path / "ledger"
    with ledger(path) as hub:
        _ = register(hub)
        _ = register(hub, 1)
        first = await launch(Engine(hub, tmp_path, EXE))
        key = first.identity
        original = hub.bound(key.session)
        result = hub.result(key.call)
        assert result is not None
        assert result.models == (PRIMARY,)
        assert result.response == "msg-2"
        assert not hub.answer(Answer(identity=key, parts=("wrong",)))
        check = Verification(call=key.call, check_id="unit", exit_code=1, evidence="runner failed")
        assert hub.submit(check)
        assert hub.submit(check)
        assert not hub.submit(check.model_copy(update={"exit_code": 0}))
    with ledger(path) as hub, peer(tmp_path / "out") as receiver:
        second = await launch(Engine(hub, tmp_path, EXE))
        assert second.identity.session == key.session
        assert hub.bound(key.session) == original
        assert second.identity.call != key.call
        assert hub.deliver(receiver) == 1
        assert hub.deliver(receiver) == 1
        assert [x.post.body for x in receiver.history()] == ["private-test-result"] * 2
        assert [r.content for r in hub.inbox()] == ["runner failed"]


@pytest.mark.parametrize("behavior", ["once", "disconnect"])
@pytest.mark.anyio
async def test_disconnect_continues_only_once(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, behavior: str
) -> None:
    monkeypatch.setenv("PEER_BEHAVIOR", behavior)
    with ledger(tmp_path / "ledger") as hub, peer(tmp_path / "out") as receiver:
        request = register(hub)
        engine = Engine(hub, tmp_path, EXE)
        first = await launch(engine)
        await engine.recover()
        await complete(engine)
        a, b = recorded(tmp_path, first)
        assert a["request"] == b["request"] == request
        assert a["call"] != b["call"]
        assert b["previous"] == a["call"] == first.identity.call
        assert "resume only the unfinished work" in b["instruction"]
        assert set(b) == {
            "request",
            "call",
            "previous",
            "instruction",
            "authority",
            "clock",
            "workspaceInfo",
            "replyLanguage",
        }
        assert b["workspaceInfo"] == a["workspaceInfo"]
        assert str(hub.default_folder) in b["workspaceInfo"]
        assert a["instruction"] not in b.values()
        assert not hub.answer(Answer(identity=first.identity, parts=("late",)))
        assert hub.deliver(receiver) == int(behavior == "once")
        assert hub.deliver(receiver) == 0
        assert bool(list(hub.inbox())) == (behavior == "disconnect")


@pytest.mark.anyio
async def test_recovery_after_real_process_exit(tmp_path: Path) -> None:
    path = tmp_path / "ledger"
    with ledger(path) as hub:
        _ = register(hub)
        job = hub.claim()
        assert job is not None
        key = job.identity
        folder = tmp_path / key.session
        folder.mkdir()
        file = folder / "saved.jsonl"
        _ = file.write_text(
            '{"type":"title"}\n'
            + json.dumps({"type": "session", "id": str(UUID(key.session))})
            + "\n",
            encoding="utf-8",
        )
        child = await asyncio.create_subprocess_exec(sys.executable, "-c", "pass")
        assert hub.issue(key, file, child.pid)
        assert await child.wait() == 0
    with ledger(path) as hub:
        engine = Engine(hub, tmp_path, EXE)
        await engine.recover()
        await complete(engine)
        [continuation] = recorded(tmp_path, job)
        assert continuation["previous"] == key.call
        assert continuation["request"] == key.request
        assert continuation["referenceOnly"] == job.letter.model_dump_json()
        assert "resume only the unfinished work" in continuation["instruction"]
        assert hub.claim() is None


@pytest.mark.parametrize("alive", [False, True])
@pytest.mark.anyio
async def test_no_resume_without_both_proofs(tmp_path: Path, *, alive: bool) -> None:
    with ledger(tmp_path / "ledger") as hub:
        _ = register(hub)
        job = hub.claim()
        assert job is not None
        file = tmp_path / "other.jsonl"
        _ = file.write_text(
            json.dumps(
                {"type": "session", "id": str(UUID(job.identity.session)) if alive else "other"}
            ),
            encoding="utf-8",
        )
        assert hub.issue(job.identity, file, os.getpid() if alive else 99999999)
        engine = Engine(hub, tmp_path, EXE)
        await engine.recover()
        assert await engine.drain(0) == (job.identity.call,)
        assert list(hub.running()) == [job]
        assert len(list(hub.inbox())) == 1
        assert hub.continuation(job.identity.request) is None


@pytest.mark.anyio
async def test_quota_then_primary_returns_on_next_claim(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("PEER_BEHAVIOR", "quota")
    with ledger(tmp_path / "ledger") as hub:
        request = register(hub)
        engine = Engine(hub, tmp_path, EXE)
        original = await launch(engine)
        assert list(hub.unavailable()) == [PRIMARY]
        monkeypatch.setenv("PEER_ALLOWED", "yes")
        await engine.refresh()
        second = await engine.assign()
        assert second is not None
        assert second.identity.request == request
        assert second.identity.model == SECONDARY
        await engine.refresh()
        assert list(hub.running()) == [second]
        await complete(engine)
        _ = register(hub, 1)
        monkeypatch.setenv("PEER_BEHAVIOR", "success")
        third = await launch(engine)
        assert original.identity.model == third.identity.model == PRIMARY
        assert third.identity.session == original.identity.session


@pytest.mark.anyio
async def test_watch_rechecks_previous_child_and_keeps_terminal_turn(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("PEER_BEHAVIOR", "later")
    with ledger(tmp_path / "ledger") as hub:
        _ = register(hub)
        job = hub.claim()
        assert job is not None
        session = job.identity.session
        folder = tmp_path / session
        folder.mkdir()
        path = folder / "saved.jsonl"
        _ = path.write_text(
            '{"type":"title"}\n' + json.dumps({"type": "session", "id": str(UUID(session))}) + "\n",
            encoding="utf-8",
        )
        child = await asyncio.create_subprocess_exec(
            sys.executable, "-c", "input()", stdin=asyncio.subprocess.PIPE
        )
        assert hub.issue(job.identity, path, child.pid)
        engine = Engine(hub, tmp_path, EXE)
        await engine.watch(0)
        assert not engine.active
        _ = await child.communicate(b"\n")
        await engine.watch(1)
        [resumed] = list(hub.running())
        await complete(engine)
        result = hub.result(resumed.identity.call)
        assert result is not None
        assert result.parts == ("private-test-result",)


@pytest.mark.anyio
async def test_fixed_model_never_substitutes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    with ledger(tmp_path / "ledger") as hub, peer(tmp_path / "out") as receiver:
        _ = register(hub, policy=Policy(models=(PRIMARY,)))
        engine = Engine(hub, tmp_path, EXE)
        monkeypatch.setenv("PEER_BEHAVIOR", "quota")
        _ = await launch(engine)
        assert await engine.assign() is None
        monkeypatch.setenv("PEER_ALLOWED", "yes")
        await engine.refresh()
        monkeypatch.setenv("PEER_BEHAVIOR", "substitute")
        wrong = await launch(engine)
        actual = hub.result(wrong.identity.call)
        assert actual is not None
        assert actual.models != (PRIMARY,)
        assert not hub.answer(Answer(identity=wrong.identity, parts=("wrong",)))
        assert hub.deliver(receiver) == 0


@pytest.mark.parametrize("command", [False, True])
@pytest.mark.anyio
async def test_stop_and_planned_restart_cap(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, *, command: bool
) -> None:
    monkeypatch.setenv("PEER_BEHAVIOR", "wait")
    with ledger(tmp_path / "ledger") as hub:
        _ = register(hub)
        _ = register(hub, 1)
        engine = Engine(hub, tmp_path, EXE)
        job = await engine.assign()
        assert job is not None
        while hub.issued(job.identity.call) is None:
            assert await engine.step(5)
        assert await engine.drain(0) == (job.identity.call,)
        [card] = TypeAdapter(list[Card]).validate_json(snapshot(tmp_path / "ledger"))
        assert card.live
        if command:
            body = {"content": "멈춰", "attachments": (), "context": ()}
            stop = letter(2).model_copy(update=body)
            hub.accept_owner(stop, None)
        else:
            hub.stop(job.letter.source)
        assert list(hub.cancelling()) == [job.identity.call]
        assert hub.claim() is None
        await complete(engine)
        monkeypatch.setenv("PEER_BEHAVIOR", "success")
        following = await launch(engine)
        assert following.identity.request != job.identity.request


@pytest.mark.parametrize("behavior", ["banner", "wrong_level"])
@pytest.mark.anyio
async def test_pre_dispatch_retries_share_one_alert_episode(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, behavior: str
) -> None:
    monkeypatch.setenv("PEER_BEHAVIOR", behavior)
    now = 61
    monkeypatch.setattr("wakki_core.engine.time", lambda: now)
    with ledger(tmp_path / "ledger") as hub:
        _ = register(hub)
        engine = Engine(hub, tmp_path, EXE)
        job = await launch(engine)
        for attempt in range(8):
            if attempt:
                now += 61
                assert await launch(engine) == job
            assert hub.issued(job.identity.call) is None
            if attempt < 3:
                assert not hub.resume_opening(job.identity.call)
            events = [report.event.split(":")[2] for report in hub.inbox()]
            assert events == (["response"] if attempt < 3 else ["response", "start"])
            pending = list(hub.private_pending())
            assert len(pending) == int(attempt in (0, 3))
            for number, _ in pending:
                hub.ack_private(number)
        assert hub.resume_opening(job.identity.call)
        assert await launch(engine) == job
        assert [r.event.split(":")[2] for r in hub.inbox()] == ["response", "start", "response"]
        monkeypatch.setenv("PEER_BEHAVIOR", "success")
        now += 61
        assert await launch(engine) == job
        assert len(recorded(tmp_path, job)) == 1


@pytest.mark.anyio
async def test_other_failure_never_changes_model(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    with ledger(tmp_path / "ledger") as hub:
        _ = register(hub)
        engine = Engine(hub, tmp_path, EXE)
        monkeypatch.setenv("PEER_BEHAVIOR", "error")
        job = await launch(engine)
        assert not list(hub.unavailable())
        assert hub.continuation(job.identity.request) is None
        assert await engine.assign() is None
        assert len(list(hub.inbox())) == 1
        assert hub.resume_failure(job.identity.call)
        assert not hub.resume_failure(job.identity.call)
        monkeypatch.setenv("PEER_BEHAVIOR", "success")
        continued = await launch(engine)
        assert continued.identity.request == job.identity.request
        assert continued.identity.model == job.identity.model


@pytest.mark.anyio
async def test_disconnect_after_quota_uses_latest_call(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    with ledger(tmp_path / "ledger") as hub:
        _ = register(hub)
        engine = Engine(hub, tmp_path, EXE)
        monkeypatch.setenv("PEER_BEHAVIOR", "quota")
        original = await launch(engine)
        monkeypatch.setenv("PEER_BEHAVIOR", "disconnect")
        second = await launch(engine)
        first_log, second_log, last_log = recorded(tmp_path, original)
        assert first_log["call"] == second_log["previous"] == original.identity.call
        assert second_log["call"] == last_log["previous"] == second.identity.call
        assert last_log["request"] == original.identity.request
        assert await engine.assign() is None


@pytest.mark.anyio
async def test_planned_restart_waits_for_completion(tmp_path: Path) -> None:
    with ledger(tmp_path / "ledger") as hub:
        _ = register(hub)
        _ = register(hub, 1)
        engine = Engine(hub, tmp_path, EXE)
        job = await engine.assign()
        assert job is not None
        assert await engine.drain() == ()
        assert hub.result(job.identity.call) is not None
        assert await engine.assign() is None


@pytest.mark.anyio
async def test_recovered_result_uses_authoritative_call_only(tmp_path: Path) -> None:
    with ledger(tmp_path / "ledger") as hub, peer(tmp_path / "out") as receiver:
        _ = register(hub)
        job = hub.claim()
        assert job is not None
        path = tmp_path / "record.jsonl"
        child = await asyncio.create_subprocess_exec(sys.executable, "-c", "pass")
        assert hub.issue(job.identity, path, child.pid)
        assert await child.wait() == 0
        receipt = Result(
            identity=job.identity,
            file=str(path),
            status="completed",
            models=(PRIMARY,),
            response="msg-2",
            parts=("result",),
        )
        assert not hub.record(receipt.model_copy(update={"file": "another"}))
        assert hub.record(receipt)
        assert not hub.submit(
            Verification(call=CallId("different"), check_id="check", exit_code=0, evidence="x")
        )
        engine = Engine(hub, tmp_path, EXE)
        await engine.recover()
        await engine.recover()
        assert hub.deliver(receiver) == 1
        assert hub.deliver(receiver) == 0


def test_duplicate_and_followup_never_reset_policy(tmp_path: Path) -> None:
    with ledger(tmp_path / "ledger") as hub:
        request = hub.receive(letter(), initial=Policy(models=(PRIMARY,)))
        assert hub.receive(letter(), initial=POLICY) == request
        _ = hub.receive(letter(1), initial=POLICY)
        hub.observe(Availability(model=PRIMARY, sampled=1, available=False))
        assert hub.claim() is None


@pytest.mark.anyio
@pytest.mark.parametrize("behavior", ["reject", "unsettled", "wrong_file"])
async def test_unconfirmed_never_relaunched(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, behavior: str
) -> None:
    monkeypatch.setenv("PEER_BEHAVIOR", behavior)
    with ledger(tmp_path / "ledger") as hub, peer(tmp_path / "out") as receiver:
        _ = register(hub)
        engine = Engine(hub, tmp_path, EXE)
        job = await launch(engine)
        await engine.recover()
        assert not engine.active
        assert len(recorded(tmp_path, job)) == 1
        assert hub.captured(job.identity.call) is not None
        assert len(list(hub.inbox())) == 1
        assert hub.deliver(receiver) == 0


@pytest.mark.anyio
async def test_gap_during_launch_is_not_a_lost_job(tmp_path: Path) -> None:
    with ledger(tmp_path / "ledger") as hub:
        request = register(hub)
        engine = Engine(hub, tmp_path, EXE)
        job = await engine.assign()
        assert job is not None
        source_key = job.letter.source
        scan = hub.begin(Room(source_key.service, source_key.space, source_key.room), "0")
        await complete(engine)
        assert hub.issued(job.identity.call) is None
        assert await engine.assign() is None
        hub.finish(scan, "1")
        new = await launch(engine)
        assert new.identity.request == request
        assert len(recorded(tmp_path, new)) == 1


@pytest.mark.anyio
async def test_exit_between_observation_and_publication(tmp_path: Path) -> None:
    path = tmp_path / "ledger"
    with ledger(path) as hub:
        _ = register(hub)
        job = hub.claim()
        assert job
        key = job.identity
        file = tmp_path / "observed.jsonl"
        _ = file.write_text(
            json.dumps({"type": "session", "id": str(UUID(key.session))}), encoding="utf-8"
        )
        child = await asyncio.create_subprocess_exec(sys.executable, "-c", "pass")
        assert hub.issue(key, file, child.pid)
        receipt = Result(
            identity=key,
            file=str(file),
            status="completed",
            models=(PRIMARY,),
            response="msg-2",
            parts=("saved",),
        )
        hub.capture(receipt)
        assert not hub.answer(Answer(identity=key, parts=("saved",)))
        assert await child.wait() == 0
    with ledger(path) as hub, peer(tmp_path / "out") as receiver:
        engine = Engine(hub, tmp_path, EXE)
        await engine.recover()
        assert not engine.active
        assert hub.deliver(receiver) == 1
        assert hub.deliver(receiver) == 0


def test_previous_database_backed_up_and_migrated_once(tmp_path: Path) -> None:
    path = tmp_path / "ledger"
    package = Path(__file__).parents[1] / "wakki_core"
    with closing(sqlite3.connect(path)) as db:
        for script in ("schema.sql", "v2.sql"):
            _ = db.executescript((package / script).read_text(encoding="utf-8"))
    with ledger(path) as hub:
        request = register(hub)
    with ledger(path) as hub:
        job = hub.claim()
        assert job is not None
        assert job.identity.request == request
    [backup] = list(tmp_path.glob("*.v2"))
    with closing(sqlite3.connect(backup)) as db:
        assert db.execute("PRAGMA user_version").fetchone() == (2,)
