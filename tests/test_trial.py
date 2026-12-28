"""Two independent images, one simulated messenger, and actual runner subprocesses."""

import sqlite3
from contextlib import closing
from pathlib import Path
from time import monotonic

import anyio
import pytest

from wakki_core.agenda import Alarm
from wakki_core.domain import Job, Post, Receipt
from wakki_core.engine import Engine
from wakki_core.remote import Ticket
from wakki_core.reporting import Progress
from wakki_core.simulation import FakeDiscord
from wakki_core.transfer import TransferError, verify
from wakki_core.trial import FencedError, Side, opposite, request, trial

from .test_engine import EXE, POLICY, complete, launch, recorded
from .traffic import FIRST, source


@pytest.fixture
def anyio_backend() -> str:
    return "asyncio"


@pytest.mark.anyio
async def test_bidirectional_switch_new_and_overlapping_messages(tmp_path: Path) -> None:
    side: Side = "blue"
    for index in (1, 2, 3):
        switched = index > 1
        expected = opposite(side) if switched else side
        with trial(tmp_path, source(index).access) as gate:
            gate.feed(source(index))
            assert await gate.operate(side, POLICY, EXE, transfer=switched) == expected
            side = expected
            assert sorted(r.post.source.message for r in gate.receiver.history()) == [
                str(FIRST + i) for i in range(index)
            ]
            with pytest.raises(FencedError), gate.writer(opposite(side), POLICY):
                pytest.fail("stale side")
            with pytest.raises(BlockingIOError), trial(tmp_path, gate.access):
                pytest.fail("second writer")
            assert not gate.alerts()


@pytest.mark.anyio
@pytest.mark.parametrize("crash", [False, True])
async def test_interrupt_after_issue_resumes_once_on_new_generation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, *, crash: bool
) -> None:
    batch = source(1)
    with trial(tmp_path, batch.access) as gate:
        gate.feed(batch)
        monkeypatch.setenv("PEER_BEHAVIOR", "wait")
        with gate.writer("blue", POLICY) as hub:
            engine = Engine(hub, gate.sessions, EXE)
            job = await engine.assign()
            assert job is not None
            key = job.identity
            while hub.issued(key.call) is None:
                assert await engine.step(5)
            assert hub.schedule(
                Alarm(
                    key="during",
                    request=key.request,
                    kind="timer",
                    destination="room",
                    due=10,
                    note="during-grace",
                )
            )

            def pump() -> None:
                _ = hub.fire(10)
                _ = hub.deliver(gate.receiver)

            assert await engine.quiesce(0.05, pump=pump)
            assert [r.post.body for r in gate.receiver.history()] == ["during-grace"]
            assert not engine.active
            assert hub.continuation(key.request) == key.call
            assert not list(hub.running())
        monkeypatch.setenv("PEER_BEHAVIOR", "disconnect" if crash else "success")
        assert await gate.switch("blue", POLICY) == "green"
        with gate.writer("green", POLICY) as hub:
            engine = Engine(hub, gate.sessions, EXE)
            await engine.watch(0)
            follow = await engine.assign()
            assert follow is not None
            assert follow.identity.session == key.session
            assert follow.identity.call != key.call
            assert follow.identity.request == key.request
            monkeypatch.setenv("PEER_BEHAVIOR", "success")
            await complete(engine)
            assert hub.deliver(gate.receiver) == 1
            assert len(recorded(gate.sessions, job)) == 2 + int(crash)
            assert hub.claim() is None
        assert await gate.switch("green", POLICY) == "blue"
        with gate.writer("blue", POLICY) as hub:
            assert hub.claim() is None
            assert hub.deliver(gate.receiver) == 0
            assert len(list(gate.receiver.history())) == 2


class Lost:
    def __init__(self, receiver: FakeDiscord) -> None:
        self.sink: FakeDiscord = receiver

    def send(self, post: Post) -> Receipt:
        _ = self.sink.send(post)
        raise InterruptedError(post.part)

    def reconcile(self, post: Post) -> None:
        raise InterruptedError(post.part)


@pytest.mark.anyio
async def test_lost_receipt_private_report_question_and_timer_survive(tmp_path: Path) -> None:
    batch = source(1)
    with trial(tmp_path, batch.access) as gate:
        gate.feed(batch)
        with gate.writer("blue", POLICY) as hub:
            engine = Engine(hub, gate.sessions, EXE)
            job = await engine.assign()
            assert job is not None
            progress = Progress(
                call=job.identity.call, event="first", needs="lead", content="private"
            )
            ticket = hub.progress(progress, handler="work")
            await complete(engine)
            assert hub.schedule(
                Alarm(
                    key="alarm",
                    request=job.identity.request,
                    kind="timer",
                    destination="room",
                    due=1234,
                    note="reminder",
                )
            )
            with pytest.raises(InterruptedError):
                _ = hub.deliver(Lost(gate.receiver))
        assert await gate.switch("blue", POLICY) == "green"
        with gate.writer("green", POLICY) as hub:
            assert hub.forward(gate.accept) == 1
            assert hub.forward(gate.accept) == 0
            assert gate.control.execute("SELECT number FROM mailbox").fetchall() == [(ticket,)]
            [receipt] = list(gate.receiver.history())
            # Ownership never contacts a receiver. Only its new writer reconciles.
            assert hub.deliver(gate.receiver) == 1
            assert list(gate.receiver.history()) == [receipt]
            assert hub.question(receipt.post.part)
            assert hub.deliver(gate.receiver) == 0
            assert hub.fire(1234) == 1
        assert await gate.switch("green", POLICY) == "blue"
        with gate.writer("blue", POLICY) as hub:
            assert hub.fire(1234) == 0
            assert hub.deliver(gate.receiver) == 1
            assert len(list(hub.decisions())) == 1
            assert [r.post.body for r in gate.receiver.history()] == [
                "private-test-result",
                "reminder",
            ]


@pytest.mark.anyio
async def test_deadline_and_interrupted_pre_activation_restore_and_alert(tmp_path: Path) -> None:
    batch = source(1)
    with trial(tmp_path, batch.access) as gate:
        gate.feed(batch)
        before = monotonic()
        assert await gate.switch("blue", POLICY, budget=0.001) == "blue"
        # A copy that never became a generation leaves nothing behind.
        assert not list(gate.root.glob("green-*"))
        assert monotonic() - before < 10
        assert len(gate.alerts()) == 1
        assert await gate.operate("blue", POLICY, EXE, transfer=False) == "blue"
        assert len(list(gate.receiver.history())) == 1
        with gate.control as db:
            _ = db.execute("UPDATE grant SET phase='copying'")
    with trial(tmp_path, batch.access) as gate:
        assert gate.current()[2] == "open"
        assert len(gate.alerts()) == 2
        assert request(tmp_path, "blue")
        assert not request(tmp_path, "green")
        assert await gate.operate("blue", POLICY, EXE, transfer=False) == "green"
        gate.feed(source(2))
        assert await gate.operate("green", POLICY, EXE, transfer=False) == "green"
        assert len(list(gate.receiver.history())) == 2
        with gate.control as db:
            _ = db.execute("UPDATE grant SET phase='activating'")
    with trial(tmp_path, batch.access) as gate:
        assert len(gate.alerts()) == 3
        with pytest.raises(FencedError):
            _ = await gate.operate("green", POLICY, EXE, transfer=True)
        for side in ("blue", "green"):
            with pytest.raises(FencedError), gate.writer(side, POLICY):
                pytest.fail("unverified sender")


@pytest.mark.anyio
async def test_two_live_transfers_resume_each_planned_stop(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("PEER_BEHAVIOR", "handoff")
    batch = source(1)
    with trial(tmp_path, batch.access) as gate:
        gate.feed(batch)
        assert gate.grace == 120
        gate.grace = 0
        with anyio.fail_after(20):
            assert await gate.operate("blue", POLICY, EXE, transfer=False) == "blue"
        assert len(list(gate.receiver.history())) == 1
        assert not gate.requested()
        _, active, _ = gate.current()
        with closing(sqlite3.connect(active)) as db:
            assert db.execute("SELECT count(*) FROM planned_stop").fetchone() == (2,)
            assert db.execute(
                """SELECT count(DISTINCT request_id),count(DISTINCT call_id),
                    count(DISTINCT session_id) FROM invocation"""
            ).fetchone() == (1, 3, 1)
            assert db.execute(
                "SELECT count(*) FROM dispatch WHERE previous IS NOT NULL"
            ).fetchone() == (2,)


@pytest.mark.anyio
async def test_planned_stop_with_unsettled_result_and_idle_request(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    batch = source(1)
    with trial(tmp_path, batch.access) as gate:
        gate.feed(batch)
        monkeypatch.setenv("PEER_BEHAVIOR", "wait_after_result")
        with gate.writer("blue", POLICY) as hub:
            engine = Engine(hub, gate.sessions, EXE)
            job = await engine.assign()
            assert job is not None
            key = job.identity
            while not hub.captured(key.call):
                assert await engine.step(5)
            assert await engine.quiesce(0)
            assert hub.continuation(key.request) == key.call
            assert not list(hub.running())
        monkeypatch.setenv("PEER_BEHAVIOR", "success")
        assert await gate.operate("blue", POLICY, EXE, transfer=True) == "green"
        assert len(list(gate.receiver.history())) == 1
        assert len(recorded(gate.sessions, job)) == 2
    assert not request(tmp_path, "green")


@pytest.mark.anyio
async def test_activation_crash_before_send_restores_previous_owner(tmp_path: Path) -> None:
    batch = source(1)
    with trial(tmp_path, batch.access) as gate:
        gate.feed(batch)
        assert await gate.switch("blue", POLICY) == "green"
        with gate.control as db:
            _ = db.execute("UPDATE grant SET phase='activating'")
        gate.admit()
        assert request(tmp_path, "green")
    with trial(tmp_path, batch.access) as gate:
        assert gate.current()[0] == "blue"
        assert not gate.requested()
        assert gate.alerts()
        assert await gate.operate("blue", POLICY, EXE, transfer=False) == "blue"
        assert len(list(gate.receiver.history())) == 1


@pytest.mark.anyio
async def test_first_receipt_promotes_before_next_step(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    batch = source(1)
    original = Engine.step
    with trial(tmp_path, batch.access) as gate:
        gate.feed(batch)

        async def interrupt(engine: Engine, wait_seconds: float | None = 0) -> bool:
            if next(gate.receiver.history(), None):
                raise InterruptedError
            return await original(engine, wait_seconds)

        activate = Engine.assign

        async def after_receipt(engine: Engine) -> Job | None:
            if next(gate.receiver.history(), None):
                raise InterruptedError
            return await activate(engine)

        with monkeypatch.context() as patch:
            patch.setattr(Engine, "step", interrupt)
            patch.setattr(Engine, "assign", after_receipt)
            with pytest.raises(InterruptedError):
                _ = await gate.operate("blue", POLICY, EXE, transfer=True)
        assert gate.current()[2] == "open"
    with trial(tmp_path, batch.access) as gate:
        assert await gate.operate("green", POLICY, EXE, transfer=False) == "green"
        assert len(list(gate.receiver.history())) == 1


@pytest.mark.anyio
async def test_wrong_side_does_not_register_input(tmp_path: Path) -> None:
    batch = source(1)
    with pytest.raises(FencedError), trial(tmp_path, batch.access, side="green") as gate:
        gate.feed(batch)
    with closing(sqlite3.connect(tmp_path / "gate.db")) as db:
        assert db.execute("SELECT count(*) FROM grant").fetchone() == (0,)
    with trial(tmp_path, batch.access, side="blue") as gate:
        gate.feed(batch)
        assert await gate.operate("blue", POLICY, EXE, transfer=True) == "green"
    with pytest.raises(FencedError), trial(tmp_path, batch.access, side="blue") as gate:
        gate.feed(source(2))
    with trial(tmp_path, batch.access, side="green") as gate:
        assert gate.control.execute("SELECT count(*) FROM history").fetchone() == (1,)


@pytest.mark.anyio
async def test_failure_with_live_child_reaps_and_restores(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    batch = source(1)
    original = Engine.step

    async def fail_after_issue(engine: Engine, wait_seconds: float | None = 0) -> bool:
        result = await original(engine, wait_seconds)
        if any(engine.hub.issued(job.identity.call) for job in engine.hub.running()):
            monkeypatch.setattr(Engine, "step", original)
            monkeypatch.setenv("PEER_BEHAVIOR", "success")
            raise BrokenPipeError
        return result

    with trial(tmp_path, batch.access) as gate:
        gate.feed(batch)
        monkeypatch.setenv("PEER_BEHAVIOR", "wait")
        monkeypatch.setattr(Engine, "step", fail_after_issue)
        assert await gate.operate("blue", POLICY, EXE, transfer=True) == "blue"
        assert len(list(gate.receiver.history())) == 1
        assert gate.current()[0] == "blue"
        assert gate.alerts()
        monkeypatch.setenv("PEER_BEHAVIOR", "success")
        assert await gate.operate("blue", POLICY, EXE, transfer=False) == "blue"
        assert len(list(gate.receiver.history())) == 1


@pytest.mark.anyio
async def test_failed_copy_resumes_incumbent_with_new_mail(tmp_path: Path) -> None:
    batch = source(1)
    with trial(tmp_path, batch.access) as gate:
        gate.feed(batch)
        with gate.writer("blue", POLICY) as hub:
            job = await launch(Engine(hub, gate.sessions, EXE))
            bound = hub.bound(job.identity.session)
            assert bound is not None
            assert hub.deliver(gate.receiver) == 1
        file = anyio.Path(bound)
        original = await file.read_bytes()
        _ = await file.write_bytes(b"")
        gate.feed(source(2))
        before = monotonic()
        assert await gate.operate("blue", POLICY, EXE, transfer=True) == "blue"
        assert monotonic() - before < 10
        assert len(gate.alerts()) == 1
        assert len(list(gate.receiver.history())) == 2
        _ = await file.write_bytes(original)
        assert await gate.switch("blue", POLICY) == "green"


@pytest.mark.anyio
async def test_remote_unknown_is_local_to_its_ticket(tmp_path: Path) -> None:
    batch = source(1)
    with trial(tmp_path, batch.access) as gate:
        gate.feed(batch)
        with gate.writer("blue", POLICY) as hub:
            job = await launch(Engine(hub, gate.sessions, EXE))
            assert hub.reserve(Ticket("remote", job.identity.call, tmp_path, "compute", ("test",)))
        assert await gate.switch("blue", POLICY) == "green"
        with gate.writer("green", POLICY) as hub:
            hub.missing_remote()
            assert any(r.event == "remote:unconfirmed:remote" for r in hub.inbox())
            assert hub.deliver(gate.receiver) == 1
        assert len(list(gate.receiver.history())) == 1
        assert gate.current()[2] == "open"


def test_row_mismatch_is_not_equal_counts(tmp_path: Path) -> None:
    with closing(sqlite3.connect(":memory:")) as db, closing(sqlite3.connect(":memory:")) as other:
        for i, conn in enumerate((db, other)):
            _ = conn.execute("CREATE TABLE request(id TEXT)")
            _ = conn.execute("INSERT INTO request VALUES (?)", (str(i),))
        with pytest.raises(TransferError, match="request"):
            verify(db, other, tmp_path)
