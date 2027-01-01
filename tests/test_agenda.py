"""Exercise the public and private consequences, not the shape of SQL."""

import sqlite3
from contextlib import ExitStack, closing
from dataclasses import replace
from datetime import datetime
from itertools import product
from pathlib import Path
from time import time
from typing import Final, Literal

import pytest
from pydantic import TypeAdapter
from typing_extensions import override

from wakki_core.agenda import Alarm, Routine
from wakki_core.board import Card, snapshot
from wakki_core.domain import (
    Address,
    Answer,
    CallId,
    DeferredError,
    Job,
    Letter,
    Occurrence,
    Post,
    Receipt,
    RefusedError,
    Report,
    Selection,
    WorkId,
    options,
)
from wakki_core.remote import Ticket
from wakki_core.reporting import Progress
from wakki_core.simulation import manual_ledger as ledger
from wakki_core.simulation import peer
from wakki_core.state import Room
from wakki_core.store import Store
from wakki_core.store import ledger as managed_ledger

DUE: Final = 1800000000


def number(when: int) -> str:
    return str((when - 1420070400) * 1000 << 22)


def original(when: int, room: str = "222", owner: str = "333") -> Letter:
    key = Address(service="discord", space="111", room=room, message=number(when))
    return Letter(source=key, author=owner, conversation=room, content="일반 글")


class RoomPeer:
    def __init__(self, when: int = DUE - 5) -> None:
        self.when: int = when
        self.sent: list[Receipt] = []

    def send(self, post: Post) -> Receipt:
        accepted = Receipt(post=post, message=number(self.when))
        self.sent.append(accepted)
        self.when += 1
        return accepted

    def reconcile(self, post: Post) -> Receipt | Literal[False]:
        for receipt in self.sent:
            if receipt.post == post:
                return receipt
        return False


def submit(hub: Store, sink: RoomPeer, letter: Letter, *, buttons: tuple[str, ...] = ()) -> Job:
    request = hub.receive(letter)
    job = hub.claim("single")
    assert job is not None
    assert job.identity.request == request
    assert hub.answer(Answer(identity=job.identity, parts=("결과",), buttons=buttons))
    assert hub.deliver(sink) == 1
    return job


def schedule(job: Job, key: str = "a") -> Alarm:
    return Alarm(
        key=key,
        request=job.identity.request,
        kind="promise",
        destination="room",
        note="기한",
        due=DUE,
    )


def test_owner_evidence_and_actor_matrix(tmp_path: Path) -> None:
    for n, (owner, later, same, actor, reverse) in enumerate(
        product(
            (False, True),
            (False, True),
            (False, True),
            ("lead", "assigned", "other"),
            (False, True),
        )
    ):
        with ledger(tmp_path / str(n)) as hub:
            sink = RoomPeer()
            job = submit(hub, sink, original(DUE - 20), buttons=("가", "나"))
            [q] = list(hub.decisions())
            evidence = original(
                DUE - 3 if later else DUE - 10, "222" if same else "444", "333" if owner else "555"
            )
            by: WorkId | Literal["lead"] = (
                "lead"
                if actor == "lead"
                else (job.identity.work if actor == "assigned" else WorkId("another"))
            )
            expected = owner and later and (actor == "lead" or (actor == "assigned" and same))
            if reverse:
                assert not hub.resolve(q.part, evidence.source, by=by)
            _ = hub.receive(evidence)
            assert hub.resolve(q.part, evidence.source, by=by) == expected
            assert not hub.resolve(q.part, evidence.source, by=by)
            assert bool(list(hub.decisions())) != expected


def test_first_answer_continues_once(tmp_path: Path) -> None:
    for n, (first, running, reverse) in enumerate(
        product(("click", "reply", "stop"), (False, True), (False, True))
    ):
        path = tmp_path / str(n)
        sink = RoomPeer()
        source = original(DUE - 20)
        labels = ("멈춰", "no")
        with ledger(path) as hub:
            _ = hub.receive(source)
            job = hub.claim("single")
            assert job
            if running:
                event = Progress(call=job.identity.call, event="ask", content="?", buttons=labels)
                _ = hub.progress(event, handler="work")
            else:
                assert hub.answer(Answer(identity=job.identity, parts=("?",), buttons=labels))
            assert hub.deliver(sink) == 1
            [receipt] = sink.sent
            target = source.source.model_copy(update={"message": receipt.message})
            choices = options(receipt.post.part, labels)
            code, label = choices[int(reverse)]
            if first == "reply":
                hub.accept_owner(original(DUE - 4), None, reply=target.message)
            if first == "stop":
                hub.stop(source.source)
            assert hub.press(target, code, "998") == (first == "click")
            assert not hub.press(target, choices[int(not reverse)][0], "999")
            if running:
                assert not hub.claim("single")
                if first != "stop":
                    assert hub.answer(Answer(identity=job.identity, parts=("done",)))
        with ledger(path) as hub:
            assert not hub.press(target, code, "998")
            follow = hub.claim("single")
            if first == "stop":
                assert not follow
                continue
            assert follow
            assert follow.identity.session == job.identity.session
            if first == "click":
                assert isinstance(follow.payload, Selection)
                assert (follow.payload.content, follow.payload.question) == (label, "?")
                assert follow.payload.asked_by == job.identity.call
            else:
                assert follow.payload == original(DUE - 4)
            assert hub.answer(Answer(identity=follow.identity, parts=("continued",)))
            assert not hub.claim("single")
            while hub.deliver(sink):
                pass
            assert [r.post.body for r in sink.sent].count("continued") == 1
            assert sink.sent[-1].post.source == follow.letter.source.model_copy(
                update={"message": source.source.message if first == "click" else number(DUE - 4)}
            )


def test_stop_follows_only_the_receipted_call(tmp_path: Path) -> None:
    cases = list(product(("waiting", "running", "posting"), (False, True)))
    for n, (state, reply_to_final) in enumerate(cases + cases[::-1]):
        sink = RoomPeer(DUE - 10)
        with ledger(tmp_path / str(n)) as hub:
            owner = original(DUE - 30)
            _ = hub.receive(owner)
            job = hub.claim("single")
            assert job
            progress = Progress(call=job.identity.call, event="ask", content="?", buttons=("go",))
            _ = hub.progress(progress, handler="work")
            assert hub.deliver(sink) == 1
            [question] = sink.sent
            target = owner.source.model_copy(update={"message": question.message})
            [(code, _label)] = options(question.post.part, ("go",))
            assert hub.answer(Answer(identity=job.identity, parts=("first",)))
            assert hub.deliver(sink) == 1
            ref = sink.sent[-1].message if reply_to_final else question.message
            assert hub.press(target, code, number(DUE - 7))
            child = hub.claim("single") if state != "waiting" else None
            if state == "posting":
                assert child
                assert hub.answer(Answer(identity=child.identity, parts=("not sent",)))
            unrelated = hub.receive(original(DUE - 5))
            stop = original(DUE - 1).model_copy(update={"content": "멈춰"})
            hub.accept_owner(stop, None, reply=ref)
            hub.accept_owner(stop, None, reply=ref)
            if state == "running":
                assert child
                assert hub.stopped(child.identity.call)
            assert hub.fire(DUE) == 1
            assert hub.deliver(sink) == 1
            assert "멈춤을 요청" in sink.sent[-1].post.body
            assert not hub.deliver(sink)
            other = hub.claim("single")
            assert other
            assert other.identity.request == unrelated


def test_two_decisions_one_owner_letter_and_click_races(tmp_path: Path) -> None:
    with ledger(tmp_path / "ledger") as hub:
        sink = RoomPeer()
        first = submit(hub, sink, original(DUE - 20), buttons=("예", "아니요"))
        _ = submit(hub, sink, original(DUE - 19))
        assert hub.question(sink.sent[-1].post.part)
        questions = list(hub.decisions())
        assert len(questions) == 2
        new = original(DUE - 18)
        _ = submit(hub, sink, new, buttons=("예", "아니요"))
        receipt = sink.sent[-1]
        address = new.source.model_copy(update={"message": receipt.message})
        codes = options(receipt.post.part, receipt.post.buttons)
        assert hub.press(address, codes[1][0], "1")
        assert not hub.press(address, codes[0][0], "2")
        evidence = original(DUE - 1)
        _ = hub.receive(evidence)
        assert not hub.resolve(receipt.post.part, evidence.source, by="lead")
        for q in reversed(questions):
            assert hub.resolve(q.part, evidence.source, by=first.identity.work)
        assert not list(hub.decisions())
        assert not hub.press(
            first.letter.source.model_copy(update={"message": sink.sent[0].message}),
            options(sink.sent[0].post.part, ("예", "아니요"))[0][0],
            "3",
        )


def test_promise_completion_matrix(tmp_path: Path) -> None:
    for n, (same, delta, reverse) in enumerate(product((False, True), (-1, 0, 1), (True, False))):
        with ledger(tmp_path / str(n)) as hub:
            sink = RoomPeer(DUE + delta)
            letter = original(DUE - 20)
            request = hub.receive(letter)
            first = hub.claim("single")
            assert first is not None
            item = schedule(first)
            assert request == item.request
            assert hub.schedule(item)
            assert not hub.schedule(item)
            assert hub.answer(Answer(identity=first.identity, parts=("결과",)))
            assert hub.deliver(sink) == 1
            proof = letter.source.model_copy(
                update={"message": sink.sent[0].message, "room": "222" if same else "444"}
            )
            if reverse:
                assert hub.cancel(item.key)
            done = same and delta < 0 and not reverse
            assert hub.fulfill(item.key, proof) == done
            assert not hub.fulfill(item.key, proof)
            assert hub.obligation(item.key) == (reverse, sink.sent[0].post.part if done else None)
            assert hub.fire(DUE - 1) == 0
            assert hub.fire(DUE) == int(not done and not reverse)
            assert hub.fire(DUE + 1) == 0
            assert hub.deliver(sink) == int(not done and not reverse)
            assert not hub.cancel(item.key)


def test_same_promise_in_two_rooms_closes_only_one(tmp_path: Path) -> None:
    with ledger(tmp_path / "ledger") as hub:
        sink = RoomPeer()
        for room in ("222", "444"):
            job = submit(hub, sink, original(DUE - 9, room))
            assert hub.schedule(schedule(job, room))
        assert isinstance(sink.sent[0].post.source, Address)
        proof = sink.sent[0].post.source.model_copy(update={"message": sink.sent[0].message})
        assert not hub.fulfill("444", proof)
        assert hub.fulfill("222", proof)
        assert hub.fire(DUE) == 1
        assert hub.deliver(sink) == 1
        assert sink.sent[-1].post.source.room == "444"


def test_reminders_repeat_cancel_and_private_inbox(tmp_path: Path) -> None:
    path = tmp_path / "ledger"
    sink = RoomPeer()
    with ledger(path) as hub:
        job = submit(hub, sink, original(DUE - 10))
        public = Alarm(
            key="r",
            request=job.identity.request,
            kind="timer",
            destination="room",
            due=DUE,
            period=60,
            note="공개",
        )
        assert hub.schedule(public)
        assert hub.schedule(
            public.model_copy(update={"key": "l", "destination": "lead", "note": "비공개"})
        )
        assert hub.fire(DUE) == 2
    with ledger(path) as hub:
        assert hub.fire(DUE) == 0
        assert hub.fire(DUE + 59) == 0
        assert hub.deliver(sink) == 1
        assert hub.fire(DUE + 60) == 2
        assert hub.cancel("r")
        assert hub.deliver(sink) == 0
        assert hub.fire(DUE + 120) == 1
        assert [r.post.body for r in sink.sent] == ["결과", "공개"]
        assert len(list(hub.inbox())) == 3
        assert hub.cancel("l")
        assert hub.fire(DUE + 180) == 0


def stamp(value: str) -> int:
    return int(datetime.fromisoformat(value).timestamp())


def test_wall_clock_slots() -> None:
    fold = Routine(clock="01:30", zone="America/New_York", weekdays=(7,))
    assert fold.slot(stamp("2026-11-01T06:30Z"), future=False) == stamp("2026-11-01T05:30Z")
    assert fold.slot(stamp("2026-11-01T05:30Z"), future=True) == stamp("2026-11-08T06:30Z")
    gap = Routine(clock="02:30", zone="America/New_York", weekdays=(7,))
    assert gap.slot(stamp("2026-03-01T07:30Z"), future=True) == stamp("2026-03-15T06:30Z")
    assert gap.slot(stamp("2026-03-08T07:30Z"), future=False) == stamp("2026-03-01T07:30Z")
    with pytest.raises(ValueError, match="Not/AZone"):
        _ = Routine(clock="09:00", zone="Not/AZone").slot(DUE, future=True)


def register_routine(hub: Store, job: Job, first: int) -> Alarm:
    item = Alarm(
        key="repeat",
        kind="routine",
        request=job.identity.request,
        note=job.letter.content,
        due=first,
        routine=Routine(clock="09:00", zone="Asia/Seoul", weekdays=(1, 2, 3, 4, 5)),
        destination="room",
    )
    with pytest.raises(ValueError, match="repeat"):
        _ = hub.schedule(item.model_copy(update={"note": "not authorized"}))
    assert hub.schedule(item)
    assert not hub.schedule(item)
    assert hub.fire(first - 1) == 0
    assert hub.fire(first) == 1
    assert hub.fire(first) == 0
    return item


def test_routine_matrix(tmp_path: Path) -> None:
    path = tmp_path / "ledger"
    first = stamp("2027-01-01T00:00Z")
    owner = original(first - 100).model_copy(update={"attachments": ("a",)})
    room = Room("discord", "111", "222")
    sink = RoomPeer()
    cases = list(product((False, True), repeat=3))
    for n, (cancel, stop, delete) in enumerate(cases + cases[::-1]):
        ledger_path = path.with_suffix(f".{n}")
        with ledger(ledger_path) as hub:
            job = submit(hub, sink, owner)
            item = register_routine(hub, job, first)
            assert hub.deliver(sink) == 0
        with ledger(ledger_path) as hub:
            assert list(hub.unfinished(room)) == [owner]
            current = hub.claim("single")
            assert current
            assert current.identity != job.identity
            assert isinstance(current.payload, Occurrence)
            assert current.payload.original == owner.source.message
            assert not current.payload.attachments
            assert current.payload.content == owner.content
            missed = stamp("2027-01-06T00:00Z")
            assert not hub.fire(missed)
            if cancel:
                assert hub.cancel(item.key)
            if stop:
                hub.accept_owner(original(first + 1).model_copy(update={"content": "멈춰"}), None)
                assert hub.fire(first) == 1
                assert hub.deliver(sink) == 1
                assert "멈춤을 요청" in sink.sent[-1].post.body
            if delete:
                hub.stop(owner.source)
            if stop or delete:
                assert hub.stopped(current.identity.call)
            else:
                assert hub.answer(Answer(identity=current.identity, parts=("이번 결과",)))
                assert hub.deliver(sink) == 1
                assert sink.sent[-1].post.source == owner.source
            assert hub.fire(missed) == int(not (delete or cancel))
            assert hub.fire(first) == hub.fire(missed) == 0
            following = hub.claim("single")
            assert bool(following) == (not delete and not cancel)
            if following:
                assert following.identity.request != current.identity.request
                assert hub.answer(Answer(identity=following.identity, parts=("밀린 결과",)))
                assert hub.fire(missed) == 0
                assert hub.claim("single") is None


def test_status_is_read_only_and_private(tmp_path: Path) -> None:
    path = tmp_path / "ledger"
    assert snapshot(path) == b"[]"
    assert not path.exists()
    with ledger(path) as hub:
        sink = RoomPeer()
        job = submit(hub, sink, original(DUE - 20), buttons=("선택",))
        hub.report(
            Report(
                work=job.identity.work,
                event="secret-event",
                content="private",
                attachments=("attachment",),
            )
        )
        _ = hub.begin(Room("discord", "111", "222"), "0")
        raw = snapshot(path)
        [card] = TypeAdapter(list[Card]).validate_json(raw)
        assert card.key == job.identity.work
        assert len(card.dialogs) == 1
        assert card.open_questions == 1
        assert card.thread == "discord:222"
        assert card.room == "222"
        assert card.thread_id is None
        assert card.folder == str(hub.default_folder)
        assert card.opened_ms > 0
        for text in ("secret-event", "private", "attachment", "일반 글", "결과"):
            assert text not in raw.decode()


def test_undelivered_alert_once(tmp_path: Path) -> None:
    with ledger(tmp_path / "ledger") as hub:
        _ = hub.receive(original(DUE - 10))
        job = hub.claim("single")
        assert job is not None
        assert hub.answer(Answer(identity=job.identity, parts=("첫째", "둘째")))
        hub.monitor(int(time()) + 20)
        assert not list(hub.inbox())
        hub.monitor(int(time()) + 40)
        hub.monitor(int(time()) + 80)
        assert len(list(hub.inbox())) == 1
        assert hub.deliver(RoomPeer()) == 1


class Delayed(RoomPeer):
    @override
    def send(self, post: Post) -> Receipt:
        raise DeferredError(120, limited=True)


class LostWarning(RoomPeer):
    @override
    def send(self, post: Post) -> Receipt:
        _ = super().send(post)
        raise TimeoutError


@pytest.mark.parametrize(("rejected", "lost", "reverse"), list(product((False, True), repeat=3)))
def test_warning_is_not_blocked_or_recursive(
    tmp_path: Path, *, rejected: bool, lost: bool, reverse: bool
) -> None:
    path = tmp_path / "ledger"
    now = int(time())
    with ledger(path) as hub:
        src = original(DUE)
        _ = hub.receive(src)
        job = hub.claim("single")
        assert job is not None
        assert hub.answer(Answer(identity=job.identity, parts=("private answer",)))
        if reverse:
            hub.monitor(now + 40)
        assert hub.deliver(Refused() if rejected else Delayed()) == int(rejected)
        if not reverse and not rejected:
            assert hub.fire(now) == 0
        hub.monitor(now + 40)
        assert hub.fire(now + 40) == 1
        sink = LostWarning() if lost else Refused()
        assert hub.deliver(sink) == 1
        assert len(sink.sent) == int(lost)
        for receipt in sink.sent:
            assert receipt.post.source == src.source
            assert receipt.post.body == (
                "Delivery was delayed or rejected. The message may already have arrived."
            )
    with ledger(path) as hub:
        hub.monitor(now + 100)
        assert hub.fire(now + 100) == 0
        assert hub.deliver(sink) == 0
        assert list(hub.inbox())


@pytest.mark.parametrize(("reports", "requests"), list(product((0, 1, 3), (1, 2))))
def test_one_delay_per_request(tmp_path: Path, reports: int, requests: int) -> None:
    with ledger(tmp_path / "ledger") as hub:
        for i in range(requests):
            _ = hub.receive(original(DUE + i))
            job = hub.claim("single")
            assert job is not None
            for n in range(reports):
                item = Progress(call=job.identity.call, event=str(n), content="progress")
                _ = hub.progress(item, handler="work")
            assert hub.answer(Answer(identity=job.identity, parts=("final",)))
        assert hub.deliver(Delayed()) == 0
        now = int(time()) + 45
        hub.monitor(now)
        hub.monitor(now)
        assert hub.fire(now) == requests
        sink = RoomPeer()
        assert hub.deliver(sink) == requests
        assert hub.deliver(sink) == 0
        sources = [r.post.source for r in sink.sent]
        for i in range(requests):
            assert sources.count(original(DUE + i).source) == 1


def _schema(db: sqlite3.Connection, folder: Path, version: int) -> None:
    package = Path(__file__).parents[1] / "wakki_core"
    db.create_function("initial_policy", 0, lambda: '{"manual":true}')
    db.create_function("initial_folder", 0, lambda: str(folder))
    db.create_function("had_folders", 0, lambda: 0)
    db.create_function("bound_input", 1, str)
    for script in ("schema.sql", *(f"v{i}.sql" for i in range(2, version + 1))):
        _ = db.executescript((package / script).read_text(encoding="utf-8"))


def _old_job(db: sqlite3.Connection, old: Store) -> Job:
    request = old.receive(original(DUE))
    _ = db.execute(
        """INSERT INTO invocation SELECT 'old',request_id,session_id,'single','running'
           FROM pending WHERE request_id=?""",
        (request,),
    )
    job = old.job(CallId("old"))
    assert job
    return job


@pytest.mark.parametrize("clicked", [False, True])
def test_v28_open_question_only(tmp_path: Path, *, clicked: bool) -> None:
    path = tmp_path / "ledger"
    sink = RoomPeer(DUE + 1)
    with closing(sqlite3.connect(path)) as db, db:
        _schema(db, tmp_path, 28)
        old = Store(db)
        job = _old_job(db, old)
        assert old.answer(Answer(identity=job.identity, parts=("?",), buttons=("go",)))
        assert old.deliver(sink) == 1
        [sent] = sink.sent
        [(code, _label)] = options(sent.post.part, sent.post.buttons)
        target = job.letter.source.model_copy(update={"message": sent.message})
        if clicked:
            _ = db.execute(
                "UPDATE button SET interaction='42',clicked_on=? WHERE code=?", (sent.message, code)
            )
    with ledger(path) as hub:
        assert not hub.claim("single")
        assert hub.press(target, code, "43") != clicked
        assert bool(hub.claim("single")) != clicked
    [backup] = tmp_path.glob("ledger.*.v28")
    with closing(sqlite3.connect(backup)) as db:
        assert db.execute("PRAGMA user_version").fetchone() == (28,)


def test_routine_question_rechecks_the_original(tmp_path: Path) -> None:
    owner = original(DUE - 20)
    sink = RoomPeer()
    room = Room("discord", "111", "222")
    with ledger(tmp_path / "ledger") as hub:
        job = submit(hub, sink, owner)
        _ = register_routine(hub, job, stamp("2027-01-01T00:00Z"))
        run = hub.claim("single")
        assert run
        assert hub.answer(Answer(identity=run.identity, parts=("?",), buttons=("go",)))
        assert hub.deliver(sink) == 1
        sent = sink.sent[-1]
        [(code, _label)] = options(sent.post.part, sent.post.buttons)
        target = owner.source.model_copy(update={"message": sent.message})
        scan = hub.begin(room, "0")
        assert hub.press(target, code, "998")
        assert not hub.claim("single")
        assert list(hub.unfinished(room)) == [owner]
        hub.finish(scan, sent.message)
        follow = hub.claim("single")
        assert follow
        assert isinstance(follow.payload, Selection)
        assert follow.payload.asked_by == run.identity.call
        assert hub.origin(follow.identity.call) == owner.source
        hub.stop(owner.source)
        assert hub.stopped(follow.identity.call)


def test_v27_repeat_still_posts_without_starting_work(tmp_path: Path) -> None:
    path = tmp_path / "ledger"
    with closing(sqlite3.connect(path)) as db, db:
        _schema(db, tmp_path, 27)
        old = Store(db)
        job = _old_job(db, old)
        assert old.answer(Answer(identity=job.identity, parts=("ok",)))
        alarm = schedule(job).model_copy(update={"kind": "timer", "period": 60})
        _ = db.execute(
            "INSERT INTO alarm(alarm_id,request_id,spec) VALUES (?,?,?)",
            (alarm.key, alarm.request, alarm.model_dump_json(exclude={"routine"})),
        )
    sink = RoomPeer()
    with ledger(path) as hub:
        assert hub.fire(DUE) == 1
        assert hub.deliver(sink) == hub.deliver(sink) == 1
        assert hub.fire(DUE + 120) == hub.deliver(sink) == 1
        assert [r.post.body for r in sink.sent] == ["ok", "기한", "기한"]
        assert hub.claim("single") is None
    [backup] = tmp_path.glob("ledger.*.v27")
    with closing(sqlite3.connect(backup)) as db:
        assert db.execute("PRAGMA user_version").fetchone() == (27,)


def test_v25_pending_reply_and_reminder(tmp_path: Path) -> None:
    path = tmp_path / "ledger"
    with closing(sqlite3.connect(path)) as db, db:
        _schema(db, tmp_path, 25)
        old = Store(db)
        job = _old_job(db, old)
        assert old.answer(Answer(identity=job.identity, parts=("기존 답",)))
        assert old.schedule(schedule(job))
    with ledger(path) as hub:
        sink = RoomPeer()
        assert hub.fire(DUE) == 1
        assert hub.deliver(sink) == 1
        assert hub.deliver(sink) == 1
        assert [r.post.body for r in sink.sent] == ["기존 답", "기한"]
    [backup] = tmp_path.glob("ledger.*.v25")
    with closing(sqlite3.connect(backup)) as db:
        assert db.execute("PRAGMA user_version").fetchone() == (25,)
        assert db.execute("SELECT posted FROM part").fetchall() == [(None,)]


def test_replay_private_events_from_v20(tmp_path: Path) -> None:
    path = tmp_path / "ledger"
    old = {
        "undelivered:b": "r/b: 미전달",
        "deferred:p": "게시 재시도 대기: discord:111/222/p 조각 1",
        "unknown:p": "게시 여부 확인 필요: discord:111/222/p 조각 1",
        "refused:p": "게시 거부: discord:111/222/p 조각 1",
        "edit:e": "e: 게시 수정 확인 필요",
        "remote:unconfirmed:t": "r/t: 원격 종료 미확인",
        "remote:not-started:u": "r/u: 원격 실행 전 시작 실패",
        "remote:exit:v": "r/v: 종료 코드 7",
        "check:c": "점검 무응답",
        "alarm:a": "r/a/0: 알림",
        "late:a": "a: 연결 끊김 중 약속 기한 경과",
    }
    work = WorkId("w")
    saved = [Report(work=work, event=k, content=v) for k, v in old.items()]
    with closing(sqlite3.connect(path)) as db, db:
        _schema(db, tmp_path, 20)
        _ = db.execute(
            """INSERT INTO work(work_id,session_id,service,space,room,conversation)
               VALUES ('w','s','discord','111','222','222')"""
        )
        _ = db.executemany(
            "INSERT INTO inbox VALUES (?,?,?)",
            [(work, r.event, r.model_dump_json()) for r in saved],
        )
    for text, expected in (("Updated wording", len(saved)), ("Another translation", 0)):
        with ledger(path) as hub:
            for report in saved:
                hub.report(report.model_copy(update={"content": text}))
            assert list(hub.inbox()) == saved
            pending = list(hub.private_pending())
            assert len(pending) == expected
            for number, _body in pending:
                hub.ack_private(number)


def test_remote_result_attached_once(tmp_path: Path) -> None:
    with ledger(tmp_path / "ledger") as hub:
        job = submit(hub, RoomPeer(), original(DUE - 20))
        ticket = Ticket("run1", job.identity.call, tmp_path, "compute", ("command", "args"))
        assert hub.reserve(ticket)
        hub.missing_remote()
        assert not hub.reserve(ticket)
        assert hub.remote_exit(ticket) is None
        hub.finish_remote(ticket, 7)
        assert not hub.reserve(ticket)
        assert hub.remote_exit(ticket) == 7
        hub.finish_remote(ticket, 7)
        with pytest.raises(FileExistsError):
            hub.finish_remote(ticket, 0)
        with pytest.raises(LookupError):
            _ = hub.remote_exit(replace(ticket, argv=("other",)))
        assert len(list(hub.inbox())) == 2
        assert all(n.work == job.identity.work for n in hub.inbox())


@pytest.mark.parametrize("conflict", [False, True])
def test_migrate_live_parts_buttons_and_echo(tmp_path: Path, *, conflict: bool) -> None:
    path = tmp_path / "ledger"
    package = Path(__file__).parents[1] / "wakki_core"
    letter = original(DUE - 10)
    with closing(sqlite3.connect(path)) as db, db:
        _ = db.execute("PRAGMA foreign_keys=ON")
        for script in ("schema.sql", "v2.sql", "v3.sql"):
            _ = db.executescript((package / script).read_text(encoding="utf-8"))
        _ = db.execute("INSERT INTO work VALUES ('w','s','discord','111','222','222',0)")
        _ = db.execute("INSERT INTO request VALUES ('r','s',?)", (letter.model_dump_json(),))
        _ = db.execute("INSERT INTO invocation VALUES ('c','r','s','m','answered')")
        _ = db.execute("INSERT INTO part VALUES ('p','c',0,'result',1,0,NULL,0,'[]')")
        _ = db.execute(
            """INSERT INTO button(code,label,part_id,interaction,clicked_on)
               VALUES ('p:0','yes','p','9','8')"""
        )
        _ = db.execute("INSERT INTO echo VALUES ('p','8')")
        if conflict:
            _ = db.execute("UPDATE part SET posted='8' WHERE part_id='p'")
            _ = db.execute("INSERT INTO button VALUES ('p:1','no','p','8','10')")
        _ = db.execute("INSERT INTO inspection VALUES ('c',0,1)")
    with ledger(path) as hub, peer(tmp_path / "out") as sink:
        hub.monitor(int(time()) + 40)
        assert [r.event for r in hub.inbox()] == (["choices:p"] if conflict else [])
        assert hub.deliver(sink) == 0  # Migration consumed the directly bound receipt.
        assert not list(sink.history())
        assert list(hub.clicks()) == ([] if conflict else [("w", "p:0", "9")])
        if conflict:
            [question] = list(hub.decisions())
            evidence = original(DUE - 1)
            _ = hub.receive(evidence)
            assert hub.resolve(question.part, evidence.source, by="lead")
        assert not list(hub.decisions())
    with closing(sqlite3.connect(path)) as db:
        assert not db.execute("PRAGMA foreign_key_check").fetchall()
    [backup] = list(tmp_path.glob("*.v3"))
    with closing(sqlite3.connect(backup)) as db:
        assert db.execute("PRAGMA user_version").fetchone() == (3,)


def test_replay_real_snowflake_proof(tmp_path: Path) -> None:
    letter = original(1753856200)
    key = letter.source.model_copy(update={"message": "1400000000000000000"})
    with ledger(tmp_path / "ledger") as hub, peer(tmp_path / "out") as sink:
        _ = hub.receive(letter.model_copy(update={"source": key}))
        job = hub.claim("single")
        assert job is not None
        assert hub.schedule(schedule(job).model_copy(update={"due": max(DUE, int(time()) + 60)}))
        assert hub.answer(Answer(identity=job.identity, parts=("정리",), buttons=("선택",)))
        assert hub.deliver(sink) == 1
        [r] = list(sink.history())
        earlier = original(1753856201)
        _ = hub.receive(earlier)
        assert not hub.resolve(r.post.part, earlier.source, by="lead")
        assert hub.fulfill("a", key.model_copy(update={"message": r.message}))


def test_last_part_after_due_is_late(tmp_path: Path) -> None:
    with ledger(tmp_path / "ledger") as hub:
        sink = RoomPeer(DUE - 1)
        _ = hub.receive(original(DUE - 30))
        job = hub.claim("single")
        assert job is not None
        item = schedule(job)
        assert hub.schedule(item)
        with pytest.raises(FileExistsError):
            _ = hub.schedule(item.model_copy(update={"due": DUE + 1}))
        assert hub.answer(Answer(identity=job.identity, parts=("하나", "둘")))
        assert hub.deliver(sink) == 1
        sink.when += 1
        assert hub.deliver(sink) == 1
        for r in sink.sent:
            assert isinstance(r.post.source, Address)
            assert not hub.fulfill("a", r.post.source.model_copy(update={"message": r.message}))
        assert hub.fire(DUE + 2) == 1


class Interrupted(RoomPeer):
    @override
    def send(self, post: Post) -> Receipt:
        raise InterruptedError(post.part)


class Refused(RoomPeer):
    @override
    def send(self, post: Post) -> Receipt:
        raise RefusedError(post.part)


def test_cancel_interrupted_occurrence_and_monitor_refusal(tmp_path: Path) -> None:
    with ledger(tmp_path / "ledger") as hub:
        sink = RoomPeer()
        job = submit(hub, sink, original(DUE - 15))
        item = Alarm(
            key="a",
            request=job.identity.request,
            kind="timer",
            destination="room",
            due=DUE,
            period=60,
            note="알림",
        )
        assert hub.schedule(item)
        assert hub.fire(DUE) == 1
        with pytest.raises(InterruptedError):
            _ = hub.deliver(Interrupted())
        assert hub.cancel(item.key) == {
            "cancelled": True,
            "notice": "This reminder may already have been sent.",
        }
        _ = hub.deliver(sink)
        assert len(sink.sent) == 1
        assert hub.schedule(item.model_copy(update={"key": "b"}))
        assert hub.fire(DUE + 60) == 1
        assert hub.deliver(Refused()) == 1
        hub.monitor(int(time()) + 40)
        assert len(list(hub.inbox())) == 1


def test_upgrade_open_episodes_from_v23(tmp_path: Path) -> None:
    path = tmp_path / "ledger"
    with closing(sqlite3.connect(path)) as db, db:
        _schema(db, tmp_path, 23)
        previous = Store(db)
        job = _old_job(db, previous)
        key = job.identity
        _ = db.execute("INSERT INTO runner_alert VALUES (?)", (key.call,))
        _ = db.execute("INSERT INTO opening VALUES (?,4,300)", (key.call,))
        pending = previous.receive(original(DUE, room="444"), unassigned=True)
        _ = db.execute("INSERT INTO folder_hold VALUES (?,'assigned')", (pending,))
        old = Report(work=key.work, event=f"run:{key.call}:profile-unavailable", content="old")
        previous.report(old)
        [(receipt, _)] = previous.private_pending()
        previous.ack_private(receipt)
    for expected in (2, 0):
        with ledger(path) as hub:
            hub.runner_alert(key.call, old.model_copy(update={"content": "new"}))
            hub.opening_failed(key, 400)
            events = list(hub.inbox())
            assert events[0] == old
            assert len(events) == 3
            outstanding = list(hub.private_pending())
            assert len(outstanding) == expected
            for number, _ in outstanding:
                hub.ack_private(number)
    with closing(sqlite3.connect(path)) as db:
        assert db.execute("PRAGMA foreign_key_check").fetchall() == []
        assert db.execute("SELECT * FROM folder_hold").fetchall() == [
            (pending, "assigned", '["assigned"]')
        ]
        assert db.execute("SELECT failures,retry FROM opening").fetchone() == (4, 460)
    [backup] = tmp_path.glob("ledger.*.v23")
    with closing(sqlite3.connect(backup)) as db:
        assert db.execute("PRAGMA user_version").fetchone() == (23,)
        assert db.execute("SELECT * FROM opening").fetchone() == (key.call, 4, 300)


def test_runner_alert_episodes(tmp_path: Path) -> None:
    causes = {
        "response": "resume",
        "resume": "settlement",
        "profile-unavailable": "session",
    }
    cases = product(causes, (False, True), (False, True), (False, True))
    for i, (code, different, reopen, restart) in enumerate(cases):
        path = tmp_path / str(i)
        with ExitStack() as stack:
            hub = stack.enter_context(managed_ledger(path))
            _ = hub.receive(original(DUE - 30))
            job = hub.claim()
            assert job is not None
            key = job.identity
            first = Report(work=key.work, event=f"run:{key.call}:{code}", content="first")
            hub.runner_alert(key.call, first)
            [(receipt, _)] = hub.private_pending()
            hub.ack_private(receipt)
            if reopen:
                assert hub.issue(key, tmp_path / "session", 1)
            if restart:
                stack.close()
                hub = stack.enter_context(managed_ledger(path))
            next_code = causes[code] if different else code
            again = Report(work=key.work, event=f"run:{key.call}:{next_code}", content="again")
            hub.runner_alert(key.call, again)
            hub.runner_alert(key.call, again.model_copy(update={"content": "reworded"}))
            expected = ["first", "again"] if different or reopen else ["first"]
            assert [r.content for r in hub.inbox()] == expected
            assert len(list(hub.private_pending())) == int(different or reopen)
            assert hub.fire(DUE) == 1 + int(reopen)
            sink = RoomPeer()
            while hub.deliver(sink):
                continue
            assert len(sink.sent) == 1 + int(reopen)
            assert all(
                r.post.body == "I couldn't verify that this task is running normally."
                for r in sink.sent
            )


def test_opening_alert_rearms_after_resume(tmp_path: Path) -> None:
    path = tmp_path / "ledger"
    with ledger(path) as hub:
        _ = hub.receive(original(DUE))
        job = hub.claim("single")
        assert job is not None
    for turn in range(2):
        with ledger(path) as hub:
            if turn:
                assert hub.resume_opening(job.identity.call)
            for attempt in range(6):
                hub.opening_failed(job.identity, attempt * 100)
                assert len(list(hub.private_pending())) == int(attempt >= 3)
            [(number, _)] = hub.private_pending()
            hub.ack_private(number)
        with ledger(path) as hub:
            hub.opening_failed(job.identity, 700)
            assert not list(hub.private_pending())
            assert len(list(hub.inbox())) == turn + 1


def test_private_alarm_survives_removal_and_status_is_closed(tmp_path: Path) -> None:
    path = tmp_path / "ledger"
    with managed_ledger(path) as hub:
        _ = hub.receive(original(DUE - 30))
        job = hub.claim()
        assert job is not None
        hub.runner_alert(
            job.identity.call, Report(work=job.identity.work, event="err", content="종료")
        )
        [held] = TypeAdapter(list[Card]).validate_json(snapshot(path))
        assert held.agent == "gone"
        assert not held.live
        assert hub.issue(job.identity, tmp_path / "session", 1)
        [resumed] = TypeAdapter(list[Card]).validate_json(snapshot(path))
        assert resumed.live
        assert resumed.agent == "working"
        assert hub.schedule(schedule(job).model_copy(update={"destination": "lead"}))
        hub.remove_room(Room("discord", "111", "222"))
        assert hub.fire(DUE) == 1
        assert len(list(hub.inbox())) == 2
        [closed] = TypeAdapter(list[Card]).validate_json(snapshot(path))
        assert closed.closed_ms is not None
        assert closed.status == "closed"
        assert not closed.live


def test_revision_while_reserved_but_unsent(tmp_path: Path) -> None:
    with ledger(tmp_path / "ledger") as hub:
        letter = original(DUE - 30)
        _ = hub.receive(letter)
        job = hub.claim("single")
        assert job is not None
        revised = letter.model_copy(update={"content": "수정본"})
        assert hub.revise(revised)
        hub.release_unsent(job.identity.call)
        replacement = hub.claim("single")
        assert replacement is not None
        assert replacement.letter == revised
