"""Reference transitions and actual effects at the two public boundaries."""

from itertools import product
from pathlib import Path
from typing import Final

import pytest
from typing_extensions import override

from wakki_core.discord import Message
from wakki_core.domain import (
    Answer,
    Job,
    Letter,
    Post,
    Quotation,
    Receipt,
    RefusedError,
    Report,
    SessionId,
)
from wakki_core.simulation import FakeDiscord, peer
from wakki_core.simulation import manual_ledger as ledger
from wakki_core.store import ConflictingReceiptError, Store

from .traffic import GUILD, OWNER, ROOMS, source


def _letter(i: int) -> Letter:
    batch = source(i + 1)
    original = batch.access.accept(batch.events[i].d)
    assert original is not None
    return original


def _start(hub: Store) -> Job:
    _ = hub.receive(_letter(0))
    job = hub.claim("first")
    assert job is not None
    return job


def test_small_state_table_in_both_orders(tmp_path: Path) -> None:
    # Reference: while active, first matching result wins; replacement fences old calls.
    for sequence in product("raxb", repeat=3):
        directory = tmp_path / "".join(sequence)
        directory.mkdir()
        with ledger(directory / "state.db") as hub, peer(directory / "discord.db") as out:
            initial = active = _start(hub)
            expected: str | None = None
            for step in sequence:
                if step == "r":
                    replacement = hub.replace(active.identity, "second")
                    assert (replacement is not None) == (expected is None)
                    if replacement is not None:
                        active = replacement
                    continue
                sender = initial if step == "x" else active
                accepted = sender == active and expected in (None, step)
                answer = Answer(identity=sender.identity, parts=(step,))
                assert hub.answer(answer) == accepted
                if accepted:
                    expected = step
            assert hub.deliver(out) == int(expected is not None)
            assert [r.post.body for r in out.history()] == ([] if expected is None else [expected])


def test_same_work_waits_other_rooms_can_progress(tmp_path: Path) -> None:
    with ledger(tmp_path / "state.db") as hub:
        first = _start(hub)
        assert first.letter.content == ""
        assert first.letter.context[0].content == "인용문"
        assert hub.receive(first.letter) == first.identity.request
        second = hub.receive(_letter(19))
        assert hub.claim("busy") is None
        other = hub.receive(_letter(1))
        independent = hub.claim("another")
        assert independent is not None
        assert independent.identity.request == other
        assert independent.identity.session != first.identity.session
        for mismatch in (
            {"model": "wrong"},
            {"session": SessionId("other")},
            {"request": second},
            {"work": independent.identity.work},
        ):
            bad = first.identity.model_copy(update=mismatch)
            assert not hub.answer(Answer(identity=bad, parts=("wrong",)))
        assert hub.answer(Answer(identity=first.identity, parts=("ok",)))
        next_job = hub.claim("next")
        assert next_job is not None
        assert next_job.identity.request == second
        assert next_job.identity.session == first.identity.session


class _Unknown:
    def send(self, post: Post) -> Receipt:
        pytest.fail(f"retried without evidence: {post.part}")

    def reconcile(self, post: Post) -> None:
        assert post.position == 0


class _LostReply:
    def __init__(self, receiver: FakeDiscord) -> None:
        self.receiver: Final = receiver

    def send(self, post: Post) -> Receipt:
        _ = self.receiver.send(post)
        raise TimeoutError(post.part)

    def reconcile(self, post: Post) -> None:
        assert self.receiver.reconcile(post)
        raise TimeoutError(post.part)


def test_unknown_is_not_permission_to_resend_or_publish_a_report(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    now = 10.0
    monkeypatch.setattr("wakki_core.store.time", lambda: now)
    path = tmp_path / "state.db"
    with ledger(path) as hub, peer(tmp_path / "discord.db") as out:
        job = _start(hub)
        report = Report(work=job.identity.work, event="note", content="private", attachments=("a",))
        hub.report(report)
        hub.report(report)
        assert hub.answer(Answer(identity=job.identity, parts=("one", "two")))
        assert hub.deliver(_LostReply(out)) == 0
        assert len(list(hub.inbox())) == 2
        assert [r.post.body for r in out.history()] == ["one"]
    with ledger(path) as hub, peer(tmp_path / "discord.db") as out:
        assert hub.deliver(out) == 0
        now += 2
        assert hub.deliver(_Unknown()) == 0
        now += 4
        assert hub.deliver(_Unknown()) == 0
        reports = list(hub.inbox())
        assert len(reports) == 2
        assert reports[0] == report
        now += 8
        assert hub.deliver(out) == 1
        assert hub.deliver(out) == 1
        assert hub.deliver(out) == 0
        assert [r.post.body for r in out.history()] == ["one", "two"]


class _Wrong(_Unknown):
    @override
    def send(self, post: Post) -> Receipt:
        wrong = post.model_copy(update={"position": post.position + 1})
        return Receipt(post=wrong, message="1")


def test_receipt_for_another_part_does_not_unlock_next(tmp_path: Path) -> None:
    with ledger(tmp_path / "state.db") as hub:
        job = _start(hub)
        assert hub.answer(Answer(identity=job.identity, parts=("one", "two")))
        with pytest.raises(ConflictingReceiptError):
            _ = hub.deliver(_Wrong())
        assert hub.deliver(_Unknown()) == 0


def test_hub_cannot_acquire_a_second_send_right(tmp_path: Path) -> None:
    path = tmp_path / "state.db"
    with ledger(path), pytest.raises(BlockingIOError), ledger(path):
        pytest.fail("second writer acquired the same file")


def test_dm_system_and_forwarded_context_are_not_commands() -> None:
    access = source(1).access
    base = {"channel_id": ROOMS[0], "id": "12", "author": {"id": OWNER}, "content": ""}
    assert access.accept(Message.model_validate(base)) is None
    for kind in (6, 18):
        event = Message.model_validate({**base, "guild_id": GUILD, "type": kind})
        assert access.accept(event) is None
    event = Message.model_validate(
        {
            **base,
            "type": 19,
            "guild_id": GUILD,
            "referenced_message": {"id": "11", "content": "", "attachments": ({"id": "8"},)},
            "message_reference": {"message_id": "7"},
            "message_snapshots": ({"message": {"content": "원문"}},),
        }
    )
    accepted = access.accept(event)
    assert accepted is not None
    assert accepted.content == ""
    assert accepted.context == (
        Quotation(message="11", content="", attachments=("8",)),
        Quotation(message="7", content="원문", attachments=()),
    )


class _OneRoomRefused(_LostReply):
    @override
    def send(self, post: Post) -> Receipt:
        if post.source.room == ROOMS[0]:
            raise RefusedError(post.part)
        return self.receiver.send(post)


def test_refused_room_does_not_starve_other_rooms(tmp_path: Path) -> None:
    with ledger(tmp_path / "state.db") as hub, peer(tmp_path / "discord.db") as out:
        first = _start(hub)
        assert hub.answer(Answer(identity=first.identity, parts=("denied", "tail")))
        _ = hub.receive(_letter(1))
        other = hub.claim("other")
        assert other is not None
        assert hub.answer(Answer(identity=other.identity, parts=("allowed",)))
        assert hub.deliver(_OneRoomRefused(out)) == 2
        assert hub.deliver(out) == 0
        assert [r.post.body for r in out.history()] == ["allowed"]
        assert [r.work for r in hub.inbox()] == [first.identity.work]


def test_permanent_refusal_advances_same_room_without_another_restart(tmp_path: Path) -> None:
    with ledger(tmp_path / "state.db") as hub, peer(tmp_path / "discord.db") as out:
        first = _start(hub)
        assert hub.answer(Answer(identity=first.identity, parts=("denied", "tail")))
        _ = hub.receive(_letter(19))
        followup = hub.claim("next")
        assert followup is not None
        assert followup.identity.session == first.identity.session
        assert hub.answer(Answer(identity=followup.identity, parts=("next",)))
        assert hub.deliver(_OneRoomRefused(out)) == 1
        assert hub.deliver(out) == 1
        assert [r.post.body for r in out.history()] == ["next"]
