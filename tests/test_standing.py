"""One room and original decision for every external effect, and one hold per publication."""

from itertools import product
from pathlib import Path

import pytest
from pydantic import TypeAdapter
from typing_extensions import override

from wakki_core.domain import Address, CallId, PartId, Post, Receipt, WorkId
from wakki_core.simulation import manual_ledger as ledger
from wakki_core.state import Room
from wakki_core.store import Store
from wakki_core.transport import fragments

from .test_agenda import DUE, RoomPeer, number, original, schedule, submit


def _alarm(hub: Store, sink: RoomPeer, note: str) -> tuple[CallId, WorkId, list[Post]]:
    job = submit(hub, sink, original(DUE - 20))
    item = schedule(job).model_copy(update={"kind": "timer", "note": note})
    assert hub.schedule(item)
    assert hub.fire(DUE) == 1
    parts = TypeAdapter(list[tuple[str, str, str, str | None, int, int, float]]).validate_python(
        hub.references()["parts"]
    )
    waiting = [part for _, part, _, posted, *_ in parts if posted is None]
    posts = [
        Post(source=job.letter.source, part=PartId(part), position=n, body=body)
        for n, (part, body) in enumerate(zip(waiting, fragments(note), strict=True))
    ]
    return job.identity.call, job.identity.work, posts


@pytest.mark.parametrize(("scanning", "deleted"), list(product((False, True), repeat=2)))
def test_every_effect_reads_the_same_room_and_original(
    tmp_path: Path, *, scanning: bool, deleted: bool
) -> None:
    with ledger(tmp_path / "ledger") as hub:
        sink = RoomPeer()
        call, _, [post] = _alarm(hub, sink, "알림")
        answered = sink.sent[0].post
        assert hub.question(answered.part)
        proof = original(DUE - 1)
        _ = hub.receive(proof)
        scan = hub.begin(Room("discord", "111", "222"), "0")
        if not scanning:
            hub.finish(scan, "0")
        if deleted:
            assert isinstance(answered.source, Address)
            hub.stop(answered.source)
        ready = not scanning and not deleted
        assert hub.publishable(post) == ready
        assert hub.sendable(post) == ready
        assert hub.standing(call) == (not deleted, not scanning)
        # A posted answer remains correctable after its original is gone.
        assert hub.reachable(answered.part) == (not scanning)
        assert [d.status for d in hub.decisions()] == (
            [] if deleted else ["checking" if scanning else "open"]
        )
        grounds = hub.grounds(answered.part, proof.source)
        if deleted:
            assert grounds == ()
        else:
            assert grounds == (None if scanning else (answered.source, proof.source))
        assert hub.resolve(answered.part, proof.source, by="lead") == ready
        if scanning:
            hub.finish(scan, "0")
            assert hub.publishable(post) != deleted
            assert hub.resolve(answered.part, proof.source, by="lead") != deleted


def test_unconfirmed_evidence_room_and_deleted_evidence(tmp_path: Path) -> None:
    with ledger(tmp_path / "ledger") as hub:
        sink = RoomPeer()
        _ = submit(hub, sink, original(DUE - 20))
        part = sink.sent[0].post.part
        assert hub.question(part)
        proof = original(DUE - 1, room="444")
        # Not yet received during its scan is unknown, not a wrong number.
        scan = hub.begin(Room("discord", "111", "444"), "0")
        assert hub.grounds(part, proof.source) is None
        _ = hub.receive(proof)
        assert not hub.resolve(part, proof.source, by="lead")
        hub.finish(scan, "0")
        hub.stop(proof.source)
        assert not hub.resolve(part, proof.source, by="lead")
        assert [d.status for d in hub.decisions()] == ["open"]
        later = original(DUE + 1, room="444")
        assert hub.grounds(part, later.source) == ()


@pytest.mark.parametrize(("held", "confirmed", "by"), list(product((0, 1), (False, True), (0, 1))))
def test_hold_and_release_cover_the_whole_publication(
    tmp_path: Path, *, held: int, confirmed: bool, by: int
) -> None:
    with ledger(tmp_path / "ledger") as hub:
        sink = RoomPeer()
        _, work, posts = _alarm(hub, sink, "A" * 2000 + "B")
        assert hub.sendable(posts[0])
        assert hub.shelve(work, posts[held].part)
        if confirmed:
            src = posts[0].source
            assert isinstance(src, Address)
            room = Room(src.service, src.space, src.room)
            hub.echo(room, src.message, posts[0].nonce, number(DUE + 1))
        assert hub.deliver(sink) == 0
        assert not any(hub.publishable(p) for p in posts)
        assert hub.release(work, posts[by].part)
        assert not hub.release(work, posts[0].part)
        assert hub.publishable(posts[1]) == confirmed
        assert hub.publishable(posts[0]) != confirmed


def test_conflicting_receipts_in_one_response_hold_the_publication(tmp_path: Path) -> None:
    class Twice(RoomPeer):
        @override
        def reconcile(self, post: Post) -> Receipt:
            return Receipt(post=post, message=number(DUE + 1), duplicates=(number(DUE + 2),))

    with ledger(tmp_path / "ledger") as hub:
        _, work, posts = _alarm(hub, RoomPeer(), "알림")
        assert hub.sendable(posts[0])
        _ = hub.deliver(Twice())
        assert any("conflicting message IDs" in text for _, text in hub.warnings())
        assert not hub.publishable(posts[0])
        assert not hub.release(work, posts[0].part)


def test_blank_fragment_is_not_a_message() -> None:
    assert fragments("가" * 2000 + "\n") == ("가" * 2000,)
    assert fragments(" \n") == ()
    assert "".join(fragments("가" * 1999 + "\n\n끝")) == "가" * 1999 + "\n\n끝"
