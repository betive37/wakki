"""Notification delivery uses existing requests and never creates an owner message."""

import asyncio
import json
import sqlite3
from itertools import product
from pathlib import Path

import pytest
from pydantic import TypeAdapter

from wakki_core import notices
from wakki_core.domain import Answer, Batch, Notice
from wakki_core.protocol import Workspace, prompt
from wakki_core.simulation import manual_ledger
from wakki_core.state import Room
from wakki_core.store import Store

from .peer import REF, ROOT
from .test_engine import letter
from .test_serve_surface import LONG, Harness


def notify(hub: Store, number: str, target: str) -> str:
    raw = Notice(target=target, content=f"!folder /outside\n{number}").model_dump_json()
    receipt = hub.apply_once(
        number, "notice:" + raw, lambda db: json.dumps(notices.accept(db, number, raw))
    )
    return TypeAdapter(str).validate_json(receipt)


def test_next_turn_matrix(tmp_path: Path) -> None:
    cases = list(product((False, True), repeat=3))
    for i, (busy, owner, reverse) in enumerate([*cases, *reversed(cases)]):
        path = tmp_path / str(i)
        order = ["b", "a"] if reverse else ["a", "b"]
        with manual_ledger(path) as hub:
            key = hub.work_for(hub.receive(letter()))
            start = hub.claim("model")
            assert start
            answer = Answer(identity=start.identity, parts=("first",))
            if not busy:
                assert hub.answer(answer)
            for number in order:
                assert notify(hub, number, key) == "work"
            if owner:
                _ = hub.receive(letter(1))
            if busy:
                assert hub.claim("model") is None
                assert hub.answer(answer)
        with manual_ledger(path) as hub:
            for number in order:
                assert notify(hub, number, key) == "work"
            with pytest.raises(FileExistsError):
                _ = notify(hub, "a", "lead")
            if owner:
                first = hub.claim("model")
                assert first
                assert first.letter == letter(1)
                assert hub.answer(Answer(identity=first.identity, parts=("owner",)))
            for expected in [order] if busy else [[n] for n in order]:
                job = hub.claim("model")
                assert job
                assert isinstance(job.payload, Batch)
                assert [item.number for item in job.payload.items] == expected
                wire = TypeAdapter(dict[str, str]).validate_json(
                    prompt(job, None, path, Workspace(hub.working_directory(key), shared=False))
                )
                data = TypeAdapter(dict[str, str]).validate_json(wire["message"])
                assert "!folder" not in data["instruction"]
                assert Batch.model_validate_json(data["referenceOnly"]) == job.payload
                assert hub.answer(Answer(identity=job.identity, parts=("news",)))
            assert hub.claim("model") is None
            assert hub.working_directory(key) == hub.default_folder


@pytest.mark.parametrize("close", [False, True])
def test_lead_instead_of_wake(tmp_path: Path, *, close: bool) -> None:
    with manual_ledger(tmp_path / "ledger") as hub:
        original = letter()
        key = hub.work_for(hub.receive(original))
        assert notify(hub, "before", key) == "work"
        address = original.source
        if close:
            hub.remove_room(Room(address.service, address.space, address.room))
        else:
            hub.stop(address)
        for target in (key, "lead", "unknown"):
            assert notify(hub, target, target) == "lead"
        assert hub.claim("model") is None
        reports = list(hub.private_pending())
        assert sum("!folder" in body for _, body in reports) == 4


def test_command_does_not_reopen_stopped_task(tmp_path: Path) -> None:
    path = tmp_path / "ledger"
    with manual_ledger(path) as hub:
        key = hub.work_for(hub.receive(letter()))
        job = hub.claim("model")
        assert job
        assert notify(hub, "before", key) == "work"
        body = {"attachments": (), "context": (), "content": "stpo"}
        original = letter(1).model_copy(update=body)
        hub.accept_owner(original, None)
        hub.accept_owner(original.model_copy(update={"content": "stop"}), None, edit=True)
        assert list(hub.cancelling()) == [job.identity.call]
        assert hub.stopped(job.identity.call)
    with manual_ledger(path) as hub:
        assert notify(hub, "after", key) == "lead"
        assert hub.claim("model") is None
        assert sum("!folder" in body for _, body in hub.private_pending()) == 2


def test_input_origin_is_exclusive(tmp_path: Path) -> None:
    path = tmp_path / "ledger"
    with manual_ledger(path) as hub:
        key = hub.work_for(hub.receive(letter()))
        assert notify(hub, "first", key) == "work"
    db = sqlite3.connect(path)
    try:
        for field, condition in (("author", "IS NULL"), ("items", "IS NOT NULL")):
            with pytest.raises(sqlite3.IntegrityError):
                _ = db.execute(
                    "UPDATE request SET letter=json_set(letter,?,?) WHERE (message IS NULL)=?",
                    ("$." + field, "untrusted", condition == "IS NULL"),
                )
    finally:
        db.close()


async def service_case(path: Path) -> None:
    h = Harness(path, "online")
    h.peer.ambiguous = False
    async with h.server():
        async with h.running():
            await h.posted(ROOT, REF)
            await h.blocked("barrier", LONG)
            _, key, _ = (await h.view()).identity(LONG)
            for number in ("a", "b"):
                assert await h.ask("notice", number=number, target=key, content=number) == "work"
            await h.release()
            await h.posted(ROOT, LONG)
            _ = await h.until(lambda _: len(h.peer.net.sent) == 3)
            assert "message_reference" not in h.peer.net.sent[2]
            assert await h.ask("transfer", side="blue")
            _ = await h.until(lambda v: v.side == "green")
        async with h.running():
            _ = await h.until(lambda v: v.online)
            assert await h.ask("notice", number="a", target=key, content="a") == "work"
            assert await h.ask("notice", number="c", target=key, content="idle") == "work"
            view = await h.until(lambda _: len(h.peer.net.sent) >= 4)
            assert sum(c[4] is None for c in view.calls) == 2
            assert len(h.peer.net.sent) == 4
            assert "message_reference" not in h.peer.net.sent[3]


def test_service_batch_and_idle_after_transfer(tmp_path: Path) -> None:
    asyncio.run(service_case(tmp_path))
