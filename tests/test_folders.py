"""The selected directory belongs to the work, not its model or process."""

import asyncio
import json
from itertools import product
from pathlib import Path
from shlex import quote

import pytest

from wakki_core.domain import Answer, Quotation
from wakki_core.engine import Engine
from wakki_core.intake import Intake
from wakki_core.state import Room
from wakki_core.store import ledger, select_folder
from wakki_core.transport import Channels

from .peer import BOT, REF, ROOT, THREAD, Network, row
from .test_discord import ACCESS, ROOM
from .test_engine import EXE, PRIMARY, SECONDARY, launch, letter
from .traffic import FIRST, GUILD


def _expected(
    directives: tuple[str, ...], local: str, seen: tuple[bool, ...], default: str
) -> tuple[str | None, Path] | None:
    valid = ("a", "b")
    for i, choice in enumerate(directives):
        if choice in valid:
            if local and local != choice:
                return None
            return str(i), Path(choice)
    if any(directives):
        if not all(covered or not choice for choice, covered in zip(directives, seen, strict=True)):
            return None
        return (None, Path(local)) if local in valid else None
    fallback = local or default
    return (None, Path(fallback)) if fallback in valid else None


def test_folder_selection_table() -> None:
    paths = {"": None, "missing": None, "outside": None, "a": Path("a"), "b": Path("b")}
    for directives, local, seen, default in product(
        product(paths, repeat=3), paths, product((False, True), repeat=3), ("a", "b", "missing")
    ):
        owners = {str(i): paths[v] for i, v in enumerate(directives) if v}
        covered = {str(i) for i, value in enumerate(seen) if value}
        reservation = (paths[local], covered) if local else None
        assert select_folder(owners, reservation, paths[default]) == _expected(
            directives, local, seen, default
        )


def test_choices(tmp_path: Path) -> None:
    default = tmp_path / "default"
    chosen = tmp_path / "chosen"
    default.mkdir()
    chosen.mkdir()
    alias = tmp_path / "alias"
    alias.symlink_to(chosen)
    cases = list(product((None, default, alias), (None, default, chosen, tmp_path.parent)))
    for i, (local, direct) in enumerate([*cases, *reversed(cases)]):
        with ledger(tmp_path / str(i)) as hub:
            hub.folder_roots = (tmp_path,)
            hub.room_folders = {ROOT: default}
            original = letter()
            room = original.source.room
            hub.finish(hub.begin(Room("discord", original.source.space, room), "0"), "0")
            if local:
                _ = hub.choose_folder(room, local)
            body = f"!folder {direct}\ndo it" if direct else "do it"
            quote_only = Quotation(message=REF, content=f"!folder {chosen}", attachments=())
            msg = original.model_copy(update={"content": body, "context": (quote_only,)})
            hub.accept_owner(msg, ROOT)
            hub.accept_owner(msg, ROOT)
            rejected = direct == tmp_path.parent or (
                local is not None and direct is not None and local.resolve() != direct
            )
            job = hub.claim()
            if rejected:
                assert job is None
                assert len(list(hub.warnings())) == 1
                continue
            assert job is not None
            assert job.letter.content == "do it"
            expected = (local or direct or default).resolve()
            assert hub.working_directory(job.identity.work) == expected
            with pytest.raises(ValueError, match="already assigned"):
                _ = hub.choose_folder(room, default if expected == chosen else chosen)
            assert hub.folder_for(room) == expected


def test_lost_local_reservation_needs_local_reselection(tmp_path: Path) -> None:
    local = tmp_path / "reserved"
    local.mkdir()
    msg = letter()
    room = msg.source.room
    with ledger(tmp_path / "ledger") as hub:
        hub.bind_folders((tmp_path,), {ROOT: tmp_path})
        hub.finish(hub.begin(Room("discord", msg.source.space, room), "0"), "0")
        _ = hub.choose_folder(room, local)
        local.rmdir()
        hub.accept_owner(msg, ROOT)
        hub.retry_folders()
        assert hub.claim() is None
        [(_, notice)] = hub.warnings()
        assert "Restore it or select another folder locally" in notice
        assert "!folder" not in notice
        _ = hub.choose_folder(room, tmp_path)
        job = hub.claim()
        assert job is not None
        assert hub.working_directory(job.identity.work) == tmp_path


def test_restored_reservation_reveals_conflict_once(tmp_path: Path) -> None:
    local = tmp_path / "reserved"
    local.mkdir()
    msg = letter().model_copy(update={"content": f"!folder {tmp_path}\nquestion"})
    room = msg.source.room
    with ledger(tmp_path / "ledger") as hub:
        hub.bind_folders((tmp_path,), {ROOT: tmp_path})
        hub.finish(hub.begin(Room("discord", msg.source.space, room), "0"), "0")
        _ = hub.choose_folder(room, local)
        local.rmdir()
        hub.accept_owner(msg, ROOT)
        hub.retry_folders()
        assert hub.fire(1) == 1
        assert hub.claim() is None
        local.mkdir()
        hub.retry_folders()
        hub.retry_folders()
        assert hub.fire(2) == 1
        assert hub.claim() is None
    with ledger(tmp_path / "ledger") as hub:
        hub.bind_folders((tmp_path,), {ROOT: tmp_path})
        for _cycle in range(5):
            local.rmdir()
            hub.retry_folders()
            local.mkdir()
            hub.retry_folders()
            assert hub.fire(3) == 0
            assert hub.claim() is None
        notices = [text for _, text in hub.warnings()]
        assert len(notices) == 2
        assert any("Reserved folder unavailable" in text for text in notices)
        assert any("Remove the !folder line" in text for text in notices)
        _ = hub.choose_folder(room, tmp_path)
        job = hub.claim()
        assert job is not None
        assert hub.working_directory(job.identity.work) == tmp_path


def test_discovery_orders_pages_before_choosing(tmp_path: Path) -> None:
    chosen = tmp_path / "one"
    chosen.mkdir()
    net = Network()
    net.page = 1
    net.messages[THREAD] = [
        row(THREAD, str(FIRST + 1), "question"),
        row(THREAD, REF, f"!folder {chosen}"),
    ]
    with net.client() as client, ledger(tmp_path / "state") as hub:
        hub.folder_roots = (tmp_path,)
        hub.room_folders = {ROOT: tmp_path}
        intake = Intake(hub, Channels(client, ACCESS, BOT), after="0")
        intake.event("THREAD_LIST_SYNC", json.dumps({"threads": [net.channel(THREAD)]}))
        job = hub.claim()
        assert job is not None
        assert job.letter.content == "question"
        assert hub.working_directory(job.identity.work) == chosen


@pytest.mark.parametrize("correction", ["edit", "local", "message", "restore"])
def test_wait_for_valid_folder(tmp_path: Path, correction: str) -> None:
    path = tmp_path / "ledger"
    chosen = tmp_path / "chosen"
    first = letter().model_copy(update={"content": f"!folder {chosen}\nfirst"})
    second = letter(1).model_copy(update={"content": "second"})
    room = first.source.room
    address = Room("discord", first.source.space, room)
    with ledger(path, policy="manual") as hub:
        hub.folder_roots = (tmp_path,)
        scan = hub.begin(address, "0")
        hub.accept_owner(second, ROOT)
        hub.accept_owner(first, ROOT)
        assert hub.folder_for(room) is None
        hub.finish(scan, "0")
        hub.retry_folders()
        assert hub.claim("test") is None
        assert hub.fire(1) == 1
    with ledger(path, policy="manual") as hub:
        hub.folder_roots = (tmp_path,)
        hub.accept_owner(first, ROOT)
        assert hub.fire(2) == 0
        assert hub.claim("test") is None
        if correction == "restore":
            chosen.mkdir()
        else:
            chosen = tmp_path
        if correction == "local":
            _ = hub.choose_folder(room, chosen)
        if correction in {"edit", "message"}:
            edited = correction == "edit"
            source = first if edited else letter(2).model_copy(update={"attachments": ()})
            command = f"!folder {chosen}" + ("\nfirst" if edited else "")
            hub.accept_owner(source.model_copy(update={"content": command}), ROOT, edit=edited)
        hub.retry_folders()
        assert hub.fire(3) == int(correction == "message")
        for body in ("first", "second"):
            job = hub.claim("test")
            assert job is not None
            assert job.letter.content == body
            assert hub.working_directory(job.identity.work) == chosen
            assert hub.answer(Answer(identity=job.identity, parts=("answer",)))
        assert hub.claim("test") is None


def test_live_after_gap_uses_edited_oldest_message(tmp_path: Path) -> None:
    chosen = tmp_path / "chosen"
    chosen.mkdir()
    path = tmp_path / "ledger"
    net = Network()
    prior = str(FIRST - 1)
    net.messages[ROOT] = [row(ROOT, REF, "old")]
    with ledger(path) as hub:
        scan = hub.begin(ROOM, prior)
        hub.stage(ROOM, prior, REF, json.dumps(net.messages[ROOT][0]))
    with net.client() as client, ledger(path) as hub:
        hub.folder_roots = (tmp_path,)
        hub.room_folders = {ROOT: tmp_path}
        intake = Intake(hub, Channels(client, ACCESS, BOT), after=prior)
        net.messages[ROOT][0]["content"] = f"!folder {chosen}\nnew"
        msg = row(ROOT, str(FIRST + 1), "second")
        net.messages[ROOT].insert(0, msg)
        net.faults[f"GET channels/{ROOT}"] = [
            (200, json.dumps({**net.channel(ROOT), "last_message_id": prior}))
        ]
        assert hub.begin(ROOM, prior) == scan
        intake.event("MESSAGE_CREATE", json.dumps({**msg, "guild_id": GUILD}))
        job = hub.claim()
        assert job is not None
        assert job.letter.content == "new"
        assert hub.working_directory(job.identity.work) == chosen
        assert any(q.url.path.endswith("/messages") for q in net.requests)


def test_fixed_input_and_reserved_call_survive_directory_loss(tmp_path: Path) -> None:
    path = tmp_path / "ledger"
    chosen = tmp_path / "chosen"
    chosen.mkdir()
    original = letter().model_copy(update={"content": f"!folder {chosen}\nfirst"})
    edited = original.model_copy(update={"content": "!folder /elsewhere"})
    with ledger(path) as hub:
        hub.folder_roots = (tmp_path,)
        hub.finish(hub.begin(ROOM, "0"), "0")
        hub.accept_owner(original, None)
        job = hub.claim()
        assert job is not None
        assert job.letter.content == "first"
        hub.accept_owner(original, None, edit=True)
        assert list(hub.due_openings(1)) == [job]
        hub.accept_owner(edited, None, edit=True)
        chosen.rmdir()
        hub.missing_directory(job.identity)
        assert not list(hub.due_openings(1))
        assert hub.fire(1) == 1
    with ledger(path) as hub:
        hub.folder_roots = (tmp_path,)
        hub.retry_folders()
        assert hub.fire(2) == 0
        chosen.mkdir()
        hub.retry_folders()
        [resumed] = hub.due_openings(3)
        assert resumed.identity == job.identity
        assert resumed.letter == edited
        assert hub.working_directory(job.identity.work) == chosen


def test_resume_in_original_folder(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    log = tmp_path / "locations"
    runner = tmp_path / "runner"
    _ = runner.write_text(
        f"""#!/bin/sh
printf "%s %s\\n" "$1" "$(pwd -P)" >> {quote(str(log))}
exec {quote(str(EXE))} "$@"
""",
        encoding="utf-8",
    )
    runner.chmod(0o700)
    path = tmp_path / "state"
    chosen = tmp_path / "original"
    chosen.mkdir()
    monkeypatch.setenv("PEER_BEHAVIOR", "quota")
    with ledger(path) as hub:
        hub.folder_roots = (tmp_path,)
        hub.room_folders = {ROOT: chosen}
        key = letter().source
        hub.finish(hub.begin(Room(key.service, key.space, key.room), "0"), "0")
        hub.accept_owner(letter(), ROOT)
        first = asyncio.run(launch(Engine(hub, tmp_path, runner)))
        assert first.identity.model == PRIMARY
    with ledger(path) as hub:
        hub.folder_roots = (tmp_path,)
        hub.room_folders = {ROOT: tmp_path}
        second = asyncio.run(launch(Engine(hub, tmp_path, runner)))
        assert second.identity.model == SECONDARY
        assert second.identity.session == first.identity.session
        assert log.read_text(encoding="utf-8").splitlines() == [
            f"--mode {chosen}",
            f"usage {Path.cwd()}",
            f"--mode {chosen}",
        ]
        chosen.rmdir()
        with pytest.raises(ValueError, match="unavailable"):
            _ = hub.working_directory(first.identity.work)
        chosen.symlink_to(tmp_path.parent)
        with pytest.raises(ValueError, match="not allowed"):
            _ = hub.working_directory(first.identity.work)
