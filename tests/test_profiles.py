"""Model limits follow a verified channel, never the wording of a message."""

import asyncio
from itertools import product
from pathlib import Path

import pytest

from wakki_core.engine import Engine
from wakki_core.state import Room
from wakki_core.store import ledger
from wakki_core.work import Availability, Policy, ProfileError, RoomProfile

from .peer import ROOT, THREAD
from .test_engine import EXE, POLICY, PRIMARY, SECONDARY, letter


def test_distinct_profile_failures_on_one_reservation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    overlay = tmp_path / "settings"
    with ledger(tmp_path / "ledger") as hub:
        hub.bind_profiles({ROOT: RoomProfile("general", POLICY, overlay)})
        _ = hub.receive(letter(), parent=ROOT)
        job = hub.claim()
        assert job is not None
        engine = Engine(hub, tmp_path, EXE)
        monkeypatch.setattr("wakki_core.engine.time", lambda: 1.0)
        assert not asyncio.run(engine.start(job))
        overlay.touch(mode=0)
        monkeypatch.setattr("wakki_core.engine.time", lambda: 3.0)
        assert not asyncio.run(engine.start(job))
        key = job.identity
        events = [report.event.rsplit(":", 1) for report in hub.inbox()]
        assert [event for event, _ in events] == [
            f"run:{key.call}:profile-unavailable",
            f"run:{key.call}:profile-unreadable",
        ]
        assert events[0][1] == events[1][1]
        hub.bind_profiles({ROOT: RoomProfile("general", Policy(models=(SECONDARY,)), None)})
        with pytest.raises(ProfileError, match="no longer allowed") as error:
            _ = hub.runner_options(key)
        assert error.value.code == "model-disallowed"


def test_capacity_and_parent_matrix(tmp_path: Path) -> None:
    cases = list(product((True, False), repeat=4))
    for i, (strict, thread, first, second) in enumerate([*cases, *reversed(cases)]):
        name = "research" if strict else "general"
        room = THREAD if thread else ROOT
        original = letter()
        key = original.source.model_copy(update={"room": room})
        msg = original.model_copy(update={"source": key, "conversation": room})
        with ledger(tmp_path / str(i)) as hub:
            hub.bind_profiles({ROOT: RoomProfile(name, Policy.load(name), None)})
            hub.finish(hub.begin(Room(key.service, key.space, room), "0"), "0")
            hub.accept_owner(msg, ROOT if thread else None)
            for model, allowed in ((PRIMARY, first), (SECONDARY, second)):
                hub.observe(Availability(model=model, sampled=1, available=allowed))
            job = hub.claim()
            expected = PRIMARY if first else SECONDARY if second and not strict else None
            if not expected:
                assert job is None
                assert hub.claim() is None
                assert len(list(hub.warnings())) == 1
                hub.observe(Availability(model=PRIMARY, sampled=2, available=True))
                job = hub.claim()
                expected = PRIMARY
            assert job is not None
            assert job.identity.model == expected
            if strict:
                with pytest.raises(ValueError, match=job.identity.work):
                    hub.configure(job.identity.work, POLICY)


def test_upgrade_keeps_narrower_task_choice(tmp_path: Path) -> None:
    path = tmp_path / "ledger"
    with ledger(path) as hub:
        _ = hub.receive(letter(), initial=Policy(models=(PRIMARY,)), parent=ROOT)
        hub.observe(Availability(model=PRIMARY, sampled=1, available=False))
        assert hub.claim() is None
    with ledger(path) as hub:
        hub.bind_profiles({ROOT: RoomProfile("general", POLICY, None)})
        assert hub.claim() is None


def test_channel_filter_keeps_task_order_and_never_widens(tmp_path: Path) -> None:
    path = tmp_path / "ledger"
    with ledger(path) as hub:
        request = hub.receive(letter(), initial=Policy(models=(SECONDARY, PRIMARY)), parent=ROOT)
        work = hub.work_for(request)
    with ledger(path) as hub:
        hub.bind_profiles({ROOT: RoomProfile("general", POLICY, None)})
        job = hub.claim()
        assert job is not None
        assert job.identity.model == SECONDARY
        hub.release_unsent(job.identity.call)
        hub.configure(work, Policy(models=(SECONDARY,)))
    with ledger(path) as hub:
        hub.bind_profiles({ROOT: RoomProfile("research", Policy.load("research"), None)})
        assert hub.claim() is None
        assert any(work in note for _, note in hub.warnings())
        hub.bind_profiles({})
        job = hub.claim()
        assert job is not None
        assert job.identity.model == SECONDARY


def test_unsent_reservation_after_profile_change(tmp_path: Path) -> None:
    path = tmp_path / "ledger"
    with ledger(path) as hub:
        hub.bind_profiles({ROOT: RoomProfile("general", POLICY, None)})
        key = letter().source
        hub.finish(hub.begin(Room(key.service, key.space, key.room), "0"), "0")
        hub.accept_owner(letter(), ROOT)
        hub.observe(Availability(model=PRIMARY, sampled=1, available=False))
        previous = hub.claim()
        assert previous is not None
        assert previous.identity.model == SECONDARY
    with ledger(path) as hub:
        hub.bind_profiles({ROOT: RoomProfile("research", Policy.load("research"), None)})
        assert not list(hub.due_openings(1))
        assert hub.claim() is None
        hub.observe(Availability(model=PRIMARY, sampled=2, available=True))
        resumed = hub.claim()
        assert resumed is not None
        assert resumed.identity.request == previous.identity.request
        assert resumed.identity.model == PRIMARY
