"""Crash only the test child; the supervisor inspects the receiver's durable history."""

import os
import sys
import traceback
from bdb import Bdb
from pathlib import Path
from secrets import SystemRandom
from types import FrameType
from typing import Final, Literal

from typing_extensions import override

from wakki_core.domain import Post, Receipt
from wakki_core.simulation import FakeDiscord, Replay, peer, process, replay
from wakki_core.simulation import manual_ledger as ledger

from .traffic import Counts, measure, source

_CRASH: Final = 75


class Cuts(Bdb):
    """Choose first visits to every reached application line and random repeat visits."""

    def __init__(self, at: int) -> None:
        super().__init__()
        self.at: Final = at
        self.lines: dict[tuple[str, int], int] = {}
        self.visits: int = 0

    @override
    def user_line(self, frame: FrameType) -> None:
        module = str(frame.f_globals.get("__name__"))
        if module.startswith("wakki_core."):
            self.visits += 1
            _ = self.lines.setdefault((module, frame.f_lineno), self.visits)
            if self.visits == self.at:
                os._exit(_CRASH)

    def run_hub(self, path: Path, batch: Replay) -> None:
        self.reset()
        sys.settrace(self.trace_dispatch)
        try:
            replay(path, batch)
        finally:
            sys.settrace(None)


def _interrupt(path: Path, batch: Replay, at: int) -> None:
    pid = os.fork()
    if pid == 0:
        try:
            Cuts(at).run_hub(path, batch)
        finally:
            if sys.exception() is not None:
                traceback.print_exc()
            os._exit(1)
    _, status = os.waitpid(pid, 0)
    assert os.waitstatus_to_exitcode(status) == _CRASH, at


def test_every_boundary_recovers_without_loss_or_reposting(tmp_path: Path) -> None:
    batch = source(2)
    baseline = Cuts(0)
    baseline.run_hub(tmp_path / "baseline", batch)
    visits = baseline.visits
    assert visits > 0
    repeated = set(range(1, visits + 1)) - set(baseline.lines.values())
    cuts = sorted(set(baseline.lines.values()) | set(SystemRandom().sample(sorted(repeated), 32)))
    after_acceptance = 0
    for cut in cuts:
        case = tmp_path / str(cut)
        _interrupt(case, batch, cut)
        if (case / "discord.db").exists():
            with peer(case / "discord.db") as receiver:
                after_acceptance += int(any(receiver.history()))
        replay(case, batch)
        replay(case, batch)
        assert measure(case, 2) == Counts(2, 3, 0, 0, 0, 0), cut
    assert 0 < after_acceptance < len(cuts)
    _ = sys.stdout.write(
        f"cuts={len(cuts)} after_acceptance={after_acceptance} recovered_parts={3 * len(cuts)}\n"
    )


class _PowerCut:
    def __init__(self, receiver: FakeDiscord, after: int) -> None:
        self.receiver: Final = receiver
        self.remaining: int = after
        self.on_recovery: Final = after == 0

    def send(self, post: Post) -> Receipt:
        receipt = self.receiver.send(post)
        self.remaining -= 1
        if self.remaining == 0:
            os._exit(_CRASH)
        return receipt

    def reconcile(self, post: Post) -> Receipt | Literal[False] | None:
        evidence = self.receiver.reconcile(post)
        if self.on_recovery and isinstance(evidence, Receipt):
            os._exit(_CRASH)
        return evidence


def test_gateway_volume_and_repeated_restart(tmp_path: Path) -> None:
    batch = source(1363)
    for cut in (75, 640, 1770, 2841):
        _interrupt(tmp_path, batch, cut)
    # Terminate after remote commits and again while recovering those exact receipts.
    for after in (411, 0, 682, 0):
        pid = os.fork()
        if pid == 0:
            try:
                with ledger(tmp_path / "state.db") as hub, peer(tmp_path / "discord.db") as out:
                    process(hub, _PowerCut(out, after), batch)
            finally:
                if sys.exception() is not None:
                    traceback.print_exc()
                os._exit(1)
        _, status = os.waitpid(pid, 0)
        assert os.waitstatus_to_exitcode(status) == _CRASH, after
    replay(tmp_path, batch)
    replay(tmp_path, batch)
    result = measure(tmp_path, 1363)
    _ = sys.stdout.write(f"deliveries={len(batch.events)} {result}\n")
    assert result == Counts(1363, 1407, 0, 0, 0, 0)


def test_receiver_does_not_mask_a_broken_sender(tmp_path: Path) -> None:
    replay(tmp_path, source(1))
    assert measure(tmp_path, 2).missing == 1
    with peer(tmp_path / "discord.db") as receiver:
        first = next(receiver.history())
        _ = receiver.send(first.post)
    assert measure(tmp_path, 1).duplicates == 1
