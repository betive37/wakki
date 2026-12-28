"""Local replay command. Read a gateway batch on stdin and print the receiver log."""

import argparse
import sys
from functools import partial
from pathlib import Path
from time import time

import anyio

from . import service
from .board import snapshot
from .engine import Engine
from .simulation import Replay, peer, replay
from .store import ledger
from .trial import Side, Trial, request, trial
from .work import Policy


class _Arguments(argparse.Namespace):
    runner: Path | None = None
    profile: str = "general"
    side: Side | None = None
    transfer: bool = False


async def _work(batch: Replay, executable: Path, profile: str) -> Path:
    directory = Path("wakki-work")
    await anyio.Path(directory).mkdir(mode=0o700, exist_ok=True)
    policy = Policy.load(profile)
    with ledger(directory / "state.db") as hub, peer(directory / "discord.db") as receiver:
        engine = Engine(hub, directory / "sessions", executable)
        for event in batch.events:
            letter = batch.access.accept(event.d)
            if letter is not None:
                _ = hub.receive(letter, initial=policy)
        hub.missing_remote()
        await engine.watch(int(time()))
        while engine.active or await engine.assign():
            if engine.active:
                _ = await engine.step(None)
        while hub.deliver(receiver):
            continue
        for report in hub.inbox():
            _ = sys.stderr.write(report.model_dump_json() + "\n")
    return directory


def _notify(gate: Trial) -> None:
    for alert in gate.alerts():
        _ = sys.stderr.write(f"{alert}\n")
    for event in gate.private_events():
        _ = sys.stderr.write(f"private={event}\n")


def _read_replay() -> Replay:
    bare = not sys.argv[1:]
    interactive = bare and sys.stdin.isatty()
    raw = b"" if interactive else sys.stdin.buffer.read()
    if bare and not raw.strip():
        usage = "usage: wakki check|serve|ask|resume|transfer wakki.toml ..."
        if not interactive:
            raise SystemExit(usage)
        _ = sys.stdout.write(usage + "\n")
        raise SystemExit(0)
    return Replay.model_validate_json(raw)


def main() -> None:
    """Keep the default isolated; the connected mode must be selected explicitly."""
    if sys.argv[1:2] and sys.argv[1] in ("check", "serve", "transfer", "resume", "ask"):
        service.command(sys.argv[1:])
        return
    if sys.argv[1:] == ["status", "work", "--all", "--json"]:
        _ = sys.stdout.buffer.write(snapshot(Path("wakki-work/state.db")) + b"\n")
        return
    if sys.argv[1:] in (["request-transfer", "blue"], ["request-transfer", "green"]):
        source: Side = "blue" if sys.argv[2] == "blue" else "green"
        if not request(Path("wakki-trial"), source):
            message = "No matching active generation or already requested"
            raise SystemExit(message)
        return
    parser = argparse.ArgumentParser(prog="wakki")
    _ = parser.add_argument("--runner", type=Path, help="Run a trusted local RPC executable")
    _ = parser.add_argument("--profile")
    _ = parser.add_argument("--side", choices=("blue", "green"))
    _ = parser.add_argument("--transfer", action="store_true")
    args = parser.parse_args(namespace=_Arguments())
    if args.transfer and not args.side:
        parser.error("--transfer requires --side")
    if args.side and not args.runner:
        parser.error("--side requires --runner")
    batch = _read_replay()
    if args.side and args.runner:
        directory = Path("wakki-trial")
        with trial(directory, batch.access, side=args.side) as gate:
            gate.feed(batch)
            try:
                active = anyio.run(
                    partial(gate.operate, transfer=args.transfer),
                    args.side,
                    Policy.load(args.profile),
                    args.runner,
                )
            finally:
                _notify(gate)
        _ = sys.stderr.write(f"active={active}\n")
    elif args.runner:
        directory = anyio.run(_work, batch, args.runner, args.profile)
    else:
        directory = Path("wakki-simulation")
        replay(directory, batch)
    with peer(directory / "discord.db") as receiver:
        for receipt in receiver.history():
            _ = sys.stdout.write(receipt.model_dump_json() + "\n")


if __name__ == "__main__":
    main()
