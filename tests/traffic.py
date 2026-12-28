"""Generated gateway envelopes with no private messages or live identifiers."""

import json
from collections import Counter
from dataclasses import dataclass
from pathlib import Path
from typing import Final

from wakki_core.simulation import Replay, peer

GUILD: Final = "900000000000000001"
OWNER: Final = "900000000000000002"
FIRST: Final = 800000000000000000
ROOMS: Final = tuple(str(700000000000000000 + i) for i in range(19))
PartKey = tuple[str, str, str, int, str]


def source(count: int) -> Replay:
    """Duplicate reconnect traffic, equal bodies in distinct rooms and quoted text."""
    rows = [
        {
            "op": 0,
            "t": "MESSAGE_CREATE",
            "s": 100 + i,
            "d": {
                "id": str(FIRST + i),
                "type": 19,
                "guild_id": GUILD,
                "channel_id": ROOMS[i % len(ROOMS)],
                "author": {"id": OWNER, "bot": False},
                "content": "" if i % 31 == 0 else "같은 글\n다음 줄",
                "referenced_message": {"author": {"id": GUILD}, "content": "인용문"},
                "attachments": [{"id": str(FIRST + 5000 + i)}] if i % 31 == 0 else [],
            },
        }
        for i in range(count)
    ]
    unauthorized = [
        {
            "op": 0,
            "t": "MESSAGE_CREATE",
            "d": {
                "id": str(FIRST - i),
                "author": {"id": OWNER},
                "guild_id": GUILD,
                "channel_id": ROOMS[0],
                "content": "다른 작성자 또는 방",
                **altered,
            },
        }
        for i, altered in enumerate(
            (
                {"author": {"id": OWNER, "bot": True}},
                {"webhook_id": GUILD},
                {"author": {"id": GUILD}},
                {"guild_id": OWNER},
                {"channel_id": GUILD},
            ),
            start=1,
        )
    ]
    return Replay.model_validate_json(
        json.dumps(
            {
                "access": {"owner": OWNER, "guild": GUILD, "rooms": ROOMS},
                "events": [*rows, *unauthorized, *reversed(rows)],
            }
        )
    )


@dataclass(frozen=True, slots=True)
class Counts:
    originals: int
    accepted: int
    missing: int
    duplicates: int
    unexpected: int
    reordered: int


def measure(directory: Path, count: int) -> Counts:
    """Compute expectations from the generator contract, never from hub state."""
    wanted: Counter[PartKey] = Counter()
    for i in range(count):
        address = (GUILD, ROOMS[i % len(ROOMS)], str(FIRST + i))
        wanted[(*address, 0, f"Received {FIRST + i}")] += 1
        if i % 31 == 0:
            wanted[(*address, 1, "Attachments: 1")] += 1
    actual: Counter[PartKey] = Counter()
    seen: Counter[tuple[str, str, str]] = Counter()
    wanted_by_room: dict[str, list[tuple[str, int]]] = {}
    for _, room, message, position, _ in wanted:
        wanted_by_room.setdefault(room, []).append((message, position))
    by_room: dict[str, list[tuple[str, int]]] = {}
    reordered = 0
    with peer(directory / "discord.db") as receiver:
        for receipt in receiver.history():
            part = receipt.post
            assert part.reply_to is not None
            key = (part.source.space, part.source.room, part.reply_to)
            assert part.source.service == "discord"
            reordered += int(part.position != seen[key])
            seen[key] += 1
            by_room.setdefault(part.source.room, []).append((part.reply_to, part.position))
            actual[(*key, part.position, part.body)] += 1
    reordered += sum(history != wanted_by_room.get(room) for room, history in by_room.items())
    return Counts(
        len(seen),
        actual.total(),
        (wanted - actual).total(),
        sum(n - 1 for n in actual.values()),
        sum(n for k, n in actual.items() if k not in wanted),
        reordered,
    )
