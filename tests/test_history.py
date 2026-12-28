"""Limited reads must move forward, and changes elsewhere must not undo them."""

import json
from collections.abc import Callable
from pathlib import Path
from typing import Final, Literal

import httpx2
import pytest
from pydantic import JsonValue

from wakki_core.domain import Address, Answer, PartId, Post, ReadDeferredError, Receipt
from wakki_core.intake import Intake
from wakki_core.simulation import manual_ledger
from wakki_core.state import Room
from wakki_core.store import ledger
from wakki_core.transport import Channels, Sender

from .peer import BOT, REF, ROOT, THREAD, Network, row
from .test_agenda import DUE, original
from .test_discord import ACCESS
from .traffic import FIRST, GUILD

OTHER: Final[dict[str, JsonValue]] = {"id": "777"}


def _busy(count: int) -> Network:
    net = Network()
    net.page = 100
    noise: list[dict[str, JsonValue]] = [
        {**row(ROOT, str(FIRST + n), "x"), "author": OTHER} for n in range(count, 0, -1)
    ]
    net.messages[ROOT] = [*noise, row(ROOT, REF)]
    return net


def _client(send: Callable[[httpx2.Request], httpx2.Response]) -> httpx2.Client:
    return httpx2.Client(
        base_url="https://example.invalid/api/v10/", transport=httpx2.MockTransport(send)
    )


def _limiter(net: Network, burst: int) -> Callable[[httpx2.Request], httpx2.Response]:
    reads = 0

    def send(request: httpx2.Request) -> httpx2.Response:
        nonlocal reads
        if request.method == "GET" and request.url.path.endswith("/messages"):
            reads += 1
            if reads % (burst + 1) == 0:
                return httpx2.Response(429, json={"retry_after": 1.0})
        return net.request(request)

    return send


def _pages(net: Network) -> list[str]:
    return [
        str(r.url.params["before"]) if "before" in r.url.params else "newest"
        for r in net.requests
        if r.method == "GET" and r.url.path.endswith("/messages")
    ]


@pytest.mark.parametrize("count", [300, 600, 1200])
@pytest.mark.parametrize("burst", [1, 3])
def test_every_limited_attempt_reads_new_history(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, count: int, burst: int
) -> None:
    now = 100.0
    for name in ("state", "intake"):
        monkeypatch.setattr(f"wakki_core.{name}.time", lambda: now)
    net = _busy(count)
    with _client(_limiter(net, burst)) as client, ledger(tmp_path / "state.db") as hub:
        intake = Intake(hub, Channels(client, ACCESS, BOT), after="0")
        attempts = 1
        while not intake.fill(ROOT):
            now += 2
            attempts += 1
        pages = _pages(net)
        older = [page for page in pages if page != "newest"]
        assert len(older) == len(set(older))
        assert attempts <= count // 100 // burst + 3
        assert hub.claim() is not None


def test_late_post_above_an_interrupted_search_is_found() -> None:
    net = _busy(300)
    with _client(_limiter(net, 2)) as client:
        source = Address(service="discord", space=GUILD, room=ROOT, message=REF)
        post = Post(source=source, part=PartId("a" * 32), position=0, body="결과")
        sender = Sender(Channels(client, ACCESS, BOT), lambda _: frozenset())
        with pytest.raises(ReadDeferredError):
            _ = sender.reconcile(post)
        landed: dict[str, JsonValue] = {
            **row(ROOT, str(FIRST + 5000)),
            "author": {"id": BOT},
            "nonce": post.nonce,
            "message_reference": {"message_id": REF},
        }
        twin: dict[str, JsonValue] = {**landed, "id": str(FIRST + 5001)}
        net.messages[ROOT][:0] = [twin, landed]
        with pytest.raises(ReadDeferredError):
            _ = sender.reconcile(post)
        assert sender.reconcile(post) == Receipt(
            post=post, message=str(twin["id"]), duplicates=(str(landed["id"]),)
        )


def test_sync_and_deletes_during_a_deferred_scan(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    now = 100.0
    for name in ("state", "intake"):
        monkeypatch.setattr(f"wakki_core.{name}.time", lambda: now)
    net = Network()
    net.page = 100
    first, second = str(FIRST + 10), str(FIRST + 20)
    net.messages[THREAD] = [row(THREAD, first)]
    net.archived = False
    with net.client() as client, ledger(tmp_path / "state.db") as hub:
        intake = Intake(hub, Channels(client, ACCESS, BOT), after="0")

        def sync(last: str) -> None:
            channel = {**net.channel(THREAD), "last_message_id": last}
            intake.event("THREAD_LIST_SYNC", json.dumps({"threads": [channel]}))

        net.refresh_status = 429
        sync(first)
        net.messages[THREAD].insert(0, row(THREAD, second))
        sync(second)
        gone = {"guild_id": GUILD, "channel_id": THREAD, "id": str(FIRST + 15)}
        intake.event("MESSAGE_DELETE", json.dumps(gone))
        assert hub.claim() is None
        net.refresh_status = 200
        now += 3
        read = len(net.requests)
        assert intake.fill(THREAD)
        job = hub.claim()
        assert job is not None
        assert job.letter.source.message == first
        # One look above the known page, then each unanswered original once.
        assert len(net.requests) - read == 3


def _clock(monkeypatch: pytest.MonkeyPatch) -> Callable[[float], None]:
    now = [100.0]
    for name in ("state", "intake", "store"):
        monkeypatch.setattr(f"wakki_core.{name}.time", lambda: now[0])

    def advance(seconds: float) -> None:
        now[0] += seconds

    return advance


def _interrupted(net: Network, room: str, act: Callable[[], None]) -> httpx2.Client:
    """The server has read the room before the act; its reply arrives after it."""
    pending = [act]

    def send(request: httpx2.Request) -> httpx2.Response:
        reply = net.request(request)
        if request.url.path.endswith(f"/channels/{room}") and pending:
            pending.pop()()
        return reply

    return _client(send)


def test_room_read_before_a_gap_cannot_prove_the_gap_empty(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    advance = _clock(monkeypatch)
    net = Network()
    missed = str(FIRST + 10)

    def gap() -> None:
        net.messages[ROOT].insert(0, row(ROOT, missed))
        intake.mark_gap()

    with ledger(tmp_path / "state.db") as hub:
        with net.client() as client:
            assert Intake(hub, Channels(client, ACCESS, BOT), after="0").fill(ROOT)
        with _interrupted(net, ROOT, gap) as client:
            intake = Intake(hub, Channels(client, ACCESS, BOT), after="0")
            intake.mark_gap()
            assert not intake.fill(ROOT)
            advance(3)
            assert intake.fill(ROOT)
        rooms = [letter.source.message for letter in hub.unfinished(Room("discord", GUILD, ROOT))]
        assert rooms == [REF, missed]


def test_listing_older_than_a_sync_cannot_hide_its_message(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    advance = _clock(monkeypatch)
    net = Network()
    net.archived = False
    first, second = str(FIRST + 10), str(FIRST + 20)
    net.messages[THREAD] = [row(THREAD, first)]
    with net.client() as client, ledger(tmp_path / "state.db") as hub:
        intake = Intake(hub, Channels(client, ACCESS, BOT), after="0")
        listed = net.channel(THREAD)
        intake.event("THREAD_CREATE", json.dumps(listed))
        net.messages[THREAD].insert(0, row(THREAD, second))
        net.history_status = 429
        for channel in (net.channel(THREAD), listed):
            intake.event("THREAD_LIST_SYNC", json.dumps({"threads": [channel]}))
        net.history_status = 200
        advance(3)
        assert intake.fill(THREAD)
        rooms = [x.source.message for x in hub.unfinished(Room("discord", GUILD, THREAD))]
        assert rooms == [first, second]


def test_thread_deleted_during_its_first_read_stays_deleted(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    advance = _clock(monkeypatch)
    net = Network()
    net.messages[THREAD] = []
    message = {**row(THREAD, str(FIRST + 1)), "guild_id": GUILD}
    gone = {"id": THREAD, "guild_id": GUILD, "parent_id": ROOT}

    def delete() -> None:
        intake.event("THREAD_DELETE", json.dumps(gone))

    with _interrupted(net, THREAD, delete) as client, ledger(tmp_path / "state.db") as hub:
        intake = Intake(hub, Channels(client, ACCESS, BOT), after="0")
        intake.event("MESSAGE_CREATE", json.dumps(message))
        advance(60)
        assert THREAD not in hub.waiting("discord", GUILD)


def test_denied_room_backs_off_until_direct_evidence(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    advance = _clock(monkeypatch)
    net = Network()
    net.messages[THREAD] = [row(THREAD, str(FIRST + 1))]

    def reads() -> int:
        return sum(r.url.path.endswith(f"/channels/{THREAD}") for r in net.requests)

    with net.client() as client, ledger(tmp_path / "state.db") as hub:
        intake = Intake(hub, Channels(client, ACCESS, BOT), after="0")
        intake.event("THREAD_CREATE", json.dumps(net.channel(THREAD)))
        assert THREAD not in hub.waiting("discord", GUILD)
        _ = hub.begin(Room("discord", GUILD, THREAD), "0")
        net.faults[f"GET channels/{THREAD}"] = [(403, "{}")] * 1000
        for _ in range(300):
            intake.retry()
            advance(2)
        assert 5 <= reads() <= 12
        # A permission change is a reason to look again at once.
        before = reads()
        intake.event("CHANNEL_UPDATE", json.dumps({"id": ROOT, "guild_id": GUILD}))
        assert reads() == before + 1
        advance(2)
        # A dispatch from the room proves that it is visible again.
        net.faults.clear()
        fresh = row(THREAD, str(FIRST + 2))
        net.messages[THREAD].insert(0, fresh)
        intake.event("MESSAGE_CREATE", json.dumps({**fresh, "guild_id": GUILD}))
        intake.retry()
        assert THREAD not in hub.waiting("discord", GUILD)


def test_access_returning_reopens_history_missed_meanwhile(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _ = _clock(monkeypatch)
    net = Network()
    missed = str(FIRST + 10)
    with net.client() as client, ledger(tmp_path / "state.db") as hub:
        intake = Intake(hub, Channels(client, ACCESS, BOT), after="0")
        assert intake.fill(ROOT)
        # The room was closed to the bot, so nothing announced this message.
        net.messages[ROOT].insert(0, row(ROOT, missed))
        intake.event("GUILD_ROLE_UPDATE", json.dumps({"guild_id": GUILD, "role": {"id": "1"}}))
        rooms = [x.source.message for x in hub.unfinished(Room("discord", GUILD, ROOT))]
        assert rooms == [REF, missed]


@pytest.mark.parametrize("finished_first", [False, True])
def test_message_in_a_room_that_cannot_be_read_yet_is_owed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, *, finished_first: bool
) -> None:
    advance = _clock(monkeypatch)
    net = Network()
    net.archived = False
    first, second = str(FIRST + 10), str(FIRST + 20)
    net.messages[THREAD] = [row(THREAD, first)]
    stale = net.channel(THREAD)
    with net.client() as client, ledger(tmp_path / "state.db") as hub:
        before = Intake(hub, Channels(client, ACCESS, BOT), after="0")
        before.event("THREAD_CREATE", json.dumps(stale))
        assert not hub.waiting("discord", GUILD)
        # A restart forgets which rooms are threads of ours.
        intake = Intake(hub, Channels(client, ACCESS, BOT), after="0")
        net.faults[f"GET channels/{THREAD}"] = [(503, "{}")]
        if not finished_first:
            _ = hub.begin(Room("discord", GUILD, THREAD), "0")
        message = row(THREAD, second)
        net.messages[THREAD].insert(0, message)
        intake.event("MESSAGE_CREATE", json.dumps({**message, "guild_id": GUILD}))
        # This listing was requested before the message.
        intake.event("THREAD_LIST_SYNC", json.dumps({"threads": [stale]}))
        advance(3)
        intake.retry()
        rooms = [x.source.message for x in hub.unfinished(Room("discord", GUILD, THREAD))]
        assert rooms == [first, second]


def test_failed_second_look_at_the_top_stays_owed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    advance = _clock(monkeypatch)
    net = _busy(150)
    missed = str(FIRST + 900)
    looks = 0

    def send(request: httpx2.Request) -> httpx2.Response:
        nonlocal looks
        if request.method == "GET" and request.url.path.endswith("/messages"):
            looks += 1
            # The second page is limited, then the second look at the top.
            if looks in (2, 4):
                return httpx2.Response(429, json={"retry_after": 1.0})
            if looks == 3:
                net.messages[ROOT].insert(0, row(ROOT, missed))
        return net.request(request)

    with _client(send) as client, ledger(tmp_path / "state.db") as hub:
        intake = Intake(hub, Channels(client, ACCESS, BOT), after="0")
        while not intake.fill(ROOT):
            advance(3)
        rooms = [x.source.message for x in hub.unfinished(Room("discord", GUILD, ROOT))]
        assert rooms == [REF, missed]


class _Slow:
    """A search that is rate limited before every page but keeps its place."""

    def __init__(self, limits: int) -> None:
        self.left: int = limits
        self.posts: int = 0

    def send(self, post: Post) -> Receipt:
        self.posts += 1
        if self.posts == 1:
            raise ConnectionError
        return Receipt(post=post, message=str(FIRST + 9000))

    def reconcile(self, post: Post) -> Receipt | Literal[False]:
        assert post.position == 0
        if self.left:
            self.left -= 1
            raise ReadDeferredError(1)
        return False


def test_rate_limited_search_waits_only_as_long_as_the_server_asks(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    advance = _clock(monkeypatch)
    with manual_ledger(tmp_path / "state.db") as hub:
        _ = hub.receive(original(DUE))
        job = hub.claim("single")
        assert job is not None
        assert hub.answer(Answer(identity=job.identity, parts=("결과",)))
        slow = _Slow(40)
        for _ in range(50):
            _ = hub.deliver(slow)
            advance(1.5)
        assert (slow.left, slow.posts) == (0, 2)
