"""Offline protocol checks for recovery, private warnings and publication."""

import json
import sqlite3
from contextlib import closing
from itertools import product
from pathlib import Path
from threading import Event, Thread, current_thread
from typing import Final

import anyio
import httpx2
import pytest
from pydantic import BaseModel

from wakki_core.discord import Access
from wakki_core.domain import Answer, PartId, Post, Selection, Upload, WorkId
from wakki_core.gateway import Dispatch, Gateway
from wakki_core.inspection import Check, Inspector
from wakki_core.intake import Intake
from wakki_core.simulation import manual_ledger
from wakki_core.state import Room
from wakki_core.store import Store, ledger
from wakki_core.transport import Channels, Sender, fragments

from .peer import BOT, REF, ROOT, THREAD, Network, row
from .traffic import FIRST, GUILD, OWNER

ACCESS: Final = Access(guild=GUILD, owner=OWNER, rooms=frozenset({ROOT}))
ROOM: Final = Room("discord", GUILD, ROOT)


def _queue(hub: Store, api: Channels, body: str = "ok") -> Sender:
    Intake(hub, api, after="0").recover()
    job = hub.claim("test")
    assert job is not None
    assert hub.answer(Answer(identity=job.identity, parts=(body,)))
    return Sender(api, hub.known)


def test_lost_ack_reconciles_later_pages_and_uses_same_nonce_only_if_absent(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    now = 10.0
    monkeypatch.setattr("wakki_core.store.time", lambda: now)
    net = Network()
    net.lose = True
    path = tmp_path / "state.db"
    with net.client() as client, manual_ledger(path) as hub:
        sender = _queue(hub, Channels(client, ACCESS, BOT))
        net.history_status = 403
        assert hub.deliver(sender) == 0
        assert len(net.sent) == 1
    stored = net.messages[ROOT][0]
    net.messages[ROOT][:0] = [row(ROOT, str(FIRST + 5000 + i)) for i in reversed(range(5))]
    with net.client() as client, manual_ledger(path) as hub:
        sender = Sender(Channels(client, ACCESS, BOT), hub.known)
        net.history_status = 403
        now += 2
        assert hub.deliver(sender) == 0
        assert REF in next(hub.inbox()).content
        net.history_status = 200
        net.reset_nonce = True
        now += 4
        assert hub.deliver(sender) == 0
        assert len(net.sent) == 1
        net.reset_nonce = False
        now += 8
        assert hub.deliver(sender) == 1
        assert len(net.sent) == 1
        assert stored["nonce"] == net.sent[0]["nonce"]


def test_bot_echo_resolves_without_history(tmp_path: Path) -> None:
    net = Network()
    net.lose = True
    with net.client() as client, manual_ledger(tmp_path / "state.db") as hub:
        api = Channels(client, ACCESS, BOT)
        sender = _queue(hub, api)
        net.history_status = 403
        assert hub.deliver(sender) == 0
        Intake(hub, api, after="0").event(
            "MESSAGE_CREATE", json.dumps({**net.messages[ROOT][0], "guild_id": GUILD})
        )
        with closing(sqlite3.connect(tmp_path / "state.db")) as db:
            assert db.execute("SELECT posted FROM part").fetchall() == [
                (net.messages[ROOT][0]["id"],)
            ]
        assert hub.deliver(sender) == 0
        assert len(net.sent) == 1


def test_proven_absence_retries_but_empty_history_is_not_proof(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    now = 10.0
    monkeypatch.setattr("wakki_core.store.time", lambda: now)
    net = Network()
    net.lose = True
    with net.client() as client, manual_ledger(tmp_path / "state.db") as hub:
        sender = _queue(hub, Channels(client, ACCESS, BOT))
        net.reset_nonce = True
        assert hub.deliver(sender) == 0
        net.lose = False
        net.messages[ROOT] = []
        now += 2
        assert hub.deliver(sender) == 0
        net.messages[ROOT] = [row(ROOT, REF)]
        now += 4
        assert hub.deliver(sender) == 1
        assert len(net.sent) == 2
        assert net.sent[0] == net.sent[1]
        assert net.sent[0]["enforce_nonce"] is True
        assert len(str(net.sent[0]["nonce"])) <= 25


def test_lost_http_confirmation_recovers_in_same_turn(tmp_path: Path) -> None:
    net = Network()
    net.lose = True
    with net.client() as client, manual_ledger(tmp_path / "state.db") as hub:
        api = Channels(client, ACCESS, BOT)
        sender = _queue(hub, api)
        Intake(hub, api, after="0").pump()
        assert hub.deliver(sender) == 0
        assert not list(hub.inbox())
        assert len(net.sent) == 1
        assert net.requests[-1].method == "GET"


def test_cancellation_between_send_and_receipt_never_resends(tmp_path: Path) -> None:
    net = Network()
    net.lose = True
    with net.client() as client, manual_ledger(tmp_path / "state.db") as hub:
        api = Channels(client, ACCESS, BOT)
        sender = _queue(hub, api)
        net.reset_nonce = True
        assert hub.deliver(sender) == 0
        original = {"guild_id": GUILD, "channel_id": ROOT, "id": REF}
        Intake(hub, api, after="0").event("MESSAGE_DELETE", json.dumps(original))
        net.messages[ROOT] = [row(ROOT, REF)]
        assert hub.deliver(sender) == 0
        assert len(net.sent) == 1


def test_stop_authority_and_order(tmp_path: Path) -> None:
    rules = {
        " !stop ": True,
        "!멈춰": True,
        "  StOp.!!\n": True,
        " 멈춰! ": True,
        "stop?": False,
        "잠깐 멈춰": False,
        "멈춰 줘": False,
        "don't stop": False,
        "stop": True,
        "멈춰": True,
    }
    for i, (body, file, reverse) in enumerate(product(rules, (0, 1), (0, 1))):
        net = Network()
        path = tmp_path / str(i)
        command = row(ROOT, str(FIRST + 1), body)
        if file:
            command["attachments"] = [{"id": "789"}]
        net.messages[ROOT].insert(0, command)
        if reverse:
            net.messages[ROOT].reverse()
        with manual_ledger(path) as hub, net.client() as client:
            intake = Intake(hub, Channels(client, ACCESS, BOT), after="0")
            intake.recover()
        with manual_ledger(path) as hub, net.client() as client:
            intake = Intake(hub, Channels(client, ACCESS, BOT), after="0")
            intake.recover()
            intake.event("MESSAGE_CREATE", json.dumps({**command, "guild_id": GUILD}))
            if rules[body] and not file:
                assert hub.claim("test") is None
                assert hub.fire(1) == 1
                intake.pump()
                assert len(net.sent) == 1
                assert "멈춤을 요청" in str(net.sent[0]["content"])
            else:
                job = hub.claim("test")
                assert job
                assert job.letter.source.message == REF
                assert hub.answer(Answer(identity=job.identity, parts=("first",)))
                follow = hub.claim("test")
                assert follow
                assert follow.letter.content == body
            assert any(r.method == "PUT" and "/reactions/" in r.url.path for r in net.requests)


@pytest.mark.parametrize("state", ["waiting", "before", "issued", "posted", "absent"])
def test_stop_reply_and_post_boundary(tmp_path: Path, state: str) -> None:
    net = Network()
    with net.client() as client, manual_ledger(tmp_path / "ledger") as hub:
        api = Channels(client, ACCESS, BOT)
        intake = Intake(hub, api, after="0")
        intake.recover()
        job = hub.claim("test")
        assert job
        second = str(FIRST + 1)
        intake.event("MESSAGE_CREATE", json.dumps({**row(ROOT, second), "guild_id": GUILD}))
        if state not in ("waiting", "absent"):
            assert hub.answer(Answer(identity=job.identity, parts=("first",)))
        if state in ("issued", "posted"):
            net.lose = state == "issued"
            net.history_status = 403
            intake.pump()
            net.lose = False
            net.history_status = 200
        ref = {"waiting": second, "absent": "777"}.get(state, REF)
        command = dict(row(ROOT, str(FIRST + 2), "멈춰"), guild_id=GUILD, type=19)
        command["message_reference"] = {"message_id": ref}
        intake.event("MESSAGE_CREATE", json.dumps(command))
        intake.event("MESSAGE_CREATE", json.dumps(command))
        assert hub.fire(1) == 1
        intake.pump()
        intake.pump()
        texts = [str(p["content"]) for p in net.sent]
        assert texts.count("first") == int(state in ("posted", "issued"))
        assert ("멈출 일이 없습니다." in texts) == (state in ("posted", "absent"))
        assert len(texts) == 1 + texts.count("first")
        if state in ("waiting", "absent"):
            assert hub.answer(Answer(identity=job.identity, parts=("ok",)))
        assert (hub.claim("test") is None) == (state == "waiting")


def test_reply_stop_closes_finished_question(tmp_path: Path) -> None:
    net = Network()
    path = tmp_path / "ledger"
    with net.client() as client, manual_ledger(path) as hub:
        intake = Intake(hub, Channels(client, ACCESS, BOT), after="0")
        intake.recover()
        job = hub.claim("test")
        assert job
        assert hub.answer(Answer(identity=job.identity, parts=("choose",), buttons=("go",)))
        intake.pump()
        question = net.messages[ROOT][0]
        command = dict(row(ROOT, str(FIRST + 3000), "멈춰"), guild_id=GUILD, type=19)
        command["message_reference"] = {"message_id": question["id"]}
        intake.event("MESSAGE_CREATE", json.dumps(command))
        assert not list(hub.decisions())
        assert not hub.press(
            job.letter.source.model_copy(update={"message": question["id"]}), _code(net, 0), "999"
        )
    with net.client() as client, manual_ledger(path) as hub:
        intake = Intake(hub, Channels(client, ACCESS, BOT), after="0")
        intake.recover()
        intake.event("MESSAGE_CREATE", json.dumps(command))
        assert hub.fire(1) == 1
        intake.pump()
        assert question["components"] == []
        assert not list(hub.unpainted())
        assert [p["content"] for p in net.sent] == ["choose", "질문의 선택 버튼을 닫았습니다."]
        assert not hub.claim("test")


def test_recovery_deadline_persists_and_failure_warns_once(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = tmp_path / "state.db"
    now = 10.0
    monkeypatch.setattr("wakki_core.state.time", lambda: now)
    with ledger(path) as hub:
        scan = hub.begin(ROOM, "5")
        now += 29
        hub.warn_due()
        assert not list(hub.warnings())
    with ledger(path) as hub:
        assert hub.begin(ROOM, "999") == scan
        now += 1
        hub.warn_due()
        assert len(list(hub.warnings())) == 1
        now += 1
        hub.warn_due(scan)
        assert len(list(hub.warnings())) == 1
        hub.finish(scan, "6")
        second = hub.begin(ROOM, "0")
        assert second.cursor == "6"
        hub.warn_due(second)
        hub.warn_due(second)
        assert len(list(hub.warnings())) == 2


def test_reconnect_reorders_live_traffic_and_applies_edits_and_early_delete(tmp_path: Path) -> None:
    net = Network()
    pending: list[Dispatch] = []
    gateway = Gateway(pending.append)
    with net.client() as client, manual_ledger(tmp_path / "state.db") as hub:
        api = Channels(client, ACCESS, BOT)
        intake = Intake(hub, api, after="0")
        anyio.run(gateway.on_disconnect)
        pending.pop().deliver(intake.event)
        for i in (2, 1):
            msg = row(ROOT, str(FIRST + i))
            net.messages[ROOT].insert(0, msg)
            raw = json.dumps({"op": 0, "t": "MESSAGE_CREATE", "d": {**msg, "guild_id": GUILD}})
            anyio.run(gateway.on_socket_raw_receive, raw)
            pending.pop().deliver(intake.event)
        assert hub.claim("busy") is None
        target = {"guild_id": GUILD, "channel_id": ROOT, "id": REF}
        intake.event("MESSAGE_DELETE", json.dumps(target))
        net.messages[ROOT].sort(key=lambda x: int(str(x["id"])), reverse=True)
        intake.event("RESUMED", "{}")
        net.messages[ROOT][1]["content"] = "edited"
        intake.event("MESSAGE_UPDATE", json.dumps({**target, "id": str(FIRST + 1)}))
        job = hub.claim("test")
        assert job is not None
        assert job.letter.source.message == str(FIRST + 1)
        assert job.letter.content == "edited"
        net.messages[ROOT][1]["content"] = "late"
        intake.event("MESSAGE_UPDATE", json.dumps({**target, "id": str(FIRST + 1)}))
        assert str(FIRST + 1) in next(hub.inbox()).content
        intake.event("MESSAGE_DELETE", json.dumps({**target, "id": str(FIRST + 1)}))
        assert not hub.answer(Answer(identity=job.identity, parts=("canceled",)))
        assert hub.claim("still stopping") is None
        assert list(hub.cancelling()) == [job.identity.call]
        assert hub.stopped(job.identity.call)
        assert not hub.stopped(job.identity.call)
        following = hub.claim("test")
        assert following is not None
        assert following.letter.source.message == str(FIRST + 2)


def test_history_http_deadline_and_repeat_failure(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    net = Network()
    now = 100.0
    monkeypatch.setattr("wakki_core.state.time", lambda: now)

    def slow(request: httpx2.Request) -> httpx2.Response:
        nonlocal now
        if request.url.path.endswith("/messages"):
            now += 30
        return net.request(request)

    with (
        httpx2.Client(
            base_url="https://example.invalid/api/v10/", transport=httpx2.MockTransport(slow)
        ) as client,
        ledger(tmp_path / "state.db") as hub,
    ):
        intake = Intake(hub, Channels(client, ACCESS, BOT), after="0")
        assert intake.fill(ROOT)
        assert len(list(hub.warnings())) == 1
        net.messages[ROOT].insert(0, row(ROOT, str(FIRST + 1)))
        net.history_status = 403
        assert not intake.fill(ROOT)
        assert not intake.fill(ROOT)
        assert hub.claim() is None
        assert len(list(hub.warnings())) == 2
        net.history_status = 200
        assert intake.fill(ROOT)
        assert hub.claim() is not None
        assert len(list(hub.warnings())) == 2


def test_migration_preserves_queued_original_and_keeps_one_backup(tmp_path: Path) -> None:
    path = tmp_path / "state.db"
    schema = Path(__file__).parents[1] / "wakki_core" / "schema.sql"
    net = Network()
    with closing(sqlite3.connect(path)) as db:
        _ = db.executescript(schema.read_text(encoding="utf-8"))
        _ = db.execute("INSERT INTO work VALUES ('w','s','discord',?,?,?)", (GUILD, ROOT, ROOT))
        source = {"service": "discord", "space": GUILD, "room": ROOT, "message": REF}
        raw = {"source": source, "conversation": ROOT, "author": OWNER, "content": "prior"}
        _ = db.execute(
            "INSERT INTO request(request_id,session_id,letter) VALUES ('r','s',?)",
            (json.dumps(raw),),
        )
        db.commit()
    with manual_ledger(path) as hub:
        active = hub.claim("test")
        assert active is not None
        assert active.letter.content == "prior"
        assert hub.answer(Answer(identity=active.identity, parts=("after migration",)))
    with manual_ledger(path) as hub, net.client() as client:
        assert hub.deliver(Sender(Channels(client, ACCESS, BOT), hub.known)) == 1
    [backup] = list(tmp_path.glob("*.v1"))
    with closing(sqlite3.connect(backup)) as db:
        assert db.execute("PRAGMA user_version").fetchone() == (1,)
        assert db.execute("SELECT request_id FROM request").fetchall() == [("r",)]


def test_failed_active_list_does_not_hide_archives(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    now = 10.0
    monkeypatch.setattr("wakki_core.state.time", lambda: now)
    monkeypatch.setattr("wakki_core.intake.time", lambda: now)
    net = Network()
    net.messages[ROOT] = []
    net.messages[THREAD] = [row(THREAD, REF)]

    def unavailable(request: httpx2.Request) -> httpx2.Response:
        if request.url.path.endswith("/active"):
            return httpx2.Response(503)
        return net.request(request)

    with (
        httpx2.Client(
            base_url="https://example.invalid/api/v10/", transport=httpx2.MockTransport(unavailable)
        ) as client,
        ledger(tmp_path / "state.db") as hub,
    ):
        intake = Intake(hub, Channels(client, ACCESS, BOT), after="0")
        intake.recover()
        intake.retry()
        assert not hub.waiting("discord-index", GUILD)
        now += 2
        assert hub.waiting("discord-index", GUILD) == {"active"}
        assert len(list(hub.warnings())) == 1
        job = hub.claim()
        assert job is not None
        assert job.letter.source.room == THREAD


def test_archived_thread_attachments_mentions_and_button(tmp_path: Path) -> None:
    net = Network()
    net.messages[ROOT] = []
    net.messages[THREAD] = [row(THREAD, REF)]
    with net.client() as client, manual_ledger(tmp_path / "state.db") as hub:
        api = Channels(client, ACCESS, BOT)
        intake = Intake(hub, api, after="0")
        intake.recover()
        job = hub.claim("test")
        assert job is not None
        assert job.letter.source.room == THREAD
        parts = fragments("한" * 1999 + f"<@{OWNER}> <@777> @everyone")
        files = (Upload(name="proof.bin", data=bytes(range(256))),)
        assert hub.answer(Answer(identity=job.identity, parts=parts, files=files, buttons=("go",)))
        sender = Sender(api, hub.known)
        assert hub.deliver(sender) == 1
        assert not net.archived
        assert hub.deliver(sender) == 1
        assert len(net.sent) == 2
        disabled: dict[str, list[str] | bool] = {
            "parse": [],
            "roles": [],
            "users": [],
            "replied_user": False,
        }
        assert net.sent[0]["allowed_mentions"] == disabled
        assert net.sent[1]["allowed_mentions"] == {**disabled, "users": [OWNER]}
        assert bytes(range(256)) in net.requests[-1].content
        msg = str(net.messages[THREAD][0]["id"])
        _ = sender.edit(THREAD, msg, "removed", lambda: None)
        assert net.messages[THREAD][0]["allowed_mentions"] == disabled
        code = _code(net, 1)
        action = {
            "guild_id": GUILD,
            "channel_id": THREAD,
            "id": "998",
            "token": "offline",
            "type": 3,
            "member": {"user": {"id": OWNER}},
            "message": {"id": msg, "author": {"id": BOT}},
            "data": {"component_type": 2, "custom_id": code},
        }
        intake.event(
            "INTERACTION_CREATE", json.dumps({**action, "member": {"user": {"id": "777"}}})
        )
        assert not list(hub.clicks())
        intake.event("INTERACTION_CREATE", json.dumps(action))
        assert net.requests[-1].url.path.endswith("/callback")
        assert list(hub.clicks()) == [(job.identity.work, code, "998")]
        assert not hub.press(job.letter.source.model_copy(update={"message": msg}), code, "999")
        intake.pump()
        assert net.messages[THREAD][0]["content"] == "removed"
        assert net.messages[THREAD][0]["components"] == [
            {
                "type": 1,
                "components": [
                    {"type": 2, "style": 3, "label": "go", "custom_id": code, "disabled": True}
                ],
            }
        ]
        follow = hub.claim("test")
        assert follow
        assert isinstance(follow.payload, Selection)
        assert follow.payload.question == "".join(parts)
        assert follow.payload.asked_by == job.identity.call
        assert follow.identity.session == job.identity.session
        assert follow.payload.content == "go"


class _Button(BaseModel):
    custom_id: str
    label: str


class _Row(BaseModel):
    components: list[_Button]


def _code(net: Network, index: int) -> str:
    rows = net.sent[index]["components"]
    assert isinstance(rows, list)
    [button] = _Row.model_validate(rows[0]).components
    assert button.label == "go"
    return button.custom_id


def test_repeated_label_does_not_alias_decisions(tmp_path: Path) -> None:
    net = Network()
    net.messages[THREAD] = [row(THREAD, str(FIRST + 1))]
    with net.client() as client, manual_ledger(tmp_path / "state.db") as hub:
        intake = Intake(hub, Channels(client, ACCESS, BOT), after="0")
        intake.recover()
        for _ in range(2):
            job = hub.claim("test")
            assert job is not None
            answer = Answer(identity=job.identity, parts=("ok",), buttons=("go",))
            assert hub.answer(answer)
            assert hub.answer(answer)
            intake.pump()
        assert len(net.sent) == 2
        assert _code(net, 0) != _code(net, 1)
        for payload in net.sent:
            assert '"label": "go"' in json.dumps(payload)


@pytest.mark.parametrize("status", [429, 503])
def test_edit_recheck_before_assignment(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, status: int
) -> None:
    now = 5.0
    monkeypatch.setattr("wakki_core.state.time", lambda: now)
    monkeypatch.setattr("wakki_core.intake.time", lambda: now)
    net = Network()
    with net.client() as client, ledger(tmp_path / "state.db") as hub:
        intake = Intake(hub, Channels(client, ACCESS, BOT), after="0")
        intake.recover()
        net.messages[ROOT][0]["content"] = "updated"
        net.refresh_status = status
        target = {"guild_id": GUILD, "channel_id": ROOT, "id": REF}
        intake.event("MESSAGE_UPDATE", json.dumps(target))
        assert hub.claim() is None
        [(ticket, warning)] = list(hub.warnings())
        assert ticket
        assert ROOT in warning
        net.refresh_status = 200
        if status == 429:
            count = len(net.requests)
            intake.retry()
            assert len(net.requests) == count
        now += 2
        intake.retry()
        job = hub.claim()
        assert job is not None
        assert job.letter.content == "updated"


def test_429_on_read_preserves_send_evidence(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    now = 4.0
    monkeypatch.setattr("wakki_core.store.time", lambda: now)
    net = Network()
    net.lose = True
    path = tmp_path / "state.db"
    with net.client() as client, manual_ledger(path) as hub:
        sender = _queue(hub, Channels(client, ACCESS, BOT))
        net.history_status = 429
        assert hub.deliver(sender) == 0
        [notice] = list(hub.inbox())
        assert notice.event.startswith("unknown:")
    with net.client() as client, manual_ledger(path) as hub:
        sender = Sender(Channels(client, ACCESS, BOT), hub.known)
        before = len(net.requests)
        net.history_status = 200
        now += 1
        assert hub.deliver(sender) == 0
        assert len(net.requests) == before
        now += 1
        assert hub.deliver(sender) == 1
        assert len(net.sent) == 1


def test_lead_shelves_only_the_matching_unknown(tmp_path: Path) -> None:
    net = Network()
    net.lose = net.reset_nonce = True
    with net.client() as client, manual_ledger(tmp_path / "state.db") as hub:
        sender = _queue(hub, Channels(client, ACCESS, BOT))
        assert hub.deliver(sender) == 0
        [notice] = list(hub.inbox())
        part = PartId(notice.event.removeprefix("unknown:"))
        assert not hub.shelve(WorkId("other"), part)
        assert hub.shelve(notice.work, part)
        assert hub.deliver(sender) == 0
        assert len(net.sent) == 1


def test_completed_edit_retry_and_room_cutoff_survive_restart(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    now = 10.0
    monkeypatch.setattr("wakki_core.state.time", lambda: now)
    monkeypatch.setattr("wakki_core.intake.time", lambda: now)
    net = Network()
    path = tmp_path / "state.db"
    with net.client() as client, manual_ledger(path) as hub:
        api = Channels(client, ACCESS, BOT)
        sender = _queue(hub, api)
        assert hub.deliver(sender) == 1
        net.refresh_status = 503
        target = {"guild_id": GUILD, "channel_id": ROOT, "id": REF}
        intake = Intake(hub, api, after="0")
        intake.event("MESSAGE_UPDATE", json.dumps(target))
        assert not hub.waiting("discord", GUILD)
        now += 2
        assert hub.waiting("discord", GUILD) == {ROOT}
    net.refresh_status = 200
    net.messages[ROOT][-1]["content"] = "edited"
    follow = str(FIRST + 20)
    net.messages[ROOT].insert(1, row(ROOT, follow))
    net.messages[THREAD] = [row(THREAD, str(FIRST + 30))]
    with net.client() as client, manual_ledger(path) as hub:
        intake = Intake(hub, Channels(client, ACCESS, BOT), after=str(FIRST + 50))
        intake.recover()
        assert REF in next(hub.inbox()).content
        job = hub.claim("test")
        assert job is not None
        assert job.letter.source.message == follow
        assert hub.claim("old thread post") is None


def test_confirmed_thread_deletion_fences_session(tmp_path: Path) -> None:
    net = Network()
    net.messages[ROOT] = []
    net.messages[THREAD] = [row(THREAD, REF)]
    with net.client() as client, ledger(tmp_path / "state.db") as hub:
        intake = Intake(hub, Channels(client, ACCESS, BOT), after="0")
        intake.event("THREAD_LIST_SYNC", json.dumps({"threads": [net.channel(THREAD)]}))
        job = hub.claim()
        assert job is not None
        target = {"guild_id": GUILD, "id": THREAD, "parent_id": ROOT}
        intake.event("THREAD_DELETE", json.dumps(target))
        assert list(hub.cancelling()) == [job.identity.call]
        assert THREAD not in hub.rooms("discord", GUILD)
        assert THREAD in next(hub.warnings())[1]


def test_rate_limited_second_page_keeps_ambiguous_evidence(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    now = 5.0
    monkeypatch.setattr("wakki_core.store.time", lambda: now)
    net = Network()
    net.lose = net.reset_nonce = True
    blocked = True

    def limited(request: httpx2.Request) -> httpx2.Response:
        if blocked and net.sent and "before" in request.url.params:
            return httpx2.Response(429, json={"retry_after": 2})
        return net.request(request)

    with (
        httpx2.Client(
            base_url="https://example.invalid/api/v10/", transport=httpx2.MockTransport(limited)
        ) as client,
        manual_ledger(tmp_path / "state.db") as hub,
    ):
        sender = _queue(hub, Channels(client, ACCESS, BOT))
        net.messages[ROOT].insert(0, row(ROOT, str(FIRST + 1)))
        assert hub.deliver(sender) == 0
        [notice] = list(hub.inbox())
        assert notice.event.startswith("unknown:")
        blocked = False
        now += 2
        assert hub.deliver(sender) == 0
        # Continue the older page first, then look once more above the first page.
        resumed, head = (request.url.params for request in net.requests[-2:])
        assert resumed["before"] == str(FIRST + 1)
        assert "before" not in head
        assert REF in next(hub.inbox()).content
        assert len(net.sent) == 1


@pytest.mark.parametrize("status", [401, 403])
def test_permission_restored_retries_original_part(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, status: int
) -> None:
    net = Network()
    now = 10.0
    monkeypatch.setattr("wakki_core.store.time", lambda: now)
    with net.client() as client, manual_ledger(tmp_path / "db") as hub:
        sender = _queue(hub, Channels(client, ACCESS, BOT))
        net.fail = status
        assert hub.deliver(sender) == 0
        assert REF in next(hub.inbox()).content
        net.fail = 0
        now += 29
        assert hub.deliver(sender) == 0
        now += 1
        assert hub.deliver(sender) == 1
        assert len(net.sent) == 1


def test_rate_limit_and_lock_have_distinct_outcomes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    net = Network()
    now = 1.0
    monkeypatch.setattr("wakki_core.store.time", lambda: now)
    with net.client() as client, manual_ledger(tmp_path / "state.db") as hub:
        sender = _queue(hub, Channels(client, ACCESS, BOT))
        net.fail = 429
        assert hub.deliver(sender) == 0
        net.fail = 0
        now += 1
        assert hub.deliver(sender) == 0
        now += 1
        assert hub.deliver(sender) == 1
        assert len(net.sent) == 1
    net.messages[THREAD] = [row(THREAD, REF)]
    net.messages[ROOT] = []
    net.locked = True
    with net.client() as client, manual_ledger(tmp_path / "other.db") as hub:
        sender = _queue(hub, Channels(client, ACCESS, BOT))
        assert hub.deliver(sender) == 1
        assert len(net.sent) == 1
        assert THREAD in next(hub.inbox()).content


@pytest.mark.parametrize("on_time", [True, False])
def test_timeout_warns_only_lead_without_post_delay(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, *, on_time: bool
) -> None:
    net = Network()
    now = 10.0
    monkeypatch.setattr("wakki_core.store.time", lambda: now)
    monkeypatch.setattr("wakki_core.inspection.time", lambda: now)
    release = Event()
    started = Event()
    received: list[Post] = []
    workers: list[Thread] = []

    def inspect(check: Check) -> str:
        workers.append(current_thread())
        received.extend(check.parts)
        started.set()
        _ = release.wait(5)
        return "not allowed"

    inspector = Inspector(inspect)
    with net.client() as client, manual_ledger(tmp_path / "state.db") as hub:
        api = Channels(client, ACCESS, BOT)
        Intake(hub, api, after="0").recover()
        job = hub.claim("test")
        assert job is not None
        hub.enable_check(job.identity.work, enabled=True)
        assert hub.answer(Answer(identity=job.identity, parts=("unchanged",)))
        try:
            assert hub.deliver(Sender(api, hub.known), inspector) == 1
            assert started.wait(1)
            assert received[0].body == net.sent[0]["content"] == "unchanged"
            if on_time:
                release.set()
                workers[0].join(1)
                assert not workers[0].is_alive()
            now += 5
            hub.collect(inspector)
            expected = "not allowed" if on_time else "Checker timed out"
            assert [r.content for r in hub.inbox()] == [expected]
        finally:
            release.set()
