"""Private delivery is a positive receipt, never the absence of a Discord post."""

import sqlite3
from contextlib import closing
from pathlib import Path
from typing import Final, Literal

import pytest
from pydantic import TypeAdapter, ValidationError

from wakki_core.board import Card, snapshot
from wakki_core.domain import Answer, Upload
from wakki_core.engine import Engine
from wakki_core.reporting import Envelope, Handler, Progress
from wakki_core.simulation import manual_ledger as ledger
from wakki_core.simulation import peer

from .test_engine import EXE, letter

CASES: Final = (
    ("work", "lead", False),
    ("work", "owner", True),
    ("work", "none", True),
    ("lead", "lead", False),
    ("lead", "owner", False),
    ("lead", "none", False),
)


@pytest.mark.parametrize(("handler", "needs", "public"), CASES)
def test_recipient_and_thread_matrix(
    tmp_path: Path, handler: Handler, needs: Literal["lead", "owner", "none"], *, public: bool
) -> None:
    path = tmp_path / "ledger"
    file = Upload(name="note.txt", data=b"private-or-public")
    body = "주인님 호출, 리드 전용, 알림 없음" * 150
    with ledger(path) as hub:
        _ = hub.receive(letter(), parent="777")
        cards = TypeAdapter(list[Card])
        [waiting] = cards.validate_json(snapshot(path))
        assert (waiting.model, waiting.last_report_ms) == (None, None)
        job = hub.claim("exe")
        assert job is not None
        item = Progress(
            call=job.identity.call, event="same", needs=needs, content=body, files=(file,)
        )
        number = hub.progress(item, handler=handler)
        [working] = cards.validate_json(snapshot(path))
        assert (working.room, working.thread_id) == ("777", job.letter.source.room)
        assert (working.model, working.live) == (job.identity.model, True)
        assert working.last_report_ms is not None
        assert working.last_report_ms > 0
        assert hub.answer(Answer(identity=job.identity, parts=("최종 답",)))
    inbox: list[Envelope] = []

    def accept(env: Envelope) -> str:
        inbox.append(env)
        return env.number

    with ledger(path) as hub, peer(tmp_path / "out") as receiver:
        assert hub.progress(item, handler="work" if handler == "lead" else "lead") == number
        [idle] = cards.validate_json(snapshot(path))
        assert idle.last_report_ms == working.last_report_ms
        assert not idle.live
        assert idle.model == working.model
        with pytest.raises(FileExistsError):
            _ = hub.progress(item.model_copy(update={"content": "different"}), handler=handler)
        assert hub.forward(accept) == int(not public)
        assert hub.forward(accept) == 0
        while hub.deliver(receiver):
            continue
        posts = [r.post for r in receiver.history()]
        assert posts[-1].body == "최종 답"
        assert all(p.source == job.letter.source for p in posts)
        assert "".join(p.body for p in posts[:-1]) == (body if public else "")
        assert [f for p in posts for f in p.files] == ([file] if public else [])
        assert inbox == (
            [] if public else [Envelope(number=number, work=job.identity.work, report=item)]
        )
        assert body.encode() not in snapshot(path)
    with closing(sqlite3.connect(path)) as db:
        _ = db.execute("PRAGMA foreign_keys=ON")
        if public:
            with pytest.raises(sqlite3.IntegrityError):
                _ = db.execute("INSERT INTO lead_receipt(report_id) VALUES (?)", (number,))
        else:
            with pytest.raises(sqlite3.IntegrityError):
                _ = db.execute(
                    "INSERT INTO publication(batch_id,request_id,report_id) VALUES (?,?,?)",
                    (number, job.identity.request, number),
                )
        assert not db.execute("PRAGMA foreign_key_check").fetchall()


@pytest.fixture
def anyio_backend() -> str:
    return "asyncio"


@pytest.mark.anyio
async def test_lead_retry_after_restart_and_lost_confirmation(tmp_path: Path) -> None:
    path = tmp_path / "ledger"
    attempts: list[str] = []
    received: dict[str, Envelope] = {}

    def deliver(env: Envelope) -> str | None:
        attempts.append(env.number)
        if env.report.event == "a":
            if attempts.count(env.number) == 1:
                raise ConnectionError(env.number)
            if attempts.count(env.number) == 2:
                return "unrelated"
            if env.number not in received:
                received[env.number] = env
                return None
        received[env.number] = env
        return env.number

    with ledger(path) as hub:
        _ = hub.receive(letter())
        job = hub.claim("exe")
        assert job is not None
        a = Progress(call=job.identity.call, event="a", needs="lead", content="공개를 요청합니다")
        b = Progress(call=job.identity.call, event="b", content="바로 처리")
        first = hub.progress(a, handler="work")
        second = hub.progress(b, handler="lead")
        with pytest.raises(ValidationError):
            _ = Progress.model_validate({**a.model_dump(), "needs": "unrecognized"})
        assert hub.answer(Answer(identity=job.identity, parts=("답",)))
        assert hub.forward(deliver) == 1
        assert list(received) == [second]
    for n in range(4):
        with ledger(path) as hub, peer(tmp_path / "out") as receiver:
            engine = Engine(hub, tmp_path, EXE, lead=deliver)
            await engine.watch(n)
            _ = hub.deliver(receiver)
            assert [r.post.body for r in receiver.history()] == ["답"]
    assert attempts == [first, second, first, first, first]
    assert {k: e.report for k, e in received.items()} == {first: a, second: b}


def test_live_publication_upgrade(tmp_path: Path) -> None:
    path = tmp_path / "ledger"
    package = Path(__file__).parents[1] / "wakki_core"
    with closing(sqlite3.connect(path)) as db, db:
        _ = db.execute("PRAGMA foreign_keys=ON")
        for script in ("schema.sql", "v2.sql", "v3.sql", "v4.sql"):
            _ = db.executescript((package / script).read_text(encoding="utf-8"))
        source = letter()
        _ = db.execute(
            """INSERT INTO work(work_id,session_id,service,space,room,conversation,inspect)
               VALUES (?,?,?,?,?,?,0)""",
            (
                "w",
                "s",
                source.source.service,
                source.source.space,
                source.source.room,
                source.conversation,
            ),
        )
        _ = db.execute("INSERT INTO request VALUES ('r','s',?)", (source.model_dump_json(),))
        _ = db.execute("INSERT INTO invocation VALUES ('c','r','s','m','answered')")
        _ = db.execute("INSERT INTO publication(batch_id,request_id,call_id) VALUES ('c','r','c')")
        _ = db.execute(
            "INSERT INTO part(part_id,batch_id,position,body) VALUES ('p','c',0,'before')"
        )
    with ledger(path) as hub, peer(tmp_path / "out") as receiver:
        assert hub.deliver(receiver) == 1
        assert [r.post.body for r in receiver.history()] == ["before"]
        assert hub.forward(lambda e: e.number) == 0
    with closing(sqlite3.connect(path)) as db:
        assert not db.execute("PRAGMA foreign_key_check").fetchall()
        assert db.execute("PRAGMA user_version").fetchone() == (27,)
        assert db.execute("SELECT stop_ref FROM request WHERE request_id='r'").fetchone() == (None,)
        assert db.execute("SELECT limited FROM part WHERE part_id='p'").fetchone() == (0,)
