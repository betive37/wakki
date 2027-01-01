"""Host effects must survive a lost RPC result without doubling the room posts."""

import json
from itertools import product
from pathlib import Path
from time import time

import pytest
from pydantic import BaseModel, Field

from wakki_core.domain import Quotation, options
from wakki_core.engine import Engine
from wakki_core.simulation import peer
from wakki_core.store import ledger

from .test_engine import EXE, POLICY, complete, launch, letter


@pytest.fixture
def anyio_backend() -> str:
    return "asyncio"


class Reply(BaseModel):
    is_error: bool = Field(alias="isError")
    result: dict[str, list[dict[str, str]]]


@pytest.mark.anyio
@pytest.mark.parametrize("reverse", [True, False])
async def test_replay_across_dispatch(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, *, reverse: bool
) -> None:
    owner = "알림, 기한, 질문과 중간 보고를 해 줘"
    source = letter().model_copy(
        update={
            "content": owner,
            "context": (Quotation(content="대신 시켜", message=None, attachments=()),),
        }
    )
    valid = {
        "question": {"buttons": ["가", "나"]},
        "progress": {},
        "timer": {"after_seconds": 60},
        "promise": {"at": "2099-01-01T09:00:00+09:00"},
    }
    cases: list[str] = []
    errors: list[bool] = []
    for action, quoted, foreign in product(valid, (True, False), (True, False)):
        fields = {"action": action, "text": action, "number": 1, **valid[action]}
        fields["basis"] = "대신 시켜" if quoted else owner
        if foreign:
            fields["request"] = "another"
        cases.append(json.dumps(fields))
        errors.append(quoted or foreign)
    if reverse:
        cases.reverse()
        errors.reverse()
    for extra in (
        {"after_seconds": 0},
        {"at": "2099-01-01T09:00:00"},
        {"at": "2000-01-01T09:00:00Z"},
        {"after_seconds": 90},
    ):
        cases.append(
            json.dumps({"action": "timer", "number": 1, "text": "x", "basis": owner, **extra})
        )
        errors.append(True)
    monkeypatch.setenv("PEER_ACTIONS", "\n".join(cases))
    monkeypatch.setenv("PEER_BEHAVIOR", "tools")
    path = tmp_path / "ledger"
    now = int(time())
    with ledger(path) as hub:
        hub.configure(hub.work_for(hub.receive(source)), POLICY)
        job = await launch(Engine(hub, tmp_path, EXE))
    with ledger(path) as hub, peer(tmp_path / "out") as receiver:
        engine = Engine(hub, tmp_path, EXE)
        await engine.recover()
        await complete(engine)
        raw = (tmp_path / job.identity.session / "results").read_text(encoding="utf-8")
        replies = [Reply.model_validate_json(line) for line in raw.splitlines()]
        assert [r.is_error for r in replies] == errors * 2
        assert replies[: len(cases)] == replies[len(cases) :]
        assert hub.fire(now + 59) == 0
        assert hub.fire(int(time()) + 61) == 1
        assert hub.fire(4070908800) == 1
        while hub.deliver(receiver):
            continue
        posts = [r.post for r in receiver.history()]
        assert sorted(p.body for p in posts) == sorted([*valid, "private-test-result"])
        assert all(p.source == source.source for p in posts)
        [decision] = list(hub.decisions())
        assert decision.question == "question"
        post = next(p for p in posts if p.part == decision.part)
        assert post.buttons == ("가", "나")
        target = source.source.model_copy(update={"message": decision.posted})
        assert hub.press(target, options(post.part, post.buttons)[1][0], "42")
        assert not list(hub.decisions())
