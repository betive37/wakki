"""The runner sees only current, bounded copies. The owner sees any gaps."""

import json
from contextlib import ExitStack
from itertools import product
from pathlib import Path

import anyio
import httpx2
import pytest
from anyio.lowlevel import checkpoint
from pydantic import JsonValue

from wakki_core.discord import Message
from wakki_core.engine import Engine
from wakki_core.inbound import Files, fetch
from wakki_core.simulation import peer
from wakki_core.store import ledger

from .peer import REF, ROOT, row
from .test_discord import ACCESS
from .test_engine import EXE, POLICY, recorded
from .traffic import GUILD


def media(number: int, size: int) -> dict[str, JsonValue]:
    return {
        "id": str(number),
        "filename": "../../sample.pdf",
        "size": size,
        "url": f"https://cdn.discordapp.com/attachments/{ROOT}/{number}/x.pdf?stamp=private",
    }


@pytest.mark.anyio
@pytest.mark.parametrize("anyio_backend", ["asyncio"])
async def test_scoped_files_survive_until_runner_exit(tmp_path: Path) -> None:
    original = row(ROOT, REF)
    original.update(
        guild_id=GUILD,
        referenced_message={"content": "quoted order", "attachments": [media(6, 3)]},
    )
    original["attachments"] = [
        media(1, 3),
        media(2, 2),
        media(3, 9 << 20),
        media(4, 3),
        media(5, 3),
    ]
    hits: list[str] = []

    def respond(request: httpx2.Request) -> httpx2.Response:
        if request.url.host == "example.invalid":
            assert request.url.path == f"/channels/{ROOT}/messages/{REF}"
            assert "authorization" in request.headers
            return httpx2.Response(200, json=original)
        assert "authorization" not in request.headers
        hits.append(request.url.path.split("/")[-2])
        return httpx2.Response(200, stream=httpx2.ByteStream(b"pdf"))

    async with httpx2.AsyncClient(
        base_url="https://example.invalid",
        transport=httpx2.MockTransport(respond),
        headers={"Authorization": "test"},
    ) as client:
        with ledger(tmp_path / "ledger") as hub, peer(tmp_path / "out") as receiver:
            letter = ACCESS.accept(Message.model_validate_json(json.dumps(original)))
            assert letter
            _ = hub.receive(letter, initial=POLICY)
            hub.effects.serving = True
            engine = Engine(hub, tmp_path, EXE)
            engine.client = client
            job = await engine.assign()
            assert job
            received = tmp_path / job.identity.session / "received"
            with anyio.fail_after(10):
                while not hub.issued(job.identity.call):
                    hub.effects.collect()
                    _ = await engine.step(0.01)
                while not received.exists() or not received.stat().st_size:
                    await checkpoint()
            assert hits == ["1", "2", "4"]
            assert "private" not in received.read_text(encoding="utf-8")
            data = recorded(tmp_path, job)[0]
            assert "quoted order" not in data["instruction"]
            assert "quoted order" in data["quotedData"]
            manifest = Files.model_validate_json(data["attachments"])
            assert manifest.unavailable == ("2", "3", "5")
            assert set(manifest.paths) == {"1", "4"}
            paths = [Path(path) for path in manifest.paths.values()]
            assert set(paths[0].parent.iterdir()) == set(paths)
            assert manifest.names["1"] == "../../sample.pdf"
            for path in paths:
                assert path.read_bytes() == b"pdf"
                assert path.stat().st_mode & 0o777 == 0o400
            while engine.active:
                assert await engine.step(5)
            assert not any(path.exists() for path in paths)
            hub.effects.serving = False
            while hub.deliver(receiver):
                continue
            bodies = [receipt.post.body for receipt in receiver.history()]
            assert len(bodies) == 2
            assert any("2, 3, 5" in body for body in bodies)
            assert "private-test-result" in bodies


@pytest.mark.anyio
@pytest.mark.parametrize("anyio_backend", ["asyncio"])
async def test_only_original_media_from_the_discord_cdn(tmp_path: Path) -> None:
    original = row(ROOT, REF)
    original.update(guild_id=GUILD, attachments=[media(1, 3)])
    values = (True, False)
    cases = list(product(values, values, values))
    for case in [*cases, *reversed(cases)]:
        await check_source(tmp_path, original, case)


async def check_source(
    tmp_path: Path, original: dict[str, JsonValue], case: tuple[bool, bool, bool]
) -> None:
    same_author, same_message, same_cdn = case
    letter = ACCESS.accept(Message.model_validate_json(json.dumps(original)))
    assert letter
    with ledger(tmp_path / "matrix") as hub, ExitStack() as resources:
        item = media(1, 3)
        if not same_cdn:
            item["url"] = "https://example.invalid/attachments/x"
        reply = original.copy()
        reply["attachments"] = [item]
        if not same_author:
            reply["author"] = {"id": "1"}
        if not same_message:
            reply["id"] = "2"
        hits: list[str] = []

        def respond(request: httpx2.Request) -> httpx2.Response:
            if request.url.path.endswith(f"/messages/{REF}"):
                return httpx2.Response(200, json=reply)
            hits.append(request.url.path)
            return httpx2.Response(302, headers={"location": "https://other.invalid/"})

        async with httpx2.AsyncClient(
            base_url="https://example.invalid", transport=httpx2.MockTransport(respond)
        ) as client:
            _ = hub.receive(letter, initial=POLICY)
            job = next(hub.running(), None) or hub.claim()
            assert job
            hub.effects.serving = True
            results: list[Files] = []
            _ = hub.effects.submit("files", lambda: results.append(fetch(client, job, resources)))
            with anyio.fail_after(3):
                while hub.effects.active("files"):
                    await checkpoint()
                    hub.effects.collect()
            assert len(hits) == int(same_author and same_message and same_cdn)
            assert results[0].unavailable == ("1",)
