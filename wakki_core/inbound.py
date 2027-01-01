"""Fetch only the attachments recorded on this owner message, never quoted media."""

import json
import re
from contextlib import ExitStack
from functools import partial
from http import HTTPStatus
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Final

import anyio
import httpx2
from pydantic import Field, ValidationError

from .discord import Message, Snowflake
from .domain import Job, Letter, Value
from .effects import outside
from .reporting import Progress
from .store import Store

_COUNT: Final = 4
_LIMIT: Final = 8 * 1024 * 1024
_TOTAL: Final = 2 * _LIMIT


class _Media(Value, extra="ignore"):
    id: Snowflake
    filename: str
    size: int = Field(ge=0)
    url: str


class _Original(Value, extra="ignore"):
    attachments: tuple[_Media, ...]


class _Limit(Value, extra="ignore"):
    retry_after: float = Field(ge=0, allow_inf_nan=False)


class DeletedError(Exception):
    """The exact message lookup, not an attachment fetch, returned 404."""


class Files(Value):
    """A manifest scoped to the current runner's lifetime."""

    paths: dict[str, str]
    names: dict[str, str]
    unavailable: tuple[str, ...]


async def _copy(client: httpx2.AsyncClient, item: _Media, path: Path) -> bool:
    # send() takes a standalone request, without the Discord API client's bot headers.
    request = httpx2.Request("GET", item.url, headers={"Accept-Encoding": "identity"})
    response = await client.send(request, stream=True, follow_redirects=False, auth=None)
    try:
        if response.status_code != HTTPStatus.OK:
            return False
        remaining = item.size
        async with await anyio.open_file(path, "xb") as output:
            async for chunk in response.aiter_raw():
                remaining -= len(chunk)
                if remaining < 0:
                    return False
                _ = await output.write(chunk)
        await anyio.Path(path).chmod(0o400)
    finally:
        await response.aclose()
    return remaining == 0


async def _download(client: httpx2.AsyncClient, letter: Letter, root: Path) -> Files:
    source = letter.source
    url = f"channels/{source.room}/messages/{source.message}"
    reply = await client.get(url)
    if reply.status_code == HTTPStatus.TOO_MANY_REQUESTS:
        await anyio.sleep(_Limit.model_validate_json(reply.content).retry_after)
        reply = await client.get(url)
    if reply.status_code == HTTPStatus.NOT_FOUND:
        raise DeletedError
    _ = reply.raise_for_status()
    original = Message.model_validate_json(reply.content)
    if (
        original.id != source.message
        or original.channel_id != source.room
        or original.guild_id not in (None, source.space)
        or original.author.id != letter.author
        or original.author.bot
        or original.webhook_id is not None
    ):
        return Files(paths={}, names={}, unavailable=letter.attachments)
    files = {f.id: f for f in _Original.model_validate_json(reply.content).attachments}
    paths: dict[str, str] = {}
    names: dict[str, str] = {}
    budget = _TOTAL
    for number in letter.attachments[:_COUNT]:
        item = files.get(number)
        prefix = f"https://cdn.discordapp.com/attachments/{source.room}/{number}/"
        if not item or not item.url.startswith(prefix) or item.size > min(budget, _LIMIT):
            continue
        names[number] = item.filename
        budget -= item.size
        suffix = Path(item.filename).suffix
        path = root / (item.id + (suffix if re.fullmatch(r"\.[a-zA-Z0-9]{1,12}", suffix) else ""))
        try:
            if await _copy(client, item, path):
                paths[number] = str(path)
        except (httpx2.HTTPError, httpx2.InvalidURL, OSError):
            continue
        finally:
            if number not in paths:
                await anyio.Path(path).unlink(missing_ok=True)
    missing = tuple(key for key in letter.attachments if key not in paths)
    return Files(paths=paths, names=names, unavailable=missing)


def fetch(client: httpx2.AsyncClient, job: Job, resources: ExitStack) -> Files:
    """Keep signed URLs out of the ledger and renew them on each continuation."""
    try:
        directory = resources.enter_context(TemporaryDirectory(prefix="wakki-"))
        return outside(partial(_download, client, job.letter, Path(directory)), limit=15)
    except (httpx2.HTTPError, OSError, ValidationError):
        return Files(paths={}, names={}, unavailable=job.letter.attachments)


def notify(hub: Store, job: Job, manifest: Files) -> None:
    """Disclose a partial read once even if a quota change replaces the call."""
    if not manifest.unavailable:
        return
    event = f"files:{job.identity.request}"
    missing = ", ".join(
        str(i) for i, key in enumerate(job.letter.attachments, 1) if key in manifest.unavailable
    )
    item = Progress(
        call=job.identity.call,
        event=event,
        content=(
            f"I couldn't download attachment numbers {missing}. Please resend missing files "
            "in groups of up to 4, at most 8 MiB each and 16 MiB total."
        ),
    )
    _ = hub.apply_once(event, event, lambda _: json.dumps(hub.progress(item, handler="work")))
