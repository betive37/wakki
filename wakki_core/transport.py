"""Discord HTTP operations with explicit evidence for receipt recovery."""

import json
import re
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from functools import partial
from http import HTTPStatus
from typing import ClassVar, Final, Literal

import httpx2
from pydantic import BaseModel, ConfigDict, Field, TypeAdapter, ValidationError

from .discord import Access, Message, Snowflake
from .domain import DeferredError, Post, ReadDeferredError, Receipt, RefusedError, options
from .effects import outside

_LIMIT: Final = 2000
_MENTION: Final = re.compile(r"<@!?[0-9]+>")
_MESSAGES: Final = TypeAdapter(list[Message])


def fragments(text: str) -> tuple[str, ...]:
    """Count UTF-16 units conservatively and never break a user mention."""
    pieces: list[str] = []
    start = used = i = 0
    while i < len(text):
        mention = _MENTION.match(text, i)
        end = mention.end() if mention and len(mention[0]) <= _LIMIT else i + 1
        units = len(text[i:end].encode("utf-16-le")) // 2
        if used + units > _LIMIT:
            pieces.append(text[start:i])
            start = i
            used = 0
        used += units
        i = end
    if start < i:
        pieces.append(text[start:])
    # The server trims every message, so a blank fragment would be refused.
    return tuple(piece for piece in pieces if piece.strip())


def _mentions(owner: str, text: str) -> dict[str, list[str] | bool]:
    tagged = f"<@{owner}>" in text or f"<@!{owner}>" in text
    return {"parse": [], "roles": [], "users": [owner] if tagged else [], "replied_user": False}


class DiscordError(RuntimeError):
    """An unsuccessful REST operation without carrying a request URL or credentials."""

    def __init__(self, status: int) -> None:
        """Keep only the numeric status."""
        super().__init__(status)
        self.status: Final = status


class _Payload(BaseModel):
    model_config: ClassVar[ConfigDict] = ConfigDict(strict=True, frozen=True)


class _Retry(_Payload):
    retry_after: float = Field(ge=0, allow_inf_nan=False)


class ThreadInfo(_Payload):
    """Discord's archive cursor is supplied by the channel, not the local clock."""

    archived: bool
    locked: bool = False
    archive_timestamp: str | None = None


class Channel(_Payload):
    """Only channels in scope and their direct threads can be used."""

    id: Snowflake
    guild_id: Snowflake
    parent_id: Snowflake | None = None
    last_message_id: Snowflake | None = None
    thread_metadata: ThreadInfo | None = None


@dataclass(slots=True)
class Walk:
    """Coverage of one room between its newest message and a known older ID."""

    floor: int
    before: int | None = None
    newest: int = 0
    fresh: bool = True


@dataclass(slots=True)
class _Search:
    walk: Walk
    anchored: bool = False
    ambiguous: bool = False


class Channels:
    """Use only an operator-supplied authenticated client with the Discord API base."""

    def __init__(
        self,
        client: httpx2.Client | httpx2.AsyncClient,
        access: Access,
        bot: Snowflake,
    ) -> None:
        """Bind a server and author to a transport for its entire lifetime."""
        self.client: Final = client
        self.access: Final = access
        self.bot: Final = bot

    def request(
        self,
        method: str,
        path: str,
        *,
        before: Callable[[], None] | None = None,
        issue_record: Callable[[], None] | None = None,
        limit: float = 5,
        **options: object,
    ) -> httpx2.Response:
        """The writer authorizes the request; workers never read the ledger."""
        if isinstance(self.client, httpx2.Client):
            if before:
                before()
            if issue_record:
                issue_record()
            return partial(self.client.request, method, path, **options)()
        try:
            call = partial(self.client.request, method, path, timeout=limit, **options)
            return outside(call, before, limit, issue_record=issue_record)
        except TimeoutError as exc:
            reason = "HTTP deadline"
            raise httpx2.ReadTimeout(reason) from exc

    def signal(self, room: str, message: str | None = None) -> None:
        """Best effort only: no public send or retry on a failed indicator."""
        try:
            if message:
                path = f"channels/{room}/messages/{message}/reactions/%F0%9F%91%80/@me"
                _ = self.request("PUT", path, limit=2)
            else:
                _ = self.request("POST", f"channels/{room}/typing", limit=2)
        except httpx2.TransportError:
            return

    def get(self, path: str, **params: str) -> bytes:
        """Do not confuse a read failure with an empty history."""
        try:
            reply = self.request("GET", path, params=params)
        except httpx2.TransportError:
            raise DiscordError(0) from None
        if reply.status_code == HTTPStatus.TOO_MANY_REQUESTS:
            try:
                retry = _Retry.model_validate_json(reply.content)
            except ValidationError:
                raise DiscordError(reply.status_code) from None
            raise ReadDeferredError(retry.retry_after)
        if not reply.is_success:
            raise DiscordError(reply.status_code)
        return reply.content

    def history(self, room: str, walk: Walk) -> Iterator[list[Message]]:
        """Read pages newest first. An interruption keeps every page already consumed."""
        if walk.before is not None:
            walk.fresh = False
        while True:
            params = {"limit": "100"}
            top = walk.before is None
            if walk.before is not None:
                params["before"] = str(walk.before)
            page = _MESSAGES.validate_json(self.get(f"channels/{room}/messages", **params))
            numbers = [int(m.id) for m in page]
            if any(
                m.channel_id != room or m.guild_id not in (None, self.access.guild) for m in page
            ) or (numbers and walk.before is not None and min(numbers) >= walk.before):
                raise DiscordError(0)
            # A failed look at the top stays owed until it succeeds.
            walk.fresh |= top
            if page:
                yield sorted(page, key=lambda m: int(m.id), reverse=True)
                walk.newest = max(walk.newest, *numbers)
                walk.before = min(numbers)
            if page and walk.before is not None and walk.before > walk.floor:
                continue
            walk.before = None
            walk.floor = max(walk.floor, walk.newest)
            if walk.fresh:
                return
            # Something may have arrived above the first page during the interruption.

    def show_choice(self, room: str, message: str, code: str, label: str | None) -> bool:
        """Keep only the disabled selection, or remove the buttons on stop."""
        button = {"type": 2, "style": 3, "label": label, "custom_id": code, "disabled": True}
        try:
            result = self.request(
                "PATCH",
                f"channels/{room}/messages/{message}",
                json={"components": [{"type": 1, "components": [button]}] if label else []},
            )
        except httpx2.TransportError:
            return True
        return not result.is_success and result.status_code != HTTPStatus.NOT_FOUND

    def acknowledge(self, event: str, reply_key: str) -> None:
        """Acknowledge a button only after its durable decision transaction."""
        try:
            response = self.request(
                "POST", f"interactions/{event}/{reply_key}/callback", json={"type": 6}
            )
        except httpx2.TransportError:
            raise DiscordError(0) from None
        if not response.is_success:
            raise DiscordError(response.status_code)


class Sender:
    """Never resend based on text equality, apparent age or missing nonce alone."""

    def __init__(
        self,
        api: Channels,
        known: Callable[[Post], frozenset[str]],
        *,
        before_post: Callable[[], None] | None = None,
        eligible: Callable[[Post], bool] | None = None,
        openable: Callable[[Post], bool] | None = None,
    ) -> None:
        """Exclude only directly confirmed sibling posts from a history search."""
        self.api: Final = api
        self._known: Final = known
        self._eligible: Final = eligible
        self._openable: Final = openable
        self._searches: Final = dict[str, _Search]()
        self._before_post: Final = before_post

    def _matches(self, post: Post, item: Message) -> bool:
        return (
            item.author.id == self.api.bot
            and item.channel_id == post.source.room
            and item.guild_id in (None, post.source.space)
            and (item.message_reference.message_id if item.message_reference else None)
            == post.reply_to
        )

    def _unidentified(self, post: Post, item: Message) -> bool:
        return item.nonce is None and (
            not item.message_reference
            or not item.message_reference.message_id
            or self._matches(post, item)
        )

    def reconcile(self, post: Post) -> Receipt | Literal[False] | None:
        """A reply needs its original. A standalone post only needs the full ID range."""
        source = int(post.floor)
        search = self._searches.setdefault(post.part, _Search(Walk(source)))
        siblings = self._known(post)
        try:
            for page in self.api.history(post.source.room, search.walk):
                search.anchored |= any(int(m.id) == source for m in page)
                own = [
                    m
                    for m in page
                    if int(m.id) > source and m.author.id == self.api.bot and m.id not in siblings
                ]
                found = [m for m in own if m.nonce == post.nonce]
                if found:
                    del self._searches[post.part]
                    if not all(self._matches(post, m) for m in found):
                        return None
                    first, *rest = (m.id for m in found)
                    return Receipt(post=post, message=first, duplicates=tuple(rest))
                search.ambiguous |= any(self._unidentified(post, m) for m in own)
        except DiscordError as exc:
            if exc.status == HTTPStatus.NOT_FOUND:
                del self._searches[post.part]
                raise RefusedError(post.part) from exc
            return None
        except ValidationError:
            return None
        del self._searches[post.part]
        covered = post.reply_to is None or search.anchored
        return False if covered and not search.ambiguous else None

    @staticmethod
    def _check(reply: httpx2.Response) -> None:
        if reply.status_code == HTTPStatus.TOO_MANY_REQUESTS:
            try:
                retry = _Retry.model_validate_json(reply.content)
            except ValidationError:
                raise ConnectionError from None
            raise DeferredError(retry.retry_after, limited=True)
        if reply.status_code in (HTTPStatus.UNAUTHORIZED, HTTPStatus.FORBIDDEN):
            raise DeferredError(30)
        if reply.status_code == HTTPStatus.REQUEST_TIMEOUT:
            raise ConnectionError
        if reply.is_client_error:
            raise RefusedError(reply.status_code)
        if not reply.is_success:
            raise ConnectionError

    def _open(self, room: str, before: Callable[[], None] | None) -> None:
        path = f"channels/{room}"
        response = self.api.request("GET", path)
        self._check(response)
        channel = Channel.model_validate_json(response.content)
        if channel.id != room or channel.guild_id != self.api.access.guild:
            raise RefusedError(room)
        if (
            channel.id not in self.api.access.rooms
            and channel.parent_id not in self.api.access.rooms
        ):
            raise RefusedError(room)
        meta = channel.thread_metadata
        if meta and meta.locked:
            raise RefusedError(room)
        if meta and meta.archived:
            opened = self.api.request("PATCH", path, before=before, json={"archived": False})
            self._check(opened)
            updated = Channel.model_validate_json(opened.content)
            if (
                updated.id != channel.id
                or updated.guild_id != channel.guild_id
                or updated.parent_id != channel.parent_id
                or not updated.thread_metadata
                or updated.thread_metadata.locked
                or updated.thread_metadata.archived
            ):
                raise RefusedError(room)

    def _permit(self, post: Post) -> None:
        if self._openable is not None and not self._openable(post):
            raise DeferredError(1)
        if self._before_post:
            self._before_post()

    def _issue(self, post: Post) -> None:
        if self._eligible is not None and not self._eligible(post):
            raise DeferredError(1)

    def send(self, post: Post) -> Receipt:
        """Publish one part in its assigned room, replying only to genuine originals."""
        source = post.source
        if source.service != "discord" or source.space != self.api.access.guild:
            raise RefusedError(post.part)
        payload: dict[str, object] = {
            "content": post.body,
            "nonce": post.nonce,
            "enforce_nonce": True,
            "allowed_mentions": _mentions(self.api.access.owner, post.body),
            "components": _components(options(post.part, post.buttons)),
        }
        if post.reply_to is not None:
            payload["message_reference"] = {
                "message_id": post.reply_to,
                "fail_if_not_exists": True,
            }
        path = f"channels/{source.room}/messages"
        permit = partial(self._permit, post)
        try:
            self._open(source.room, permit)
        except (httpx2.TransportError, ValidationError, ConnectionError):
            # No message POST has been attempted in this call.
            raise DeferredError(5) from None
        issue = partial(self._issue, post)
        try:
            if post.files:
                files = {f"files[{i}]": (f.name, f.data) for i, f in enumerate(post.files)}
                reply = self.api.request(
                    "POST",
                    path,
                    before=permit,
                    issue_record=issue,
                    # A steady upload is not a stuck request. Allow 250 kB per second.
                    limit=min(60, 5 + sum(len(f.data) for f in post.files) / 250_000),
                    data={"payload_json": json.dumps(payload)},
                    files=files,
                )
            else:
                reply = self.api.request(
                    "POST", path, before=permit, issue_record=issue, json=payload
                )
            self._check(reply)
            item = Message.model_validate_json(reply.content)
        except (httpx2.TransportError, ValidationError):
            raise ConnectionError from None
        if not self._matches(post, item) or item.nonce not in (None, post.nonce):
            raise ConnectionError
        return Receipt(post=post, message=item.id)

    def current(self, room: Snowflake, message: Snowflake) -> str:
        """Reconcile only the exact message previously accepted for this bot."""
        response = self.api.request("GET", f"channels/{room}/messages/{message}")
        return self._saved(room, message, response)

    def _saved(self, room: Snowflake, message: Snowflake, response: httpx2.Response) -> str:
        self._check(response)
        item = Message.model_validate_json(response.content)
        if (
            item.id != message
            or item.author.id != self.api.bot
            or item.channel_id != room
            or item.guild_id not in (None, self.api.access.guild)
        ):
            raise RefusedError(message)
        return item.content

    def edit(
        self, room: Snowflake, message: Snowflake, content: str, before: Callable[[], None]
    ) -> str:
        """Recompute the allowlist on edits, including removal of the owner's mention."""
        self._open(room, self._before_post)
        reply = self.api.request(
            "PATCH",
            f"channels/{room}/messages/{message}",
            before=before,
            json={
                "content": content,
                "allowed_mentions": _mentions(self.api.access.owner, content),
            },
        )
        return self._saved(room, message, reply)


def _components(
    choices: tuple[tuple[str, str], ...],
) -> list[dict[str, int | list[dict[str, str | int]]]]:
    if not choices:
        return []
    buttons = [
        {"type": 2, "style": 1, "label": label, "custom_id": code} for code, label in choices
    ]
    return [{"type": 1, "components": buttons}]
