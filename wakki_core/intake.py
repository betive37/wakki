"""Reconcile Discord's live stream with durable per-room history checkpoints."""

from collections.abc import Callable, Iterator
from dataclasses import dataclass, field
from functools import partial
from http import HTTPStatus
from time import time
from typing import ClassVar, Final

from pydantic import BaseModel, ConfigDict, Field, ValidationError

from .discord import Message, Snowflake
from .domain import Address, ReadDeferredError
from .inspection import Inspector
from .state import Room, Scan
from .store import Store
from .transport import Channel, Channels, DiscordError, Sender, Walk

_COMPONENT: Final = 3
_BUTTON: Final = 2
_DENIED: Final = (HTTPStatus.UNAUTHORIZED, HTTPStatus.FORBIDDEN, HTTPStatus.NOT_FOUND)
_DENIED_WAIT: Final = 300
_PERMISSIONS: Final = {
    "CHANNEL_CREATE",
    "CHANNEL_UPDATE",
    "GUILD_ROLE_UPDATE",
    "GUILD_ROLE_DELETE",
    "GUILD_MEMBER_UPDATE",
}


class _Wire(BaseModel):
    model_config: ClassVar[ConfigDict] = ConfigDict(strict=True, frozen=True)


class _Threads(_Wire):
    threads: tuple[Channel, ...]
    has_more: bool = False


class _Target(_Wire):
    guild_id: Snowflake | None = None
    channel_id: Snowflake
    id: Snowflake


class _Access(_Wire):
    guild_id: Snowflake | None = None
    id: Snowflake | None = None


class _Bulk(_Wire):
    guild_id: Snowflake
    channel_id: Snowflake
    ids: tuple[Snowflake, ...]


class _Actor(_Wire):
    id: Snowflake


class _Member(_Wire):
    user: _Actor


class _Action(_Wire):
    custom_id: str
    component_type: int


class _Posted(_Actor):
    author: _Actor


class _Click(_Target):
    type: int
    member: _Member
    data: _Action
    message: _Posted
    token: str = Field(repr=False)


@dataclass(slots=True)
class _Progress:
    """Resume rate-limited reads; only a completed scan advances the durable cursor."""

    walk: Walk
    channel: Channel | None = None
    history_done: bool = False
    refreshed: set[str] = field(default_factory=set)

    def reopen(self) -> None:
        """New activity needs another look at the top, not at the pages already read."""
        self.channel = None
        self.history_done = False
        self.walk.fresh = False


class Intake:
    """Route only exact addresses. No assignment during an unconfirmed history gap."""

    def __init__(
        self,
        hub: Store,
        api: Channels,
        *,
        after: str,
        before_post: Callable[[], None] | None = None,
    ) -> None:
        """Require an explicit starting message boundary, not a startup timestamp."""
        self.hub: Final = hub
        self.api: Final = api
        self._epoch: int = 0
        self._revision: Final = dict[Address, int]()
        self._hint: Final = dict[str, Channel]()
        self._after: Final = after
        self._parents: Final[dict[str, str]] = {}
        self._outside: Final[set[str]] = set()
        self._reading: Final[dict[str, _Progress]] = {}
        self._archives_before: Final[dict[tuple[str, bool], str]] = {}
        self._sender: Final = Sender(
            self.api,
            self.hub.known,
            before_post=before_post,
            eligible=hub.sendable,
            openable=hub.publishable,
        )
        self._offline: bool = False
        self._denied: Final = dict[str, tuple[float, int]]()

    def _room(self, room: str) -> Room:
        return Room("discord", self.api.access.guild, room)

    def _source(self, room: str, message: str) -> Address:
        return Address(service="discord", space=self.api.access.guild, room=room, message=message)

    def _channel(self, room: str) -> Channel:
        channel = Channel.model_validate_json(self.api.get(f"channels/{room}"))
        if channel.guild_id != self.api.access.guild or channel.id != room:
            raise DiscordError(0)
        return channel

    def _learn(self, channel: Channel) -> bool:
        parent = channel.parent_id
        if (
            channel.guild_id != self.api.access.guild
            or channel.thread_metadata is None
            or parent is None
            or parent not in self.api.access.rooms
        ):
            return False
        if channel.id not in self._parents:
            self.hub.learn_parent(channel.id, parent)
        self._parents[channel.id] = parent
        return True

    def _archives(self, room: str, *, joined: bool) -> Iterator[Channel]:
        suffix = "users/@me/threads/archived/private" if joined else "threads/archived/public"
        params: dict[str, str] = {"limit": "100"}
        scope = (room, joined)
        if scope in self._archives_before:
            params["before"] = self._archives_before[scope]
        while True:
            page = _Threads.model_validate_json(self.api.get(f"channels/{room}/{suffix}", **params))
            yield from page.threads
            if not page.has_more:
                _ = self._archives_before.pop(scope, None)
                return
            if not page.threads:
                raise DiscordError(0)
            last = page.threads[-1]
            meta = last.thread_metadata
            key = last.id if joined else meta.archive_timestamp if meta else None
            if key is None or key == params.get("before"):
                raise DiscordError(0)
            params["before"] = key
            self._archives_before[scope] = key

    def recover(self) -> None:
        """Discover active and archived threads, then advance complete rooms independently."""
        self.mark_gap()
        self._offline = False
        self.retry()

    def _schedule(self, room: str, channel: Channel | None = None) -> None:
        key = f"scan:{room}"
        if channel is not None:
            # A listing requested before a sync may arrive after it. Keep the newest message.
            progress = self._reading.get(room)
            known = self._hint.get(room) or (progress.channel if progress else None)
            if known and int(known.last_message_id or 0) > int(channel.last_message_id or 0):
                channel = known
            self._hint[room] = channel
            if progress:
                progress.reopen()
        if not self.hub.effects.active(key):
            _ = self.hub.effects.submit(key, partial(self.fill, room))

    def _sources(self) -> Iterator[tuple[str, Iterator[Channel]]]:
        yield "active", self._active()
        for parent in self.api.access.rooms:
            for joined in (False, True):
                yield f"{parent}:{int(joined)}", self._archives(parent, joined=joined)

    def _active(self) -> Iterator[Channel]:
        data = self.api.get(f"guilds/{self.api.access.guild}/threads/active")
        yield from _Threads.model_validate_json(data).threads

    def _discover(self, label: str, stream: Iterator[Channel]) -> None:
        epoch = self._epoch
        scan = self.hub.begin(Room("discord-index", self.api.access.guild, label), "0")
        if scan.retry > time():
            return
        try:
            for channel in stream:
                if epoch != self._epoch:
                    return
                if self._learn(channel):
                    self._schedule(channel.id, channel)
        except (ReadDeferredError, DiscordError, ValidationError) as exc:
            self._failed(scan, exc)
        else:
            if epoch == self._epoch:
                self.hub.finish(scan, "0")
                _ = self._denied.pop(label, None)

    def _failed(self, scan: Scan, error: Exception) -> None:
        if isinstance(error, ReadDeferredError):
            self.hub.defer(scan, max(error.seconds, 1))
        else:
            self.hub.defer(scan, 2)
            if isinstance(error, DiscordError) and error.status in _DENIED:
                # Only access or reconnection can change this answer. Repeating it at
                # full speed starves other rooms and spends Discord's invalid-request budget.
                room = scan.room.room
                _, count = self._denied.get(room, (0.0, 0))
                self._denied[room] = (time() + min(_DENIED_WAIT, 2 << count), count + 1)

    def _refused(self, room: str) -> bool:
        return self._denied.get(room, (0.0, 0))[0] > time()

    def retry(self) -> None:
        """Called by the owner scheduler, independently of new messages."""
        if self._offline:
            self.hub.warn_due()
            return
        self.hub.retry_folders()
        pending = self.hub.waiting("discord-index", self.api.access.guild)
        rooms = self.hub.waiting("discord", self.api.access.guild)
        for label, stream in self._sources():
            if label in pending and not self._refused(label):
                _ = self.hub.effects.submit(
                    f"index:{label}", partial(self._discover, label, stream)
                )
        for room in sorted(rooms, key=lambda r: r not in self.api.access.rooms):
            if not self._refused(room):
                self._schedule(room)

    def pump(self, inspector: Inspector | None = None) -> None:
        """One writer turn: try pending parts, then reconcile a lost response automatically."""
        self.hub.warn_due()
        if not self._offline:
            _ = self.hub.deliver(self._sender, inspector)
            for room, message, code, label in self.hub.unpainted():
                _ = self.hub.effects.submit(
                    f"choice:{code}", partial(self._paint, room, message, code, label)
                )
        else:
            self.hub.collect(inspector)

    def fill(self, room: str) -> bool:
        """The original stream cannot acknowledge a history read on its own."""
        epoch = self._epoch
        scan = self.hub.begin(self._room(room), self._after)
        if scan.retry > time():
            return False
        progress = self._reading.setdefault(room, _Progress(Walk(int(scan.cursor))))
        try:
            while True:
                if not progress.history_done:
                    # A sync during this read clears the mark and asks for another pass.
                    progress.history_done = True
                    if not self._history(scan, progress):
                        return False
                    continue
                if self._recheck(scan, progress, epoch):
                    break
                if epoch != self._epoch:
                    return False
        except (ReadDeferredError, DiscordError, ValidationError) as exc:
            # A failed listing does not identify a deleted original or thread.
            # Only a deletion event or an exact message lookup can fence that ID.
            self._failed(scan, exc)
            return False
        if epoch != self._epoch or room in self._outside:
            return False
        self.hub.finish(scan, str(max(int(scan.cursor), progress.walk.newest)))
        _ = self._reading.pop(room, None)
        _ = self._denied.pop(room, None)
        return True

    def _recheck(self, scan: Scan, progress: _Progress, epoch: int) -> bool:
        due = [
            letter.source
            for letter in self.hub.unfinished(scan.room)
            if letter.source.message not in progress.refreshed
        ]
        for source in due:
            if epoch != self._epoch:
                break
            if self._refresh(source, epoch):
                progress.refreshed.add(source.message)
            self.hub.warn_due()
        return not due

    def _history(self, scan: Scan, progress: _Progress) -> bool:
        epoch = self._epoch
        done = False
        room = scan.room.room
        try:
            channel = self._hint.pop(room, None) or progress.channel
            if channel is None:
                channel = self._channel(room)
                if epoch != self._epoch or room in self._outside:
                    # Its last message predates the gap, so it cannot prove coverage.
                    return False
            progress.channel = channel
            if room not in self.api.access.rooms and not self._learn(channel):
                self.hub.exclude(scan.room)
                self._outside.add(room)
                _ = self._reading.pop(room, None)
                return False
            last = int(channel.last_message_id or 0)
            for raw in self.hub.staged(scan):
                item = Message.model_validate_json(raw)
                self._save(item, room, live=True)
                last = max(last, int(item.id))
            known = last and (
                self.hub.covered(scan.room, str(last)) or last <= progress.walk.newest
            )
            if not known or progress.walk.before is not None or not progress.walk.fresh:
                self._backfill(scan, progress, channel)
            done = epoch == self._epoch
        finally:
            if not done:
                progress.history_done = False
        return done

    def _backfill(self, scan: Scan, progress: _Progress, channel: Channel) -> None:
        room = scan.room.room
        for page in self.api.history(room, progress.walk):
            for message in page:
                if int(message.id) > int(scan.cursor):
                    self._save(message, room)
            self.hub.warn_due()
        if not progress.walk.newest and channel.last_message_id:
            try:
                _ = self.api.get(f"channels/{room}/messages/{channel.last_message_id}")
            except DiscordError as exc:
                if exc.status == HTTPStatus.NOT_FOUND:
                    return
                raise
            raise DiscordError(0)

    def _save(self, item: Message, room: str, *, live: bool = False) -> None:
        if item.channel_id != room or item.guild_id not in (None, self.api.access.guild):
            raise DiscordError(0)
        ref = item.message_reference
        if item.author.id == self.api.bot and item.nonce is not None:
            parent = ref.message_id if ref else None
            self.hub.echo(self._room(room), parent, str(item.nonce), item.id)
            return
        if int(item.id) <= int(self.hub.initial(self._room(room), self._after)):
            return
        full = item.model_copy(update={"guild_id": self.api.access.guild})
        letter = self.api.access.accept(full, parent=self._parents.get(room))
        if letter is not None:
            self.hub.accept_owner(letter, self._parents.get(room), reply=item.reply)
            if live:
                _ = self.hub.effects.submit(
                    f"seen:{item.id}", partial(self.api.signal, room, item.id)
                )

    def _refresh(self, key: Address, epoch: int) -> bool:
        """Report whether the read still describes the latest known revision."""
        revision = self._revision.get(key)

        def current() -> bool:
            return epoch == self._epoch and revision == self._revision.get(key)

        try:
            raw = self.api.get(f"channels/{key.room}/messages/{key.message}")
        except DiscordError as exc:
            if exc.status != HTTPStatus.NOT_FOUND:
                raise
            if current():
                self.hub.stop(key)
            return current()
        if not current():
            return False
        item = Message.model_validate_json(raw)
        if (
            item.id != key.message
            or item.channel_id != key.room
            or item.guild_id not in (None, key.space)
        ):
            raise DiscordError(0)
        full = item.model_copy(update={"guild_id": key.space})
        letter = self.api.access.accept(full, parent=self._parents.get(key.room))
        initial = self.hub.initial(self._room(key.room), self._after)
        if letter is not None and int(item.id) > int(initial):
            self.hub.accept_owner(letter, self._parents.get(key.room), edit=True, reply=item.reply)
        return True

    def _paint(self, room: str, message: str, code: str, label: str | None) -> None:
        retry = self.api.show_choice(room, message, code, label)
        self.hub.painted(code, retry=retry)

    def _click(self, raw: str) -> None:
        interaction = _Click.model_validate_json(raw)
        if (
            interaction.guild_id != self.api.access.guild
            or interaction.member.user.id != self.api.access.owner
            or interaction.message.author.id != self.api.bot
            or interaction.type != _COMPONENT
            or interaction.data.component_type != _BUTTON
        ):
            return
        # The ledger knows its own buttons even while the room itself cannot be read.
        if interaction.channel_id in self._outside:
            return
        key = self._source(interaction.channel_id, interaction.message.id)
        _ = self.hub.press(key, interaction.data.custom_id, interaction.id)
        try:
            self.api.acknowledge(interaction.id, interaction.token)
        except DiscordError:
            # The click is already durable. Losing its UI acknowledgement cannot undo it.
            return

    def _delete(self, guild: str | None, room: str, messages: tuple[str, ...]) -> None:
        if guild != self.api.access.guild or room in self._outside:
            return
        for message in messages:
            self.hub.stop(self._source(room, message))

    def _change(self, kind: str, raw: str) -> None:
        if kind == "MESSAGE_DELETE_BULK":
            bulk = _Bulk.model_validate_json(raw)
            self._delete(bulk.guild_id, bulk.channel_id, bulk.ids)
            return
        event = _Target.model_validate_json(raw)
        if kind == "MESSAGE_DELETE":
            self._delete(event.guild_id, event.channel_id, (event.id,))
        elif event.guild_id == self.api.access.guild and event.channel_id not in self._outside:
            key = self._source(event.channel_id, event.id)
            # A room with a pending refresh cannot dispatch its old snapshot.
            if not self.hub.pending_edit(key):
                return
            _ = self.hub.begin(self._room(key.room), self._after)
            self._revision[key] = self._revision.get(key, 0) + 1
            if progress := self._reading.get(key.room):
                progress.refreshed.discard(key.message)
            if not self._offline and not self.hub.effects.active(f"scan:{key.room}"):
                self._schedule(key.room)

    def _threads(self, kind: str, raw: str) -> None:
        entries = (
            _Threads.model_validate_json(raw).threads
            if kind == "THREAD_LIST_SYNC"
            else (Channel.model_validate_json(raw),)
        )
        for channel in entries:
            if kind == "THREAD_DELETE" and channel.guild_id == self.api.access.guild:
                if channel.id in self.hub.rooms("discord", channel.guild_id):
                    self.hub.remove_room(self._room(channel.id))
                    _ = self._parents.pop(channel.id, None)
                    self._outside.add(channel.id)
            elif self._learn(channel):
                _ = self._denied.pop(channel.id, None)
                if not self._offline:
                    self._schedule(channel.id, channel)

    def _created(self, raw: str) -> None:
        item = Message.model_validate_json(raw)
        room = item.channel_id
        if item.guild_id != self.api.access.guild or room in self._outside:
            return
        _ = self._denied.pop(room, None)
        known = room in self.api.access.rooms or room in self._parents
        if item.author.id == self.api.access.owner and (
            not known or not self.hub.verified(self._room(room))
        ):
            self.hub.stage(self._room(room), self._after, item.id, item.model_dump_json())
            if progress := self._reading.get(room):
                if known and not self._offline:
                    # Keep the same gap and cursor. A live original in a verified
                    # channel needs a recheck, not another history walk.
                    self._save(item, room, live=True)
                else:
                    progress.reopen()
            if not self._offline:
                self._schedule(room)
        elif known or item.author.id == self.api.bot:
            self._save(item, room, live=True)

    def mark_gap(self) -> None:
        """An invalid dispatch means unproven coverage, not a reason to terminate the service."""
        self._epoch += 1
        self._revision.clear()
        self._hint.clear()
        self._denied.clear()
        for progress in self._reading.values():
            progress.reopen()
            progress.refreshed.clear()
        self._archives_before.clear()
        for label, _ in self._sources():
            _ = self.hub.begin(Room("discord-index", self.api.access.guild, label), "0")
        for room in self.hub.rooms("discord", self.api.access.guild) | self.api.access.rooms:
            _ = self.hub.begin(self._room(room), self._after)
        self.hub.warn_due()

    def event(self, kind: str, raw: str) -> None:
        """Handle one decoded dispatch on the ledger owner thread."""
        if kind in {"READY", "RESUMED"}:
            self.recover()
        elif kind == "DISCONNECTED":
            self._offline = True
            self.mark_gap()
        elif kind == "MESSAGE_CREATE":
            self._created(raw)
        elif kind in {"MESSAGE_DELETE", "MESSAGE_UPDATE", "MESSAGE_DELETE_BULK"}:
            self._change(kind, raw)
        elif kind in {"THREAD_CREATE", "THREAD_UPDATE", "THREAD_LIST_SYNC", "THREAD_DELETE"}:
            self._threads(kind, raw)
        elif kind in _PERMISSIONS:
            change = _Access.model_validate_json(raw)
            if change.guild_id == self.api.access.guild and (
                change.id is None or change.id in self.api.access.rooms
            ):
                # A permission replay invalidates coverage but cannot establish a connection.
                self.mark_gap()
                self.retry()
        elif kind == "INTERACTION_CREATE":
            try:
                self._click(raw)
            except ValidationError:
                # Slash commands and other components have different wire shapes.
                return
