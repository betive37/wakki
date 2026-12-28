"""SDK socket adapter; network and disk work stay outside the heartbeat loop."""

import asyncio
import json
from collections.abc import Callable
from time import monotonic
from types import SimpleNamespace
from typing import ClassVar, Final

import aiohttp
import discord
from pydantic import BaseModel, ConfigDict, JsonValue, ValidationError

_INTERVAL: Final = 1


class Dispatch(BaseModel):
    """A decompressed gateway envelope. Sequence is not a message key."""

    model_config: ClassVar[ConfigDict] = ConfigDict(strict=True, frozen=True)
    op: int
    t: str | None = None
    d: JsonValue = None

    def deliver(self, consume: Callable[[str, str], None]) -> None:
        """Forward dispatches only, leaving heartbeat and reconnects to the SDK."""
        if self.op == 0 and self.t:
            consume(self.t, json.dumps(self.d, ensure_ascii=False))


class Gateway(discord.Client):
    """Accept only SDK callbacks; the operator owns connection start and stop."""

    def __init__(self, enqueue: Callable[[Dispatch], None]) -> None:
        """Use the guild message and content intents without caching messages."""
        intents = discord.Intents(guilds=True, guild_messages=True, message_content=True)
        trace = aiohttp.TraceConfig()
        trace.on_request_start.append(self._upgrade)
        super().__init__(
            intents=intents, enable_debug_events=True, max_messages=None, http_trace=trace
        )
        # We own raw dispatches. A second, cache-oriented SDK parser assumes full
        # message objects even for partial updates and can terminate the socket.
        for event in tuple(self._connection.parsers):
            if event not in {"READY", "RESUMED"}:
                del self._connection.parsers[event]
        self._enqueue: Final = enqueue
        self._opening: bool = False
        self._next: float = 0

    async def _upgrade(
        self,
        _session: aiohttp.ClientSession,
        _ctx: SimpleNamespace,
        request: aiohttp.TraceRequestStartParams,
    ) -> None:
        # The SDK retries a pre-HELLO close internally even with reconnect=False.
        # Return control to the outer backoff without closing a client under a live callback.
        if request.headers.get("Upgrade") == "websocket":
            if self._opening:
                raise ConnectionError
            self._opening = True
            # A server that asks for a reconnect after every RESUMED must not cause a spin.
            await asyncio.sleep(self._next - monotonic())
            self._next = monotonic() + _INTERVAL

    async def on_socket_raw_receive(self, payload: str | bytes) -> None:
        """Handoff in socket order without blocking heartbeats on history I/O."""
        try:
            item = Dispatch.model_validate_json(payload)
        except ValidationError:
            self._enqueue(Dispatch(op=0, t="INVALID"))
            return
        if item.op == 0:
            if item.t in ("READY", "RESUMED"):
                self._opening = False
            self._enqueue(item)

    async def on_disconnect(self) -> None:
        """Fence known sessions before the SDK replays live events during resume."""
        self._enqueue(Dispatch(op=0, t="DISCONNECTED"))
