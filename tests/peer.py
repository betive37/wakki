"""A local Discord HTTP peer. The history contains every write, including duplicates."""

from collections import deque
from time import monotonic
from typing import Final

import httpx2
from pydantic import JsonValue, TypeAdapter

from .traffic import FIRST, GUILD, OWNER, ROOMS

BOT: Final = "333"
ROOT: Final = ROOMS[0]
THREAD: Final = "1234"
REF: Final = str(FIRST)
_LIMIT: Final = 2000
_PAYLOAD: Final = TypeAdapter(dict[str, JsonValue])


def row(room: str, uid: str, body: str = "hi") -> dict[str, JsonValue]:
    return {"id": uid, "type": 0, "author": {"id": OWNER}, "channel_id": room, "content": body}


class Network:
    def __init__(self) -> None:
        self.messages: dict[str, list[dict[str, JsonValue]]] = {ROOT: [row(ROOT, REF)]}
        self.sent: list[dict[str, JsonValue]] = []
        self.requests: list[httpx2.Request] = []
        self.archived: bool = True
        self.locked: bool = False
        self.lose: bool = False
        self.fail: int = 0
        self.history_status: int = 200
        self.refresh_status: int = 200
        self.reset_nonce: bool = False
        # Small pages exercise pagination. A served peer uses the wire size and a read limit.
        self.page: int = 2
        self.window: tuple[int, float] | None = None
        self._reads: dict[str, deque[float]] = {}
        # One-shot replies, consumed before the normal one: "GET channels/1" -> (status, body).
        self.faults: dict[str, list[tuple[int, str]]] = {}

    def channel(self, room: str) -> dict[str, JsonValue]:
        data: dict[str, JsonValue] = {"id": room, "guild_id": GUILD}
        if held := self.messages.get(room):
            data["last_message_id"] = str(max(int(str(m["id"])) for m in held))
        if room == THREAD:
            data.update(
                parent_id=ROOT,
                thread_metadata={
                    "archived": self.archived,
                    "locked": self.locked,
                    "archive_timestamp": "2026-01-01T00:00:00Z",
                },
            )
        return data

    def client(self) -> httpx2.Client:
        return httpx2.Client(
            base_url="https://example.invalid/api/v10/",
            transport=httpx2.MockTransport(self.request),
        )

    def request(self, request: httpx2.Request) -> httpx2.Response:
        self.requests.append(request)
        path = request.url.path.removeprefix("/api/v10/")
        if faults := self.faults.get(f"{request.method} {path}"):
            status, body = faults.pop(0)
            return httpx2.Response(status, text=body)
        if path.startswith("interactions/"):
            return httpx2.Response(204)
        return self._route(request, path)

    def _route(self, request: httpx2.Request, path: str) -> httpx2.Response:
        if path.startswith("guilds/") or "/archived/" in path:
            include = path.endswith("archived/public") and THREAD in self.messages
            return httpx2.Response(
                200, json={"threads": [self.channel(THREAD)] if include else [], "has_more": False}
            )
        _, room, *tail = path.split("/")
        if room not in self.messages:
            return httpx2.Response(404)
        if (request.method == "POST" and tail == ["typing"]) or (
            request.method == "PUT" and "reactions" in tail and tail[-1] == "@me"
        ):
            return httpx2.Response(204)
        if not tail:
            if request.method == "PATCH":
                self.archived = False
            return httpx2.Response(200, json=self.channel(room))
        if request.method == "GET":
            return self.read(request, room, tail)
        return self.write(request, room)

    def read(self, request: httpx2.Request, room: str, tail: list[str]) -> httpx2.Response:
        if len(tail) == 2:
            if self.refresh_status != 200:
                return httpx2.Response(self.refresh_status, json={"retry_after": 2.0})
            for item in self.messages[room]:
                if str(item["id"]) == tail[1]:
                    return httpx2.Response(200, json=item)
            return httpx2.Response(404)
        if self.history_status != 200:
            return httpx2.Response(self.history_status, json={"retry_after": 2.0})
        if (wait := self._limited(room)) > 0:
            return httpx2.Response(429, json={"retry_after": wait, "global": False})
        params = request.url.params
        before = int(params["before"]) if "before" in params else 10**20
        limit = int(params["limit"]) if "limit" in params else 50
        rows = [x.copy() for x in self.messages[room] if int(str(x["id"])) < before]
        if self.reset_nonce:
            for record in rows:
                _ = record.pop("nonce", None)
        return httpx2.Response(200, json=rows[: min(self.page, limit)])

    def _limited(self, room: str) -> float:
        if self.window is None:
            return 0
        count, seconds = self.window
        now, reads = monotonic(), self._reads.setdefault(room, deque())
        while reads and reads[0] <= now - seconds:
            _ = reads.popleft()
        if len(reads) >= count:
            return reads[0] + seconds - now
        reads.append(now)
        return 0

    @staticmethod
    def _stored(payload: dict[str, JsonValue], *, files: bool) -> dict[str, JsonValue] | None:
        """The server trims a message and refuses an empty or oversized one."""
        content = str(payload.get("content", "")).strip()
        if (not content and not files) or len(content) > _LIMIT:
            return None
        return {**payload, "content": content}

    def write(self, request: httpx2.Request, room: str) -> httpx2.Response:
        if self.fail:
            return httpx2.Response(self.fail, json={"retry_after": 2.0})
        if request.method == "PATCH":
            item = next(
                (m for m in self.messages[room] if m["id"] == request.url.path.rsplit("/", 1)[-1]),
                None,
            )
            if item is None:
                return httpx2.Response(404)
            payload = _PAYLOAD.validate_json(request.content)
            edited = (
                payload if payload.keys() == {"components"} else self._stored(payload, files=False)
            )
            if edited is None:
                return httpx2.Response(400, json={"code": 50006, "message": "invalid"})
            item.update(edited)
            return httpx2.Response(200, json=item)
        raw = request.content
        files = "multipart" in request.headers.get("content-type", "")
        if files:
            raw = raw.split(b'name="payload_json"')[1].split(b"\r\n\r\n")[1].split(b"\r\n")[0]
        payload = self._stored(_PAYLOAD.validate_json(raw), files=files)
        if payload is None:
            return httpx2.Response(400, json={"code": 50006, "message": "invalid"})
        self.sent.append(payload)
        # A reply must be newer than the original even in long conversations.
        newest = max((int(str(m["id"])) for m in self.messages[room]), default=FIRST)
        message: dict[str, JsonValue] = {
            **payload,
            "id": str(max(newest + 1, FIRST + 1000 + len(self.sent))),
            "author": {"id": BOT, "bot": True},
            "channel_id": room,
        }
        if request.method == "POST":
            self.messages[room].insert(0, message)
        if self.lose:
            reason = "lost"
            raise httpx2.ReadTimeout(reason)
        return httpx2.Response(200, json=message)
