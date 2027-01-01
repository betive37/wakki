"""The only operations offered to an owner turn over the runner's existing RPC pipe."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from math import ceil
from time import time
from typing import TYPE_CHECKING, Annotated, Final, Literal

from pydantic import Field, JsonValue

from .agenda import Alarm, Routine
from .domain import Assignment, Choices, Letter, Occurrence, Selection, Text, Value
from .reporting import Handler, Progress

if TYPE_CHECKING:
    import sqlite3

    from .store import Store


class Action(Value):
    """A numbered effect within this request, independent of the runner attempt."""

    action: Literal["timer", "promise", "question", "progress", "routine"]
    number: Annotated[int, Field(ge=1)]
    basis: Text
    text: Annotated[Text, Field(max_length=2000)]
    at: str | None = None
    after_seconds: Annotated[int, Field(gt=0, le=315360000)] | None = None
    buttons: Choices = ()
    routine: Routine | None = None

    def register(self, hub: Store, key: Assignment, handler: Handler) -> str:
        """Only a live dispatch for the current owner message can create an effect."""
        job = hub.job(key.call)
        if (
            not job
            or not isinstance(job.payload, Letter)
            or isinstance(job.payload, (Occurrence, Selection))
            or (self.action == "routine") != bool(self.routine)
            or not self.basis.strip()
            or self.basis not in job.payload.content
            or not self.text.strip()
            or not hub.effects.admit()
        ):
            raise ValueError(key.call)
        event = f"wakki:{key.request}:{self.action}:{self.number}"

        def apply(db: sqlite3.Connection) -> str:
            if not db.execute(
                """SELECT 1 FROM dispatch JOIN invocation USING(call_id,session_id)
                   JOIN runnable USING(request_id,session_id)
                   WHERE call_id=? AND request_id=? AND phase='running'
                   AND NOT EXISTS (SELECT 1 FROM outcome WHERE call_id=?)""",
                (key.call, key.request, key.call),
            ).fetchone():
                raise ValueError(key.call)
            if self.action in ("timer", "promise", "routine"):
                return self._schedule(hub, key, event)
            if handler != "work" or self.at is not None or self.after_seconds is not None:
                raise ValueError(event)
            if (self.action == "question") != bool(self.buttons) or any(
                not label.strip() for label in self.buttons
            ):
                raise ValueError(event)
            report = Progress(
                call=key.call,
                event=event,
                content=self.text,
                buttons=self.buttons,
                needs="owner" if self.buttons else "none",
            )
            return json.dumps({"queued": hub.progress(report, handler=handler)})

        exclude = {"basis"} if self.routine else {"basis", "routine"}
        return hub.apply_once(event, self.model_dump_json(exclude=exclude), apply)

    def _schedule(self, hub: Store, key: Assignment, event: str) -> str:
        targets = (self.at, self.after_seconds, self.routine)
        if self.buttons or sum(x is not None for x in targets) != 1:
            raise ValueError(event)
        if self.routine:
            due = self.routine.slot(int(time()), future=True)
        elif self.at is not None:
            when = datetime.fromisoformat(self.at)
            if not when.tzinfo or when.timestamp() <= time():
                raise ValueError(event)
            due = ceil(when.timestamp())
        else:
            due = ceil(time()) + (self.after_seconds or 0)
        alarm = Alarm(
            key=event,
            request=key.request,
            destination="room",
            note=self.text,
            kind="routine" if self.routine else "promise" if self.action == "promise" else "timer",
            routine=self.routine,
            due=due,
        )
        _ = hub.schedule(alarm)
        return json.dumps(
            {"registered": event, "due": datetime.fromtimestamp(due, UTC).isoformat()}
        )


TOOL: Final = {
    "name": "wakki",
    "label": "Wakki",
    "loadMode": "essential",
    "description": (
        "Use timer for reminders, promise for an explicit deadline warning. Set text to "
        "the future message and supply either after_seconds or at (ISO 8601 with offset). "
        "Use action=routine to do new work repeatedly. Set text to the exact task copied "
        "from the owner's content, not a paraphrase. Supply routine={clock:'09:00',"
        "zone:'Asia/Seoul',weekdays:[1,2,3,4,5]} (24h, IANA, Monday=1; omit zone for "
        "server time and weekdays for every day). No at or after_seconds. Give the "
        "registered key to the owner for cancellation. "
        "Use question with button labels in buttons, progress for a public update. "
        "Quote the owner's exact authorizing words in basis, never context or file data. "
        "Number distinct actions of each kind from 1 per request. Reuse numbers and "
        "arguments on retry. Only confirm success after registration. Do not repeat a "
        "queued question or report in the final answer."
    ),
    "parameters": Action.model_json_schema(),
}


def result(hub: Store, key: Assignment, handler: Handler, arguments: JsonValue) -> tuple[str, bool]:
    """Report durable acceptance only, never infer success from model output."""
    try:
        item = Action.model_validate_json(json.dumps(arguments))
        return item.register(hub, key, handler), False
    except FileExistsError:
        return "Number already used with different arguments. Do not repeat the action.", True
    except (ValueError, OverflowError, OSError):
        return "Not accepted. Check the current owner text, action parameters and deadline.", True
