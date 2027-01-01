"""Values shared by the inbox, executor and messenger adapters."""

from dataclasses import dataclass
from typing import Annotated, ClassVar, Literal, NewType, Protocol

from pydantic import BaseModel, ConfigDict, Field

WorkId = NewType("WorkId", str)
SessionId = NewType("SessionId", str)
RequestId = NewType("RequestId", str)
CallId = NewType("CallId", str)
PartId = NewType("PartId", str)
Text = Annotated[str, Field(min_length=1)]
Choices = Annotated[tuple[Annotated[Text, Field(max_length=80)], ...], Field(max_length=5)]


class Value(BaseModel):
    """Wire values are immutable once parsed."""

    model_config: ClassVar[ConfigDict] = ConfigDict(frozen=True, extra="forbid", strict=True)


class Address(Value):
    """An original message, not the possibly different message that it quotes."""

    service: Literal["discord"]
    space: Text
    room: Text
    message: Text


class Quotation(Value):
    """Context only; never promoted to an executable message."""

    message: Text | None
    content: str
    attachments: tuple[Text, ...]


class Letter(Value):
    """Only the sender's own body is an instruction."""

    source: Address
    conversation: Text
    author: Text
    content: str
    context: tuple[Quotation, ...] = ()
    attachments: tuple[Text, ...] = ()


class Occurrence(Letter):
    """The tick owns the internal stop key, not the original Discord address."""

    original: Text


class Selection(Letter):
    """A button interaction continues a question, not the label as a command."""

    original: Text
    question: str
    asked_by: CallId


class Destination(Value):
    """A channel and a history floor, not a message to reply to."""

    service: Literal["discord"]
    space: Text
    room: Text
    after: Text


class Notice(Value):
    """Local input has no author, quoted message, or command field."""

    target: Text
    content: Text


class Update(Value):
    """One receipt and its untrusted data."""

    number: Text
    content: Text


class Batch(Value):
    """One turn of notifications for an existing conversation."""

    kind: Literal["notice"] = "notice"
    source: Destination
    conversation: Text
    during: CallId | None
    items: Annotated[tuple[Update, ...], Field(min_length=1)]


class Assignment(Value):
    """A runner must return the entire identity issued for this attempt."""

    request: RequestId
    work: WorkId
    session: SessionId
    call: CallId
    model: Text


@dataclass(frozen=True, slots=True)
class Job:
    """One immutable request snapshot and the current invocation."""

    identity: Assignment
    payload: Letter | Batch

    @property
    def letter(self) -> Letter:
        """Only an owner's turn can supply an original message."""
        if not isinstance(self.payload, Letter):
            raise TypeError(self.identity.request)
        return self.payload


class Upload(Value):
    """A captured attachment, not a path that could change between attempts."""

    model_config: ClassVar[ConfigDict] = ConfigDict(
        ser_json_bytes="base64", val_json_bytes="base64"
    )
    name: Annotated[str, Field(pattern=r"^[^/\\\x00-\x1f]+$")]
    data: bytes


class Answer(Value):
    """All parts of a result arrive together, before publication begins."""

    identity: Assignment
    parts: Annotated[tuple[Text, ...], Field(min_length=1)]
    files: Annotated[tuple[Upload, ...], Field(max_length=10)] = ()
    buttons: Choices = ()


def options(part: str, buttons: tuple[str, ...]) -> tuple[tuple[str, str], ...]:
    """A label is never an interaction ID, even when all labels differ."""
    return tuple((f"{part}:{n}", label) for n, label in enumerate(buttons))


class Post(Value):
    """The sole public payload, addressed by the ledger and not by the runner."""

    source: Address | Destination
    part: PartId
    position: int
    body: Text
    files: tuple[Upload, ...] = ()
    buttons: tuple[Text, ...] = ()

    @property
    def reply_to(self) -> str | None:
        """A notification has no Discord parent message."""
        return self.source.message if isinstance(self.source, Address) else None

    @property
    def floor(self) -> str:
        """Read history back to a real message that preceded this post."""
        return self.source.message if isinstance(self.source, Address) else self.source.after

    @property
    def nonce(self) -> str:
        """This prefix is a unique key in the outbox and fits the wire limit."""
        return self.part[:24]


class Receipt(Value):
    """The messenger's evidence of an accepted part."""

    post: Post
    message: Text
    duplicates: tuple[Text, ...] = ()


class Report(Value):
    """A private event. Its schema deliberately has no public destination."""

    work: WorkId
    event: Text
    content: str
    attachments: tuple[Text, ...] = ()


class RefusedError(RuntimeError):
    """The receiver definitively rejected the post without publishing it."""


@dataclass(slots=True)
class DeferredError(RuntimeError):
    """The receiver rejected this attempt and gave a retry deadline."""

    seconds: float
    limited: bool = False


class ReadDeferredError(DeferredError):
    """A read hit its limit; this says nothing about acceptance of a prior post."""


class Sink(Protocol):
    """A missing receipt and proof of non-delivery are different outcomes."""

    def send(self, post: Post) -> Receipt:
        """Publish a new part, or raise if the effect is unknown."""
        ...

    def reconcile(self, post: Post) -> Receipt | Literal[False] | None:
        """Return evidence, False for proven absence, or None for uncertainty."""
        ...
