"""Decode the Discord wire envelope without treating quoted text as an instruction."""

from typing import Annotated, ClassVar, Literal

from pydantic import BaseModel, ConfigDict, Field

from .domain import Address, Letter, Quotation

EPOCH_MS = 1420070400000
_REPLY = 19
Snowflake = Annotated[str, Field(pattern=r"^[1-9][0-9]{0,19}$")]


class _Fields(BaseModel):
    model_config: ClassVar[ConfigDict] = ConfigDict(strict=True, frozen=True, extra="ignore")


class _Author(_Fields):
    id: Snowflake
    bot: bool = False


class _File(_Fields):
    id: Snowflake


class _Quote(_Fields):
    id: Snowflake | None = None
    content: str
    attachments: tuple[_File, ...] = ()

    def quotation(self) -> Quotation:
        """Keep media references separate from files attached by the sender."""
        return Quotation(
            message=self.id,
            content=self.content,
            attachments=tuple(file.id for file in self.attachments),
        )


class _Snapshot(_Fields):
    message: _Quote


class _Reference(_Fields):
    message_id: Snowflake | None = None


class Message(_Fields):
    """Gateway and history fields used to determine the author and address."""

    guild_id: Snowflake | None = None
    type: int = 0
    channel_id: Snowflake
    id: Snowflake
    author: _Author
    content: str
    nonce: str | int | None = None
    attachments: tuple[_File, ...] = ()
    referenced_message: _Quote | None = None
    message_reference: _Reference | None = None
    message_snapshots: tuple[_Snapshot, ...] = ()
    webhook_id: Snowflake | None = None

    @property
    def reply(self) -> str:
        """An unresolved reply must not silently address the entire room."""
        if self.message_reference:
            return self.message_reference.message_id or "unknown"
        if self.referenced_message:
            return self.referenced_message.id or "unknown"
        return "unknown" if self.type == _REPLY or self.message_snapshots else ""


class Created(_Fields):
    """One gateway dispatch, including the original message, not its sequence as ID."""

    op: Literal[0]
    t: Literal["MESSAGE_CREATE"]
    d: Message


class Access(_Fields):
    """Explicit server, owner and room addresses supplied by the operator."""

    owner: Snowflake
    guild: Snowflake
    rooms: frozenset[Snowflake]

    def accept(self, message: Message, *, parent: str | None = None) -> Letter | None:
        """Filter by sender and route, never by words in the message."""
        if (
            message.type not in (0, _REPLY)
            or message.author.bot
            or message.webhook_id is not None
            or message.author.id != self.owner
            or message.guild_id != self.guild
            or (message.channel_id not in self.rooms and parent not in self.rooms)
        ):
            return None
        quoted = message.referenced_message
        context = (quoted.quotation(),) if quoted else ()
        ref = message.message_reference
        for snapshot in message.message_snapshots:
            quote = snapshot.message.quotation()
            context += (
                Quotation(
                    message=quote.message or (ref.message_id if ref else None),
                    content=quote.content,
                    attachments=quote.attachments,
                ),
            )
        return Letter(
            source=Address(
                service="discord",
                space=self.guild,
                room=message.channel_id,
                message=message.id,
            ),
            conversation=message.channel_id,
            author=message.author.id,
            content=message.content,
            context=context,
            attachments=tuple(file.id for file in message.attachments),
        )
