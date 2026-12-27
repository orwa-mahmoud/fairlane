"""Messages that did not become a job."""

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime
from enum import StrEnum
from typing import Protocol

from fairlane.domain.bridges.brokers import Delivery
from fairlane.domain.jobs.entities import All
from fairlane.errors import FairlaneError


class RefusalReason(StrEnum):
    """Why a message did not become a job."""

    TOO_LARGE = "too_large"
    """It is larger than ``Settings.max_payload_bytes`` allows."""
    UNREADABLE = "unreadable"
    """It is no envelope, or not one that this release reads."""
    NO_ROUTE = "no_route"
    """No route takes this event from this source in this version."""
    TENANT_NOT_ALLOWED = "tenant_not_allowed"
    """The route does not let its source speak for this tenant."""
    INVALID_DATA = "invalid_data"
    """Its data does not fit the payload of the job."""
    CONFLICT = "conflict"
    """An earlier message with the same id had other content."""


class MessageRefusedError(FairlaneError):
    """A message cannot become a job as it is."""

    def __init__(self, reason: RefusalReason, detail: str, *, tenant: str | None = None) -> None:
        super().__init__(detail)
        self.reason = reason
        self.tenant = tenant
        """The tenant, once the route has allowed it."""


@dataclass(frozen=True, slots=True, kw_only=True)
class RefusedMessage:
    """A message that did not become a job, kept for an operator."""

    sequence: int
    """Its place in the order in which messages were refused."""
    id: str
    """Names the message in the commands and methods that act on it."""
    intake: str
    """The intake that refused it."""
    position: str
    """Where the broker kept the message."""
    tenant: str | None
    """The tenant, if the route allowed it. Otherwise None, whatever the message claims."""
    reason: RefusalReason
    """Why it did not become a job."""
    detail: str
    """The reason in words."""
    body: bytes | None = field(repr=False)
    """The message, or None when it was too large to keep."""
    headers: Mapping[str, str] = field(repr=False)
    """What the broker carried beside the message."""
    refused_at: datetime
    """When it was refused last."""
    try_again: bool
    """An operator asked the intake to look at it again."""

    @property
    def delivery(self) -> Delivery:
        """The message as the broker handed it over."""
        return Delivery(body=self.body or b"", position=self.position, headers=self.headers)


class RefusedMessageStore(Protocol):
    """Keeps the messages that intakes refused."""

    async def refuse(
        self, intake: str, delivery: Delivery, refusal: MessageRefusedError, *, keep_content: bool
    ) -> None:
        """Keep a message that did not become a job. The same message is kept once."""
        ...

    async def refused_messages(
        self, *, tenant: str | All | None, intake: str | None, before: int | None, limit: int
    ) -> Sequence[RefusedMessage]:
        """Read refused messages, newest first."""
        ...

    async def try_message_again(self, message_id: str, *, tenant: str | None) -> bool:
        """Ask the intake to look at a message again.

        False means that there is none, or that its content was not kept.
        """
        ...

    async def messages_to_try(self, intake: str, *, limit: int) -> Sequence[RefusedMessage]:
        """Read the messages that an operator wants this intake to look at again."""
        ...

    async def forget_message(self, message_id: str, *, tenant: str | None) -> bool:
        """Delete a refused message. False means that there is none."""
        ...
