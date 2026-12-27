"""What the bridge needs from a broker. Each broker has one adapter for each direction."""

from collections.abc import Collection, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Protocol


class Queue:
    """Where messages come from. Each broker has a settings class of its own for it."""

    __slots__ = ()


class Destination:
    """Where events go. Each broker has a settings class of its own for it."""

    __slots__ = ()


@dataclass(frozen=True, slots=True, kw_only=True, eq=False)
class Delivery:
    """One message, as a broker handed it over. It comes again until it is confirmed."""

    body: bytes = field(repr=False)
    """The message itself."""
    position: str
    """Where the broker keeps the message, in words an operator can look up. If the broker can, it
    is the same when the message comes again."""
    headers: Mapping[str, str] = field(default_factory=dict, repr=False)
    """What the broker carries beside the body, as text."""
    order: str | None = None
    """Messages with the same value are stored one after another, in the order they came."""


class IncomingMessages(Protocol):
    """The messages of one queue, topic or stream.

    Every method raises ``BrokerError`` when the broker cannot be reached. The next call of
    ``receive`` then connects again.
    """

    async def receive(self, room: int) -> Sequence[Delivery]:
        """Wait for messages and return some, at most ``room``.

        It returns nothing after a while without messages. Cancelling it loses none. The next call
        may come much later, when there is no room for more jobs. The adapter keeps its place at
        the broker meanwhile and never holds more messages than were asked for.
        """
        ...

    async def confirm(self, deliveries: Sequence[Delivery]) -> None:
        """Tell the broker that these need not come again, because the database has them.

        One that belongs to another consumer by now is passed over.
        """
        ...

    async def give_back(self, deliveries: Sequence[Delivery]) -> None:
        """Let these come again, because they could not be stored now."""
        ...

    async def close(self) -> None:
        """Leave the broker. What is not confirmed comes again."""
        ...


@dataclass(frozen=True, slots=True, kw_only=True)
class OutgoingEvent:
    """One event on its way to a broker."""

    id: str
    """Names the event. It stays the same however often the event is sent."""
    name: str
    """The kind of the job and how it ended, such as ``export.succeeded``."""
    order: str
    """Events with the same value belong in their order."""
    headers: Mapping[str, str]
    """What to send beside the body, for those who choose messages without reading them."""
    body: bytes = field(repr=False)
    """The envelope as JSON."""


@dataclass(frozen=True, slots=True, kw_only=True)
class SendReport:
    """What a broker said about some events. One that it did not mention is sent again."""

    confirmed: Collection[str] = ()
    """The ids of the events that the broker has stored."""
    refused: Mapping[str, str] = field(default_factory=dict)
    """The ids of the events that it will never take as they are, each with the reason."""


class EventPublisher(Protocol):
    """Sends events to one broker."""

    async def publish(self, events: Sequence[OutgoingEvent]) -> SendReport:
        """Send events and wait until the broker has answered for each, or the time is up.

        Raises ``BrokerError`` when the broker cannot be reached. The next call connects again.
        """
        ...

    async def close(self) -> None: ...
