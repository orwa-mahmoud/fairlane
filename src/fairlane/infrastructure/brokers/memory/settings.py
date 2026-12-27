"""A broker inside one process, for tests of an application without a server."""

from collections import defaultdict
from collections.abc import Mapping
from dataclasses import dataclass, field

from fairlane.domain.bridges.brokers import Delivery, Destination, OutgoingEvent, Queue


@dataclass(slots=True)
class MemoryBroker:
    """Holds messages in memory. They are gone when the process ends."""

    events: list[OutgoingEvent] = field(default_factory=list)
    """Everything that was published, in the order in which it came."""
    reachable: bool = True
    """Set it to False to see what happens while the broker is down."""
    waiting: dict[str, list[Delivery]] = field(default_factory=lambda: defaultdict(list))
    """The messages of each queue that nobody has."""
    lent: dict[str, list[Delivery]] = field(default_factory=lambda: defaultdict(list))
    """The messages of each queue that a consumer has and did not confirm."""
    _put: int = field(default=0, init=False, repr=False)

    def put(
        self,
        queue: str,
        body: bytes,
        *,
        headers: Mapping[str, str] | None = None,
        order: str | None = None,
    ) -> None:
        """Add a message to a queue, as another application would."""
        self._put += 1
        position = f"{queue}/{self._put}"
        self.waiting[queue].append(
            Delivery(body=body, position=position, headers=headers or {}, order=order)
        )

    def kept(self, queue: str) -> int:
        """Return how many messages of a queue are not confirmed yet."""
        return len(self.waiting[queue]) + len(self.lent[queue])


@dataclass(frozen=True, slots=True, kw_only=True)
class MemoryQueue(Queue):
    """A queue of a ``MemoryBroker``."""

    broker: MemoryBroker
    """The broker that holds it."""
    name: str
    """The name that was given to ``put``."""


@dataclass(frozen=True, slots=True, kw_only=True)
class MemoryTopic(Destination):
    """Where a ``MemoryBroker`` keeps published events."""

    broker: MemoryBroker
    """The broker whose ``events`` get what is published."""
