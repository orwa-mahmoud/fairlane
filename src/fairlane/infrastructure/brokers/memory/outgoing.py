"""Publishes events to the broker inside one process."""

from collections.abc import Sequence

from fairlane.domain.bridges.brokers import OutgoingEvent, SendReport
from fairlane.errors import BrokerError
from fairlane.infrastructure.brokers.memory.settings import MemoryTopic


class MemoryPublisher:
    """Keeps published events in a list."""

    def __init__(self, topic: MemoryTopic) -> None:
        self._broker = topic.broker

    async def publish(self, events: Sequence[OutgoingEvent]) -> SendReport:
        if not self._broker.reachable:
            raise BrokerError("The broker in memory is set to be unreachable.")
        self._broker.events += events
        return SendReport(confirmed=[event.id for event in events])

    async def close(self) -> None: ...
