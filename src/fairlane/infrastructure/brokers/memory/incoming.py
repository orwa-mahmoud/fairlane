"""Takes messages from the broker inside one process."""

import asyncio
from collections.abc import Sequence
from typing import Final

from fairlane.domain.bridges.brokers import Delivery
from fairlane.errors import BrokerError
from fairlane.infrastructure.brokers.memory.settings import MemoryQueue

IDLE_SECONDS: Final = 0.01


class MemoryMessages:
    """The messages of one queue."""

    def __init__(self, queue: MemoryQueue) -> None:
        self._broker = queue.broker
        self._waiting = queue.broker.waiting[queue.name]
        self._lent = queue.broker.lent[queue.name]
        self._held: list[Delivery] = []

    async def receive(self, room: int) -> Sequence[Delivery]:
        self._require_broker()
        if not self._waiting:
            await asyncio.sleep(IDLE_SECONDS)
        taken = self._waiting[:room]
        del self._waiting[:room]
        self._lent += taken
        self._held += taken
        return taken

    async def confirm(self, deliveries: Sequence[Delivery]) -> None:
        self._require_broker()
        self._let_go(deliveries)

    async def give_back(self, deliveries: Sequence[Delivery]) -> None:
        self._require_broker()
        self._return(deliveries)

    async def close(self) -> None:
        self._return(self._held)

    def _return(self, deliveries: Sequence[Delivery]) -> None:
        """Put messages back in front, in the order they had."""
        self._waiting[:0] = deliveries
        self._let_go(deliveries)

    def _let_go(self, deliveries: Sequence[Delivery]) -> None:
        for delivery in list(deliveries):
            self._held.remove(delivery)
            self._lent.remove(delivery)

    def _require_broker(self) -> None:
        """Fail as a lost connection does, after which the broker gives its messages again."""
        if not self._broker.reachable:
            self._return(self._held)
            raise BrokerError("The broker in memory is set to be unreachable.")
