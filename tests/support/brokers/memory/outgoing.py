"""The events that the broker in memory was sent."""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import override

from fairlane.brokers import MemoryBroker, MemoryTopic
from support.brokers import DestinationUnderTest
from support.brokers.memory import cut_off


class _Destination(DestinationUnderTest):
    def __init__(self) -> None:
        self.broker = MemoryBroker()
        self.destination = MemoryTopic(broker=self.broker)

    @override
    async def arrived(self) -> list[bytes]:
        return [event.body for event in self.broker.events]

    @override
    @asynccontextmanager
    async def unreachable(self) -> AsyncIterator[None]:
        async with cut_off(self.broker):
            yield


@asynccontextmanager
async def opened(_url: str) -> AsyncIterator[DestinationUnderTest]:
    yield _Destination()
