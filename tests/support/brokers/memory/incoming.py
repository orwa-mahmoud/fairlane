"""A queue of the broker in memory."""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import override

from fairlane.brokers import MemoryBroker, MemoryQueue
from support.brokers import QueueUnderTest
from support.brokers.memory import cut_off


class _Queue(QueueUnderTest):
    def __init__(self) -> None:
        self.broker = MemoryBroker()
        self.queue = MemoryQueue(broker=self.broker, name="orders")

    @override
    async def put(self, body: bytes, *, order: str | None = None) -> None:
        self.broker.put("orders", body, order=order)

    @override
    async def unconfirmed(self) -> int:
        return self.broker.kept("orders")

    @override
    @asynccontextmanager
    async def unreachable(self) -> AsyncIterator[None]:
        async with cut_off(self.broker):
            yield


@asynccontextmanager
async def opened(_url: str) -> AsyncIterator[QueueUnderTest]:
    yield _Queue()
