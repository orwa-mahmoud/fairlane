"""The broker in memory under test."""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fairlane.brokers import MemoryBroker


@asynccontextmanager
async def cut_off(broker: MemoryBroker) -> AsyncIterator[None]:
    broker.reachable = False
    try:
        yield
    finally:
        broker.reachable = True
