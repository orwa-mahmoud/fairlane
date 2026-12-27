"""Which brokers the tests of the bridge run on, and where their servers are.

The broker in memory needs nothing. A server is used only when its variable points at one set
aside for these tests. Each test uses names of its own there and removes exactly those.
"""

import os
from abc import ABC, abstractmethod
from contextlib import AbstractAsyncContextManager
from importlib import import_module
from typing import Any

from fairlane import Envelope
from fairlane.domain.bridges.brokers import Destination, Queue


class QueueUnderTest(ABC):
    """An empty queue of its own on a real broker."""

    queue: Queue

    @abstractmethod
    async def put(self, body: bytes, *, order: str | None = None) -> None:
        """Send a message as another application would. ``order`` keeps messages in order."""

    @abstractmethod
    async def unconfirmed(self) -> int:
        """Return how many messages the broker still keeps, whether or not somebody has them."""

    @abstractmethod
    def unreachable(self) -> AbstractAsyncContextManager[None]:
        """Cut the bridge off from the broker for the length of a block. ``put`` still works."""

    async def send(self, envelope: Envelope) -> None:
        await self.put(envelope.to_json(), order=envelope.ordering_key)


class DestinationUnderTest(ABC):
    """A place of its own on a real broker for published events."""

    destination: Destination

    @abstractmethod
    async def arrived(self) -> list[bytes]:
        """Return the bodies of all events that the broker has stored, in their order."""

    @abstractmethod
    def unreachable(self) -> AbstractAsyncContextManager[None]:
        """Cut the bridge off from the broker for the length of a block."""


BROKERS = {
    "memory": None,
    "rabbitmq": "FAIRLANE_TEST_RABBITMQ_URL",
    "kafka": "FAIRLANE_TEST_KAFKA_URL",
    "sqs": "FAIRLANE_TEST_SQS_URL",
    "jetstream": "FAIRLANE_TEST_NATS_URL",
}
"""The variable of each broker that holds the URL of its server."""


def missing_broker(name: str) -> str | None:
    """Explain what a broker needs before its tests can run, or return None."""
    variable = BROKERS[name]
    if variable is None or os.environ.get(variable):
        return None
    return (
        f"The {name} tests need {variable} to hold the URL of a broker set aside for them. "
        "Nothing was tested with this broker."
    )


def open_queue(name: str) -> AbstractAsyncContextManager[QueueUnderTest]:
    """Open the queue that ``support/brokers/<name>/incoming.py`` provides."""
    opened: AbstractAsyncContextManager[QueueUnderTest] = _opened(name, "incoming")
    return opened


def open_destination(name: str) -> AbstractAsyncContextManager[DestinationUnderTest]:
    """Open the destination that ``support/brokers/<name>/outgoing.py`` provides."""
    opened: AbstractAsyncContextManager[DestinationUnderTest] = _opened(name, "outgoing")
    return opened


def _opened(name: str, direction: str) -> Any:
    url = os.environ.get(BROKERS[name] or "", "")
    return import_module(f"support.brokers.{name}.{direction}").opened(url)
