"""Shares a pool between ordinary work and lease renewal."""

import asyncio
import time
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Final

from fairlane.errors import ConfigurationError, StoreError

SMALLEST_POOL: Final = 2
CLOSED_POOL: Final = (
    "The client is closed, or the pool that it shares. Keep both open for as long as something "
    "uses the client."
)


class OneLoop:
    """Names the mistake of using connections in a second event loop, where drivers only fail."""

    def __init__(self) -> None:
        self._loop: asyncio.AbstractEventLoop | None = None

    def check(self) -> None:
        """Belong to the loop of the first call, and refuse every other."""
        loop = asyncio.get_running_loop()
        if self._loop is None:
            self._loop = loop
        if self._loop is not loop:
            raise StoreError(
                "This client was used in another event loop before, for example by an earlier "
                "asyncio.run. Open a client in each event loop with Client.connect."
            )


class ConnectionGate:
    """Admits ordinary work to all connections but one.

    The last connection serves urgent work only, so ordinary work can never delay a lease
    renewal by taking the whole pool.
    """

    def __init__(self, size: int) -> None:
        if size < SMALLEST_POOL:
            raise ConfigurationError(f"A pool needs at least {SMALLEST_POOL} connections.")
        self.size = size
        self._ordinary = asyncio.Semaphore(size - 1)
        self._urgent = asyncio.Semaphore(1)
        self.in_use = 0
        self.waiting = 0
        self.most_in_use = 0
        self.lent = 0
        self.lent_seconds = 0.0

    @property
    def full(self) -> bool:
        """Whether ordinary work would have to wait for a connection."""
        return self._ordinary.locked()

    @asynccontextmanager
    async def enter(self, *, urgent: bool) -> AsyncIterator[None]:
        self.waiting += 1
        try:
            await (slots := self._urgent if urgent else self._ordinary).acquire()
        finally:
            self.waiting -= 1
        self.in_use += 1
        self.lent += 1
        self.most_in_use = max(self.most_in_use, self.in_use)
        started = time.monotonic()
        try:
            yield
        finally:
            self.lent_seconds += time.monotonic() - started
            self.in_use -= 1
            slots.release()
