"""Shares a pool between ordinary work and lease renewal."""

import asyncio
import threading
import time
from collections.abc import AsyncIterator, Callable, Iterator
from contextlib import asynccontextmanager, contextmanager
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


class OneLoopAtATime:
    """Lets connections that belong to no event loop move to another one while nobody uses them.

    A lock of asyncio belongs to the loop in which somebody first waited for it, so every new loop
    needs new ones.
    """

    def __init__(self, renew_locks: Callable[[], None]) -> None:
        self._renew_locks = renew_locks
        self._loop: asyncio.AbstractEventLoop | None = None
        self._uses = 0
        self._changing = threading.Lock()

    @contextmanager
    def use(self) -> Iterator[None]:
        """Refuse a second loop, which runs in another thread, for as long as the first is busy."""
        loop = asyncio.get_running_loop()
        with self._changing:
            if self._loop is not loop:
                if self._uses:
                    raise StoreError(
                        "This client is in use in another event loop, for example in another "
                        "thread. Open a client in each event loop with Client.connect."
                    )
                self._renew_locks()
                self._loop = loop
            self._uses += 1
        try:
            yield
        finally:
            with self._changing:
                self._uses -= 1


class ConnectionGate:
    """Admits ordinary work to all connections but one.

    The last connection serves urgent work only, so ordinary work can never delay a lease
    renewal by taking the whole pool.
    """

    def __init__(self, size: int) -> None:
        if size < SMALLEST_POOL:
            raise ConfigurationError(f"A pool needs at least {SMALLEST_POOL} connections.")
        self.size = size
        self.renew_locks()
        self.in_use = 0
        self.waiting = 0
        self.most_in_use = 0
        self.lent = 0
        self.lent_seconds = 0.0

    def renew_locks(self) -> None:
        """Get ready for another event loop, while nobody uses the gate."""
        self._ordinary = asyncio.Semaphore(self.size - 1)
        self._urgent = asyncio.Semaphore(1)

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
