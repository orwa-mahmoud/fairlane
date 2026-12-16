"""Connections to one SQLite file, used from a bounded set of threads."""

import asyncio
import sqlite3
from collections.abc import AsyncIterator, Callable
from concurrent.futures import ThreadPoolExecutor
from contextlib import asynccontextmanager
from pathlib import Path

from fairlane.errors import ConfigurationError

SMALLEST_POOL = 2


class SqlitePool:
    """Lends connections one at a time.

    The standard library's driver blocks, so every call runs on one of the pool's threads and
    the event loop stays free. One connection is reserved for urgent callers. Lease renewal uses
    it, so ordinary work can never delay a renewal by taking the whole pool.
    """

    def __init__(self, path: Path, *, size: int, busy_timeout_seconds: float) -> None:
        if size < SMALLEST_POOL:
            raise ConfigurationError(f"A pool needs at least {SMALLEST_POOL} connections.")
        self.size = size
        self.busy_timeout_seconds = busy_timeout_seconds
        self._path = path
        self._threads = ThreadPoolExecutor(size, thread_name_prefix="fairlane-sqlite")
        self._ordinary = asyncio.Semaphore(size - 1)
        self._urgent = asyncio.Semaphore(1)
        self._idle: list[sqlite3.Connection] = []
        self.in_use = 0

    @asynccontextmanager
    async def lend(self, *, urgent: bool = False) -> AsyncIterator[sqlite3.Connection]:
        async with self._urgent if urgent else self._ordinary:
            connection = self._idle.pop() if self._idle else await self.call(self._connect)
            self.in_use += 1
            try:
                yield connection
            finally:
                self.in_use -= 1
                self._idle.append(connection)

    @asynccontextmanager
    async def transaction(
        self, begin: str, *, urgent: bool = False
    ) -> AsyncIterator[sqlite3.Connection]:
        """Lend a connection inside a transaction that commits on success."""
        async with self.lend(urgent=urgent) as connection:
            try:
                await self.call(lambda: connection.execute(begin))
                yield connection
                await self.call(connection.commit)
            finally:
                if connection.in_transaction:
                    await self.call(connection.rollback)

    async def call[T](self, work: Callable[[], T]) -> T:
        """Run blocking work on a thread and wait for it to end even when cancelled.

        A cancelled caller must not hand its connection back while a thread still uses it.
        """
        future = asyncio.get_running_loop().run_in_executor(self._threads, work)
        try:
            return await asyncio.shield(future)
        except asyncio.CancelledError:
            while not future.done():
                try:
                    await asyncio.wait([future])
                except asyncio.CancelledError:
                    continue
            future.exception()
            raise

    async def close(self) -> None:
        while self._idle:
            self._idle.pop().close()
        self._threads.shutdown()

    def _connect(self) -> sqlite3.Connection:
        connection = sqlite3.connect(
            self._path,
            timeout=self.busy_timeout_seconds,
            isolation_level=None,
            check_same_thread=False,
        )
        connection.execute("PRAGMA synchronous = FULL")
        return connection
