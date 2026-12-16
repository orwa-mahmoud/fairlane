"""Connections to one SQLite file."""

import asyncio
import sqlite3
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path

from fairlane.infrastructure.persistence.blocking_pool import BlockingPool, Lent


class SqlitePool(BlockingPool[sqlite3.Connection]):
    """A pool an application can share with Fairlane.

    SQLite has one writer at a time and makes the others sleep and try again, in no particular
    order. Writers of one pool therefore queue here first, where they are served in turn and
    take no connection while they wait.
    """

    def __init__(self, path: Path, *, size: int, busy_timeout_seconds: float) -> None:
        self.busy_timeout_seconds = busy_timeout_seconds

        def connect() -> sqlite3.Connection:
            connection = sqlite3.connect(path, timeout=busy_timeout_seconds, isolation_level=None)
            connection.execute("PRAGMA synchronous = FULL")
            return connection

        super().__init__(connect, size=size)
        self._writer = asyncio.Lock()

    @asynccontextmanager
    async def write(self, *, urgent: bool = False) -> AsyncIterator[Lent[sqlite3.Connection]]:
        """Lend a connection inside a write transaction that commits on success."""
        async with self._writer, self.transaction(_begin_write, urgent=urgent) as lent:
            yield lent


def _begin_write(connection: sqlite3.Connection) -> None:
    # Taking the file's write lock first means the transaction never fails half way through.
    connection.execute("BEGIN IMMEDIATE")
