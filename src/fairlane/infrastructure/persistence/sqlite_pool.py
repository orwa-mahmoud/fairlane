"""Connections to one SQLite file."""

import asyncio
import sqlite3
from collections.abc import AsyncIterator, Iterator
from contextlib import asynccontextmanager, contextmanager
from pathlib import Path
from typing import override

from fairlane.errors import StoreError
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
            if not path.parent.is_dir():
                raise StoreError(f"SQLite cannot open {path}, because its folder does not exist.")
            try:
                connection = sqlite3.connect(
                    path, timeout=busy_timeout_seconds, isolation_level=None
                )
            except sqlite3.OperationalError as exc:
                raise StoreError(
                    f"SQLite cannot open {path}. Check that it is a file, and that this user may "
                    "read and write it and its folder."
                ) from exc
            try:
                connection.execute("PRAGMA synchronous = FULL")
            except BaseException:  # For example a file that is no database.
                connection.close()
                raise
            return connection

        super().__init__(connect, size=size)
        self._writer = asyncio.Lock()

    @override
    def renew_locks(self) -> None:
        super().renew_locks()
        self._writer = asyncio.Lock()

    @asynccontextmanager
    async def write(
        self, *, urgent: bool = False, wait_seconds: float | None = None
    ) -> AsyncIterator[Lent[sqlite3.Connection]]:
        """Lend a connection inside a write transaction that commits on success.

        ``wait_seconds`` is how long to wait for other writers, instead of the busy timeout.
        """

        def begin(connection: sqlite3.Connection) -> None:
            if wait_seconds is None:
                _begin_write(connection)
                return
            with waiting(connection, wait_seconds):
                _begin_write(connection)

        with self.loop.use():
            async with asyncio.timeout(wait_seconds):
                await self._writer.acquire()
            try:
                async with self.transaction(begin, urgent=urgent) as lent:
                    yield lent
            finally:
                self._writer.release()


@contextmanager
def waiting(connection: sqlite3.Connection, seconds: float) -> Iterator[None]:
    """Change how long a connection waits for other writers, and change it back at the end."""
    before = busy_timeout(connection)
    _wait_for(connection, seconds)
    try:
        yield
    finally:
        _wait_for(connection, before)


def busy_timeout(connection: sqlite3.Connection) -> float:
    """Return how many seconds a connection waits for other writers."""
    cursor = connection.cursor()
    cursor.row_factory = None  # A caller's connection may have its own row type.
    milliseconds: int = cursor.execute("PRAGMA busy_timeout").fetchone()[0]
    return milliseconds / 1000


def _wait_for(connection: sqlite3.Connection, seconds: float) -> None:
    connection.execute(f"PRAGMA busy_timeout = {round(seconds * 1000)}")


def _begin_write(connection: sqlite3.Connection) -> None:
    # Taking the file's write lock first means the transaction never fails half way through.
    connection.execute("BEGIN IMMEDIATE")
