"""Connections to one SQLite file."""

import sqlite3
from pathlib import Path

from fairlane.infrastructure.persistence.blocking_pool import BlockingPool


class SqlitePool(BlockingPool[sqlite3.Connection]):
    """A pool an application can share with Fairlane."""

    def __init__(self, path: Path, *, size: int, busy_timeout_seconds: float) -> None:
        self.busy_timeout_seconds = busy_timeout_seconds

        def connect() -> sqlite3.Connection:
            connection = sqlite3.connect(path, timeout=busy_timeout_seconds, isolation_level=None)
            connection.execute("PRAGMA synchronous = FULL")
            return connection

        super().__init__(connect, size=size)
