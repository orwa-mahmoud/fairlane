"""Test databases. Each one gives a test its own empty place to work."""

import sqlite3
from abc import ABC, abstractmethod
from pathlib import Path
from typing import Any, override


class Transaction(ABC):
    """An application's own connection with an open transaction."""

    connection: Any

    @abstractmethod
    async def run(self, sql: str) -> None: ...

    @abstractmethod
    async def commit(self) -> None: ...

    @abstractmethod
    async def rollback(self) -> None: ...

    @abstractmethod
    async def close(self) -> None: ...


class Database(ABC):
    """A real database engine under test."""

    url: str

    @abstractmethod
    async def begin(self) -> Transaction: ...

    @abstractmethod
    async def rows(self, sql: str) -> list[tuple[Any, ...]]:
        """Read committed rows through a separate connection."""

    @abstractmethod
    async def create(self) -> None:
        """Prepare the isolated location behind ``url``."""

    @abstractmethod
    async def drop(self) -> None:
        """Remove only what ``create`` made."""


class SqliteDatabase(Database):
    def __init__(self, folder: Path) -> None:
        self.path = folder / "jobs.sqlite3"
        self.url = f"sqlite:///{self.path}"

    @override
    async def create(self) -> None:
        self.path.touch(exist_ok=False)

    @override
    async def drop(self) -> None:
        """Leave the file to pytest, which owns the temporary folder."""

    @override
    async def begin(self) -> Transaction:
        return _SqliteTransaction(self.path)

    @override
    async def rows(self, sql: str) -> list[tuple[Any, ...]]:
        connection = sqlite3.connect(self.path)
        try:
            return connection.execute(sql).fetchall()
        finally:
            connection.close()


class _SqliteTransaction(Transaction):
    def __init__(self, path: Path) -> None:
        self.connection = sqlite3.connect(path, isolation_level=None)
        self.connection.row_factory = sqlite3.Row
        self.connection.execute("BEGIN")

    @override
    async def run(self, sql: str) -> None:
        self.connection.execute(sql)

    @override
    async def commit(self) -> None:
        self.connection.commit()

    @override
    async def rollback(self) -> None:
        self.connection.rollback()

    @override
    async def close(self) -> None:
        self.connection.close()
