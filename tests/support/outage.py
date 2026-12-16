"""Takes a database away from a client and gives it back, without touching the server."""

import asyncio
import sqlite3
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass
from urllib.parse import urlsplit

from support.databases import Database, SqliteDatabase
from support.proxy import proxy_to

DEFAULT_PORTS = {"postgres": 5432, "postgresql": 5432, "mysql": 3306, "sqlserver": 1433}


@dataclass(frozen=True)
class Breakable:
    """A URL whose database can be made unavailable."""

    url: str
    cut: Callable[[], Awaitable[None]]
    restore: Callable[[], Awaitable[None]]


@asynccontextmanager
async def breakable(database: Database) -> AsyncIterator[Breakable]:
    """Cut the network to a server through a relay, or lock a SQLite file against writers."""
    if isinstance(database, SqliteDatabase):
        blocker = sqlite3.connect(database.path, isolation_level=None, check_same_thread=False)

        async def lock() -> None:
            # On a thread, because the worker under test needs the event loop to let go.
            await asyncio.to_thread(blocker.execute, "BEGIN IMMEDIATE")

        async def unlock() -> None:
            blocker.rollback()

        yield Breakable(database.url, lock, unlock)
        blocker.close()
        return
    parts = urlsplit(database.url)
    login, _, _ = parts.netloc.rpartition("@")
    port = parts.port or DEFAULT_PORTS[parts.scheme]
    async with proxy_to(parts.hostname or "localhost", port) as relay:

        async def cut() -> None:
            relay.cut()

        async def restore() -> None:
            relay.restore()

        address = f"127.0.0.1:{relay.port}"
        netloc = f"{login}@{address}" if login else address
        yield Breakable(parts._replace(netloc=netloc).geturl(), cut, restore)
