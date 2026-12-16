"""Fixtures for tests that need a real database."""

from collections.abc import AsyncIterator
from pathlib import Path

import pytest
import pytest_asyncio

from fairlane import Client, Settings
from fairlane.bootstrap.stores import open_store
from fairlane.domain.jobs.ports import JobStore
from support.clock import ManualClock
from support.databases import Database, SqliteDatabase


@pytest_asyncio.fixture
async def database(tmp_path: Path) -> AsyncIterator[Database]:
    chosen = SqliteDatabase(tmp_path)
    await chosen.create()
    yield chosen
    await chosen.drop()


@pytest_asyncio.fixture
async def client(database: Database) -> AsyncIterator[Client]:
    async with Client.connect(database.url) as connected:
        await connected.migrate()
        yield connected


@pytest.fixture
def clock() -> ManualClock:
    return ManualClock()


@pytest_asyncio.fixture
async def store(database: Database, clock: ManualClock) -> AsyncIterator[JobStore]:
    """One process's store, on a clock the test controls."""
    opened = open_store(database.url, Settings(), clock=clock)
    await opened.migrate()
    yield opened
    await opened.close()


@pytest_asyncio.fixture
async def other_store(
    store: JobStore, database: Database, clock: ManualClock
) -> AsyncIterator[JobStore]:
    """A second process's store with its own connections to the same queue."""
    opened = open_store(database.url, Settings(), clock=clock)
    yield opened
    await opened.close()
