"""Fixtures for tests that need a real database."""

from collections.abc import AsyncIterator
from pathlib import Path

import pytest_asyncio

from fairlane import Client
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
