"""Fixtures for tests that need a real database."""

from collections.abc import AsyncIterator
from pathlib import Path

import pytest
import pytest_asyncio

from fairlane import Client, Settings
from fairlane.bootstrap.stores import open_store
from fairlane.domain.jobs.ports import JobStore
from support.clock import ManualClock
from support.databases import Database
from support.engines import ENGINES, missing_target, open_database


def pytest_addoption(parser: pytest.Parser) -> None:
    parser.addoption(
        "--engine", choices=list(ENGINES), default="sqlite", help="the database to test"
    )


def pytest_ignore_collect(collection_path: Path, config: pytest.Config) -> bool | None:
    """Skip folders of other engines, whose drivers may not be installed."""
    name = collection_path.name
    return True if name in ENGINES and name != config.getoption("--engine") else None


def pytest_collection_modifyitems(config: pytest.Config, items: list[pytest.Item]) -> None:
    """Keep tests written for one engine away from the others, and refuse an absent engine."""
    chosen = config.getoption("--engine")
    if problem := missing_target(chosen):
        raise pytest.UsageError(problem)
    kept: list[pytest.Item] = []
    dropped: list[pytest.Item] = []
    for item in items:
        marker = item.get_closest_marker("engine")
        (kept if marker is None or chosen in marker.args else dropped).append(item)
    items[:] = kept
    config.hook.pytest_deselected(items=dropped)


@pytest.fixture
def engine_name(request: pytest.FixtureRequest) -> str:
    name: str = request.config.getoption("--engine")
    return name


@pytest_asyncio.fixture
async def database(tmp_path: Path, engine_name: str) -> AsyncIterator[Database]:
    chosen = open_database(engine_name, tmp_path)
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
