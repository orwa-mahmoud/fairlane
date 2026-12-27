"""Fixtures for tests that need a real database."""

import os
import sys
from collections.abc import AsyncIterator, Iterator
from pathlib import Path

import pytest
import pytest_asyncio

from fairlane import Client, Settings
from fairlane.bootstrap.stores import open_store
from fairlane.domain.jobs.ports import JobStore
from support.brokers import BROKERS, missing_broker
from support.clock import ManualClock
from support.databases import Database
from support.engines import ENGINES, missing_target, open_database
from support.open_connections import every_connection_closes


def pytest_addoption(parser: pytest.Parser) -> None:
    parser.addoption(
        "--engine", choices=list(ENGINES), default="sqlite", help="the database to test"
    )
    parser.addoption(
        "--broker",
        choices=list(BROKERS),
        default="memory",
        help="the broker for the tests that every broker has to pass, and its own tests",
    )
    parser.addoption("--faults", action="store_true", help="run only the fault injection tests")
    parser.addoption("--redis", action="store_true", help="also run the tests that need Redis")


REDIS_VARIABLE = "FAIRLANE_TEST_REDIS_URL"


def pytest_ignore_collect(collection_path: Path, config: pytest.Config) -> bool | None:
    """Skip folders of other engines and brokers, whose drivers may not be installed.

    The benchmarks read what macOS and Linux count, so Windows skips theirs too.
    """
    name = collection_path.name
    if sys.platform == "win32" and name == "benchmarks":
        return True
    others = {*ENGINES, *BROKERS} - {config.getoption("--engine"), config.getoption("--broker")}
    return True if name in others else None


def pytest_collection_modifyitems(config: pytest.Config, items: list[pytest.Item]) -> None:
    """Keep tests written for one engine away from the others, and refuse an absent engine."""
    chosen = config.getoption("--engine")
    if problem := missing_target(chosen):
        raise pytest.UsageError(problem)
    if problem := missing_broker(config.getoption("--broker")):
        raise pytest.UsageError(problem)
    with_redis = config.getoption("--redis")
    if with_redis and not os.environ.get(REDIS_VARIABLE):
        raise pytest.UsageError(
            f"The Redis tests need {REDIS_VARIABLE} to hold the URL of a Redis database set "
            "aside for them. Nothing was tested with Redis."
        )
    kept: list[pytest.Item] = []
    dropped: list[pytest.Item] = []
    for item in items:
        marker = item.get_closest_marker("engine")
        wanted = marker is None or chosen in marker.args
        if item.get_closest_marker("redis") and not with_redis:
            wanted = False
        if bool(item.get_closest_marker("faults")) != config.getoption("--faults"):
            wanted = False
        (kept if wanted else dropped).append(item)
    items[:] = kept
    config.hook.pytest_deselected(items=dropped)


@pytest.fixture(autouse=True)
def _no_sqlite_connection_is_left_open(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    with every_connection_closes(monkeypatch):
        yield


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
def redis_url() -> str:
    return os.environ[REDIS_VARIABLE]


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
