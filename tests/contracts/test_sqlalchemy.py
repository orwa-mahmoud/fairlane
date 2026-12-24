"""Submitting jobs in the transaction of a SQLAlchemy session or connection."""

import os
import subprocess
import sys
from collections.abc import AsyncIterator
from pathlib import Path
from typing import TYPE_CHECKING

import pytest
import pytest_asyncio
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column

from fairlane import Client
from fairlane.errors import ConfigurationError
from support.databases import Database
from support.jobs import Message, reply

if TYPE_CHECKING:  # Only the driver under test is installed.
    from support.mysql import MysqlDatabase
    from support.postgres import PostgresDatabase

shared_driver = pytest.mark.engine("postgres", "mysql")


class Base(DeclarativeBase):
    pass


class Order(Base):
    __tablename__ = "orders"

    number: Mapped[int] = mapped_column(primary_key=True, autoincrement=False)


@pytest_asyncio.fixture
async def engine(database: "PostgresDatabase | MysqlDatabase") -> AsyncIterator[AsyncEngine]:
    """An application's own engine, on the database of the test."""
    opened = database.sqlalchemy_engine()
    async with opened.begin() as connection:
        await connection.run_sync(Base.metadata.create_all)
    yield opened
    await opened.dispose()


async def _stored(client: Client, database: Database, job_id: str) -> tuple[bool, int]:
    job = await client.get(job_id, tenant="acme")
    return job is not None, len(await database.rows("SELECT number FROM orders"))


@shared_driver
@pytest.mark.parametrize("commit", [True, False])
@pytest.mark.parametrize("sent", [True, False])
async def test_job_shares_the_fate_of_the_session(
    client: Client, database: Database, engine: AsyncEngine, commit: bool, sent: bool
) -> None:
    async with AsyncSession(engine) as session:
        session.add(Order(number=1))
        if sent:
            await session.flush()
        submitted = await client.enqueue(reply, Message("a"), tenant="acme", connection=session)
        assert await _stored(client, database, submitted.job_id) == (False, 0)
        await (session.commit() if commit else session.rollback())
    assert await _stored(client, database, submitted.job_id) == (commit, int(commit))


@shared_driver
@pytest.mark.parametrize("commit", [True, False])
async def test_job_shares_the_fate_of_a_connection_that_has_sent_nothing(
    client: Client, database: Database, engine: AsyncEngine, commit: bool
) -> None:
    async with engine.connect() as connection:
        submitted = await client.enqueue(reply, Message("a"), tenant="acme", connection=connection)
        await connection.execute(text("INSERT INTO orders (number) VALUES (1)"))
        await (connection.commit() if commit else connection.rollback())
    assert await _stored(client, database, submitted.job_id) == (commit, int(commit))


@shared_driver
async def test_second_transaction_of_a_session_keeps_its_own_jobs(
    client: Client, database: Database, engine: AsyncEngine
) -> None:
    async with AsyncSession(engine) as session:
        kept = await client.enqueue(reply, Message("a"), tenant="acme", connection=session)
        await session.commit()
        undone = await client.enqueue(reply, Message("b"), tenant="acme", connection=session)
        await session.rollback()
    assert (await _stored(client, database, kept.job_id))[0]
    assert not (await _stored(client, database, undone.job_id))[0]


@shared_driver
async def test_undone_savepoint_takes_its_job_along(
    client: Client, database: Database, engine: AsyncEngine
) -> None:
    async with AsyncSession(engine) as session:
        session.add(Order(number=1))
        savepoint = await session.begin_nested()
        undone = await client.enqueue(reply, Message("a"), tenant="acme", connection=session)
        await savepoint.rollback()
        await session.commit()
    assert await _stored(client, database, undone.job_id) == (False, 1)


@shared_driver
async def test_session_that_commits_every_statement_is_refused(
    client: Client, engine: AsyncEngine
) -> None:
    async with AsyncSession(engine.execution_options(isolation_level="AUTOCOMMIT")) as session:
        with pytest.raises(ConfigurationError, match="AUTOCOMMIT"):
            await client.enqueue(reply, Message("a"), tenant="acme", connection=session)
    assert await client.jobs(tenant="acme") == []


@shared_driver
async def test_session_of_another_driver_is_told_which_one_it_needs(
    client: Client, engine: AsyncEngine, monkeypatch: pytest.MonkeyPatch
) -> None:
    needed = f"{engine.dialect.name}\\+{engine.dialect.driver}"
    monkeypatch.setattr(engine.dialect, "driver", "other")
    async with AsyncSession(engine) as session:
        with pytest.raises(ConfigurationError, match=rf"\+other\..*needs.*{needed}"):
            await client.enqueue(reply, Message("a"), tenant="acme", connection=session)


@pytest.mark.engine("sqlite", "sqlserver")
async def test_database_without_a_shared_driver_names_the_connection_it_needs(
    client: Client, engine_name: str
) -> None:
    needed = {"sqlite": "sqlite3.Connection", "sqlserver": "mssql_python connection"}[engine_name]
    async with AsyncSession() as session:
        with pytest.raises(ConfigurationError, match=needed):
            await client.enqueue(reply, Message("a"), tenant="acme", connection=session)


@pytest.mark.engine("sqlite")
def test_own_connection_works_where_sqlalchemy_is_not_installed(tmp_path: Path) -> None:
    program = f"""
import asyncio, sqlite3, sys
sys.modules["sqlalchemy"] = None  # Importing it now fails, as if it were not installed.
from fairlane import Client, JobRegistry
from support.jobs import Message, reply

async def main():
    async with Client.connect("sqlite:///{(tmp_path / "jobs.db").as_posix()}") as client:
        await client.migrate()
        connection = sqlite3.connect({str(tmp_path / "jobs.db")!r})
        await client.enqueue(reply, Message("a"), connection=connection)
        connection.commit()
        connection.close()
        print(len(await client.jobs()))

asyncio.run(main())
"""
    done = subprocess.run(
        [sys.executable, "-c", program],
        capture_output=True,
        text=True,
        env={**os.environ, "PYTHONPATH": str(Path(__file__).parents[1])},
    )
    assert (done.stdout.strip(), done.stderr) == ("1", "")
