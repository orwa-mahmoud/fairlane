"""Behaviour that only the SQLite backend has."""

import sqlite3
from pathlib import Path

import pytest

from fairlane import Client, Settings
from fairlane.errors import ConfigurationError, SchemaError, StoreBusyError, StoreError
from support.databases import SqliteDatabase
from support.jobs import Message, reply


async def test_connection_without_a_transaction_is_refused(
    client: Client, database: SqliteDatabase
) -> None:
    """It would commit the job before the caller's own writes."""
    connection = sqlite3.connect(database.path, isolation_level=None)
    with pytest.raises(ConfigurationError, match="BEGIN"):
        await client.enqueue(reply, Message("hi"), tenant="acme", connection=connection)
    connection.close()


async def test_default_python_connection_joins_its_implicit_transaction(
    client: Client, database: SqliteDatabase
) -> None:
    connection = sqlite3.connect(database.path)
    job = await client.enqueue(reply, Message("hi"), tenant="acme", connection=connection)
    assert await client.get(job.job_id, tenant="acme") is None
    connection.commit()
    connection.close()
    assert await client.get(job.job_id, tenant="acme") is not None


async def test_long_writer_gives_a_retryable_error(database: SqliteDatabase) -> None:
    settings = Settings(database_wait_seconds=0.05)
    async with Client.connect(database.url, settings=settings) as client:
        await client.migrate()
        writer = sqlite3.connect(database.path, isolation_level=None)
        writer.execute("BEGIN IMMEDIATE")
        with pytest.raises(StoreBusyError):
            await client.enqueue(reply, Message("hi"), tenant="acme")
        writer.rollback()
        writer.close()
        await client.enqueue(reply, Message("hi"), tenant="acme")


async def test_missing_tables_and_newer_schemas_are_reported(database: SqliteDatabase) -> None:
    async with Client.connect(database.url) as client:
        with pytest.raises(StoreError, match="fairlane_jobs"):
            await client.enqueue(reply, Message("hi"), tenant="acme")
        await client.migrate()
        connection = sqlite3.connect(database.path)
        connection.execute("INSERT INTO fairlane_schema (version) VALUES (999)")
        connection.commit()
        connection.close()
        with pytest.raises(SchemaError, match="Upgrade Fairlane"):
            await client.migrate()


@pytest.mark.parametrize("url", ["sqlite://", "sqlite:///:memory:", "sqlite://host/jobs.db"])
def test_database_that_processes_cannot_share_is_refused(url: str) -> None:
    with pytest.raises(ConfigurationError, match="file"):
        Client.connect(url)


async def test_relative_path_is_resolved_from_the_working_directory(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)
    async with Client.connect("sqlite:///jobs.db") as client:
        await client.migrate()
    assert (tmp_path / "jobs.db").exists()
