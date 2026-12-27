"""Behaviour that only the SQLite backend has."""

import asyncio
import sqlite3
import threading
from collections.abc import Callable
from dataclasses import replace
from datetime import timedelta
from pathlib import Path
from typing import Any

import pytest

from fairlane import ALL, Client, JobContext, JobRegistry, JobState, Lane, Settings, TenantRule
from fairlane.bootstrap.stores import open_store
from fairlane.domain.jobs.entities import JobSubmission
from fairlane.domain.jobs.ports import Settlement, WorkFilter
from fairlane.domain.jobs.retention import Retention
from fairlane.errors import (
    ConfigurationError,
    JobRunningError,
    SchemaError,
    StoreBusyError,
    StoreError,
)
from fairlane.infrastructure.persistence.blocking_pool import BlockingPool
from fairlane.infrastructure.persistence.sqlite_pool import SqlitePool
from support.claims import claim_one, settle_one
from support.clock import ManualClock
from support.databases import SqliteDatabase
from support.jobs import Message, reply
from support.workers import eventually, finished, running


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


async def test_connection_that_returns_dictionaries_is_joined(
    client: Client, database: SqliteDatabase
) -> None:
    connection = sqlite3.connect(database.path)
    connection.row_factory = lambda cursor, row: {
        column[0]: value for column, value in zip(cursor.description, row, strict=True)
    }
    first, again = [
        await client.enqueue(
            reply,
            Message("hi"),
            tenant="acme",
            idempotency_key="k",
            wait_for_key=False,
            connection=connection,
        )
        for _ in range(2)
    ]
    connection.commit()
    connection.close()
    assert (again.job_id, again.replayed) == (first.job_id, True)


async def test_use_in_two_event_loops_at_once_is_named_as_the_mistake(tmp_path: Path) -> None:
    pool = SqlitePool(tmp_path / "jobs.db", size=2, busy_timeout_seconds=1)

    async def use() -> None:
        async with asyncio.timeout(5), pool.write():
            pass

    def use_in_a_thread() -> None:
        asyncio.run(use())

    async with pool.write():
        with pytest.raises(StoreError, match="another event loop"):
            await asyncio.to_thread(use_in_a_thread)
    await asyncio.to_thread(use_in_a_thread)
    await use()
    await pool.close()


async def test_caller_waits_for_a_writer_that_needs_the_event_loop(
    client: Client, database: SqliteDatabase
) -> None:
    """A worker or a client of the same process is one."""
    connection = sqlite3.connect(database.path, timeout=1)
    pool = SqlitePool(database.path, size=2, busy_timeout_seconds=1)
    writes = asyncio.Event()

    async def write() -> None:
        async with pool.write():
            writes.set()
            await asyncio.sleep(0.05)

    async with asyncio.TaskGroup() as group:
        group.create_task(write())
        await writes.wait()
        job = await client.enqueue(reply, Message("hi"), tenant="acme", connection=connection)
    connection.commit()
    connection.close()
    await pool.close()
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


async def test_file_that_is_no_database_is_reported_and_closed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    file = tmp_path / "notes.txt"
    file.write_text("These are notes and no database. " * 40)
    opened: list[sqlite3.Connection] = []
    connect: Any = sqlite3.connect

    def remember(*arguments: Any, **options: Any) -> sqlite3.Connection:
        opened.append(connect(*arguments, **options, check_same_thread=False))
        return opened[-1]

    monkeypatch.setattr(sqlite3, "connect", remember)
    async with Client.connect(f"sqlite:///{file}") as client:
        with pytest.raises(StoreError, match="not a database"):
            await client.migrate()
    _assert_closed(opened, count=1)


async def test_missing_tables_and_newer_schemas_are_reported(database: SqliteDatabase) -> None:
    async with Client.connect(database.url) as client:
        with pytest.raises(SchemaError, match="fairlane migrate"):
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


async def test_queue_operations_never_scan_the_backlog(
    database: SqliteDatabase, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A scan or a sort of it would make every round slower as the backlog grows."""
    statements: set[str] = set()
    connect: Any = sqlite3.connect

    def traced(*arguments: Any, **options: Any) -> sqlite3.Connection:
        connection: sqlite3.Connection = connect(*arguments, **options)
        connection.set_trace_callback(statements.add)
        return connection

    clock = ManualClock()
    store = open_store(database.url, Settings(), clock=clock)
    await store.migrate()
    await store.close()
    monkeypatch.setattr(sqlite3, "connect", traced)
    store = open_store(database.url, Settings(), clock=clock)
    submission = JobSubmission(tenant="acme", kind="reply", payload="{}", ordering_key="chat")
    submitted = await store.enqueue(submission)
    later = replace(submission, due_at=clock.now + timedelta(seconds=1), ordering_key=None)
    await store.enqueue(later)
    clock.advance(seconds=1)
    work = WorkFilter(lanes=[Lane.STANDARD], kinds=[[("reply", 1)]])
    assert len((await store.ready(work, room=2)).candidates) == 2
    job = await claim_one(store, submitted.job_id, rules={"acme": TenantRule(jobs=1)})
    assert job is not None
    assert await settle_one(store, job, Settlement(state=JobState.SUCCEEDED))
    await store.reclaim(limit=1)
    clock.advance(seconds=2)
    second = timedelta(seconds=1) / timedelta(days=1)
    expired = Retention(
        succeeded_days=second, failed_days=second, history_days=second, key_days=second
    )
    assert (await store.clean_up(expired, tenant=ALL)).succeeded == 1
    await store.close()
    monkeypatch.undo()

    connection = sqlite3.connect(database.path)
    plans = [
        (detail, sql)
        for sql in statements
        if sql.startswith(("SELECT", "UPDATE", "DELETE"))
        for *_, detail in connection.execute("EXPLAIN QUERY PLAN " + sql)
    ]
    connection.close()
    assert len(statements) > 8
    assert [
        plan for plan in plans if plan[0].startswith("SCAN") and plan[0] != "SCAN bounded"
    ] == []
    # There are never many running jobs, so those may be sorted.
    sorts = [sql for detail, sql in plans if detail == "USE TEMP B-TREE FOR ORDER BY"]
    assert [sql for sql in sorts if "state = 'running'" not in sql] == []


async def test_handler_stops_when_its_lease_ends_during_a_slow_renewal(
    database: SqliteDatabase,
) -> None:
    """Another worker may start the job at that moment, so running on would do the work twice."""
    jobs = JobRegistry()
    began, stopped = asyncio.Event(), asyncio.Event()

    @jobs.job("task", Message)
    async def task(context: JobContext, payload: Message) -> None:
        if began.is_set():
            return
        began.set()
        try:
            await asyncio.Event().wait()
        finally:
            stopped.set()

    lease = 0.5
    settings = Settings(poll_seconds=0.02, lease_seconds=lease, database_wait_seconds=5)
    async with Client.connect(database.url, settings=settings) as client:
        await client.migrate()
        async with running(client, jobs):
            submitted = await client.enqueue(task, Message("a"), tenant="acme")
            await began.wait()
            blocker = sqlite3.connect(database.path, isolation_level=None)
            blocker.execute("BEGIN IMMEDIATE")
            try:
                async with asyncio.timeout(3 * lease):  # The renewal itself waits for 5 seconds.
                    await stopped.wait()
            finally:
                blocker.close()
            job = await finished(client, submitted.job_id)
            assert (job.state, job.attempts) == (JobState.SUCCEEDED, 2)


async def test_refused_action_leaves_no_transaction_open(
    client: Client, database: SqliteDatabase
) -> None:
    job = await client.enqueue(reply, Message("hi"), tenant="acme")
    await client.store.claim([job.job_id], owner="w", lease_seconds=60)
    connection = sqlite3.connect(database.path)
    with pytest.raises(JobRunningError):
        await client.cancel(job.job_id, tenant="acme", actor="orla", connection=connection)
    assert not connection.in_transaction
    connection.close()


async def test_connection_that_commits_by_itself_is_refused(
    client: Client, database: SqliteDatabase
) -> None:
    connection = sqlite3.connect(database.path, autocommit=True)
    with pytest.raises(ConfigurationError, match="BEGIN"):
        await client.enqueue(reply, Message("hi"), tenant="acme", connection=connection)
    connection.close()


async def test_connection_that_opened_too_late_serves_the_next_caller() -> None:
    """A slow server would otherwise never renew a lease: each try began with a new connection."""
    opened: list[sqlite3.Connection] = []
    answers = threading.Event()

    def connect() -> sqlite3.Connection:
        assert answers.wait(10)
        opened.append(sqlite3.connect(":memory:", check_same_thread=False))
        return opened[-1]

    pool = BlockingPool(connect, size=2)

    async def use() -> None:
        async with pool.lend() as lent:
            await lent.call(lambda connection: connection.execute("SELECT 1"))

    late = asyncio.create_task(use())
    await asyncio.sleep(0)
    late.cancel()
    answers.set()
    with pytest.raises(asyncio.CancelledError):
        await late
    await use()
    await pool.close()
    _assert_closed(opened, count=1)


async def test_connection_at_work_while_its_pool_closes_is_closed_after_it() -> None:
    """Nobody would ever close it, and its file would stay in use."""
    opened, connect = _remembered_connections()
    pool = BlockingPool(connect, size=2)
    began, go_on = asyncio.Event(), asyncio.Event()

    async def work() -> None:
        async with pool.lend():
            began.set()
            await go_on.wait()

    working = asyncio.create_task(work())
    await began.wait()
    await pool.close()
    go_on.set()
    await working
    _assert_closed(opened, count=1)


async def test_closed_pool_refuses_to_lend_a_connection() -> None:
    opened, connect = _remembered_connections()
    pool = BlockingPool(connect, size=2)
    async with pool.lend():
        pass
    await pool.close()
    with pytest.raises(StoreError, match="client is closed"):
        async with pool.lend():
            pass
    await pool.close()
    _assert_closed(opened, count=1)


async def test_caller_waiting_when_the_pool_closes_is_refused() -> None:
    opened, connect = _remembered_connections()
    pool = BlockingPool(connect, size=2)
    began, release = asyncio.Event(), asyncio.Event()

    async def hold() -> None:
        async with pool.lend():
            began.set()
            await release.wait()

    async def wait_for_a_connection() -> None:
        async with pool.lend():
            pass

    holding = asyncio.create_task(hold())
    await began.wait()
    waiting = asyncio.create_task(wait_for_a_connection())
    await eventually(lambda: pool.gate.waiting == 1)
    await pool.close()
    release.set()
    await holding
    with pytest.raises(StoreError, match="client is closed"):
        await waiting
    _assert_closed(opened, count=1)
    assert pool.gate.in_use == 0


async def test_client_that_shares_a_pool_works_until_the_pool_closes(
    database: SqliteDatabase,
) -> None:
    pool = SqlitePool(database.path, size=2, busy_timeout_seconds=5)
    client = Client.connect(database.url, pool=pool)
    try:
        async with client:
            await client.migrate()
            submitted = await client.enqueue(reply, Message("a"), tenant="acme")
        assert await client.get(submitted.job_id, tenant="acme") is not None
        async with client:
            assert await client.get(submitted.job_id, tenant="acme") is not None
        await pool.close()
        with pytest.raises(StoreError, match="client is closed"):
            await client.get(submitted.job_id, tenant="acme")
        assert pool.gate.in_use == 0
    finally:
        await pool.close()
        await client.close()


async def test_every_connection_is_closed_when_the_closing_is_cancelled() -> None:
    opened, connect = _remembered_connections()
    pool = BlockingPool(connect, size=3)
    async with pool.lend(), pool.lend():
        pass
    closing = asyncio.create_task(pool.close())
    await asyncio.sleep(0)
    closing.cancel()
    with pytest.raises(asyncio.CancelledError):
        await closing
    _assert_closed(opened, count=2)


def _remembered_connections() -> tuple[list[sqlite3.Connection], Callable[[], sqlite3.Connection]]:
    opened: list[sqlite3.Connection] = []

    def connect() -> sqlite3.Connection:
        opened.append(sqlite3.connect(":memory:", check_same_thread=False))
        return opened[-1]

    return opened, connect


def _assert_closed(connections: list[sqlite3.Connection], *, count: int) -> None:
    assert len(connections) == count
    for connection in connections:
        with pytest.raises(sqlite3.ProgrammingError, match="closed"):
            connection.execute("SELECT 1")
