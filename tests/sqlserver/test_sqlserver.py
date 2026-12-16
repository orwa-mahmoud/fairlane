"""Behaviour that only the SQL Server backend has."""

import asyncio
from collections.abc import AsyncIterator
from typing import Any

import pytest
import pytest_asyncio

from fairlane import Client, JobContext, JobRegistry, JobState, Settings
from fairlane.domain.jobs.ports import JobStore
from fairlane.errors import StoreError
from fairlane.infrastructure.persistence.sqlserver import SqlServerPool, _begin
from support.jobs import Message, reply
from support.sqlserver import SqlServerDatabase
from support.workers import eventually, finished, role, running

BLOCKED = 20


@pytest_asyncio.fixture
async def pool(database: SqlServerDatabase) -> AsyncIterator[SqlServerPool]:
    owned = SqlServerPool(database.url, size=2, wait_seconds=10)
    yield owned
    await owned.close()


@pytest.mark.parametrize("versioned", [False, True])
async def test_claims_pass_over_locked_jobs_with_and_without_row_versions(
    client: Client, store: JobStore, database: SqlServerDatabase, versioned: bool
) -> None:
    setting = "ON" if versioned else "OFF"
    await database.rows(
        f"ALTER DATABASE [{database.name}] SET READ_COMMITTED_SNAPSHOT {setting}"
        " WITH ROLLBACK IMMEDIATE"
    )
    first = await client.enqueue(reply, Message("a"), tenant="acme")
    second = await client.enqueue(reply, Message("b"), tenant="globex")
    locker = await database.begin()
    with locker.connection.cursor() as cursor:
        cursor.execute(
            "SELECT id FROM fairlane_jobs WITH (UPDLOCK, ROWLOCK) WHERE id = ?", first.job_id
        )
    async with asyncio.timeout(2):
        assert await store.claim(first.job_id, owner="w", lease_seconds=30) is None
        assert await store.claim(second.job_id, owner="w", lease_seconds=30) is not None
    await locker.rollback()
    await locker.close()


async def test_lost_connection_is_replaced_without_an_open_transaction(
    database: SqlServerDatabase, pool: SqlServerPool
) -> None:
    async with Client.connect(database.url, pool=pool) as client:
        await client.migrate()
        async with pool.lend() as lent:
            session = await lent.call(lambda c: c.cursor().execute("SELECT @@SPID").fetchval())
        await database.rows(f"KILL {int(session)}")
        with pytest.raises(StoreError):
            await client.enqueue(reply, Message("a"), tenant="acme")
        submitted = await client.enqueue(reply, Message("b"), tenant="acme")
        assert await client.get(submitted.job_id, tenant="acme") is not None


async def test_transactions_do_not_nest(pool: SqlServerPool) -> None:
    """One commit must be enough, or a borrowed connection would keep its locks."""

    def depth(connection: Any) -> int:
        with connection.cursor() as cursor:
            return int(cursor.execute("SELECT @@TRANCOUNT").fetchval())

    async with pool.transaction(_begin) as lent:
        assert await lent.call(depth) == 1
    async with pool.lend() as lent:
        assert await lent.call(depth) == 0


async def test_blocked_handlers_hold_no_connection(
    database: SqlServerDatabase, pool: SqlServerPool
) -> None:
    jobs = JobRegistry()
    arrived = 0
    release = asyncio.Event()

    @jobs.reads("answer")
    def answer(connection: Any) -> int:
        with connection.cursor() as cursor:
            return int(cursor.execute("SELECT 42").fetchval())

    @jobs.job("call-out", Message)
    async def call_out(context: JobContext, payload: Message) -> int:
        nonlocal arrived
        value = await context.read(answer)
        arrived += 1
        await release.wait()
        return value

    settings = Settings(poll_seconds=0.1)
    async with Client.connect(database.url, pool=pool, settings=settings) as client:
        await client.migrate()
        async with running(client, jobs, role=role(tasks=BLOCKED)):
            submitted = [
                await client.enqueue(call_out, Message("a"), tenant="acme") for _ in range(BLOCKED)
            ]
            await eventually(lambda: arrived == BLOCKED)
            await eventually(lambda: pool.in_use == 0)
            release.set()
            for job in submitted:
                assert (await finished(client, job.job_id)).state is JobState.SUCCEEDED
