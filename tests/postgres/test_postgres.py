"""Behaviour that only the PostgreSQL backend has."""

import asyncio
import time
from collections.abc import AsyncIterator
from contextlib import suppress
from dataclasses import dataclass
from typing import Any
from uuid import UUID

import asyncpg
import pytest
import pytest_asyncio

from fairlane import Client, JobContext, JobRegistry, JobState, Settings
from fairlane.errors import ConfigurationError, StoreError
from support.jobs import Message, registry, reply
from support.postgres import PostgresDatabase
from support.workers import eventually, finished, running

BLOCKED = 20
# Nothing here depends on polling, so a lost notification shows as a timeout.
NO_POLLING = Settings(poll_seconds=60, pool_size=2)


@pytest_asyncio.fixture
async def pool(database: PostgresDatabase) -> AsyncIterator[Any]:
    """A pool the application owns."""
    async with asyncpg.create_pool(database.url, min_size=0, max_size=2) as owned:
        yield owned


@pytest_asyncio.fixture
async def worker_client(database: PostgresDatabase, pool: Any) -> AsyncIterator[Client]:
    async with Client.connect(database.url, pool=pool, settings=NO_POLLING) as client:
        await client.migrate()
        yield client


async def test_commit_wakes_another_process_and_rollback_does_not(
    client: Client, worker_client: Client, database: PostgresDatabase
) -> None:
    async with running(worker_client, registry):
        rolled_back = await database.begin()
        ghost = await client.enqueue(
            reply, Message("a"), tenant="acme", connection=rolled_back.connection
        )
        await rolled_back.rollback()
        await rolled_back.close()
        committed = await database.begin()
        real = await client.enqueue(
            reply, Message("b"), tenant="acme", connection=committed.connection
        )
        assert await client.get(real.job_id, tenant="acme") is None
        await committed.commit()
        await committed.close()
        assert (await finished(client, real.job_id)).state is JobState.SUCCEEDED
    assert await client.get(ghost.job_id, tenant="acme") is None


async def test_listener_finds_work_committed_while_it_was_away(
    client: Client, worker_client: Client, database: PostgresDatabase
) -> None:
    async with running(worker_client, registry):
        first = await client.enqueue(reply, Message("a"), tenant="acme")
        await finished(client, first.job_id)
        await database.rows(
            "SELECT pg_terminate_backend(pid) FROM pg_stat_activity"
            " WHERE query LIKE 'LISTEN %'"
            " AND application_name = current_setting('application_name')"
            " AND pid <> pg_backend_pid()"
        )
        second = await client.enqueue(reply, Message("b"), tenant="acme")
        assert (await finished(client, second.job_id)).state is JobState.SUCCEEDED


def keep_the_event_loop_busy() -> None:
    time.sleep(0.05)


@pytest.mark.parametrize("turns", range(4))
async def test_connection_that_the_server_ends_is_an_outage_at_every_moment(
    database: PostgresDatabase, turns: int
) -> None:
    settings = Settings(pool_size=2)
    async with Client.connect(database.url, settings=settings) as client:
        await client.migrate()
        await database.rows(
            "SELECT pg_terminate_backend(pid) FROM pg_stat_activity"
            " WHERE application_name = current_setting('application_name')"
            " AND pid <> pg_backend_pid()"
        )
        keep_the_event_loop_busy()  # It has not seen yet that the connection ended.
        for _ in range(turns):  # What it has seen by now differs from turn to turn.
            await asyncio.sleep(0)
        with suppress(StoreError):
            await client.workers()
        assert not await client.workers()


async def test_id_read_with_asyncpg_reaches_the_handler(worker_client: Client, pool: Any) -> None:
    jobs = JobRegistry()
    received: list[UUID] = []

    @dataclass
    class Order:
        id: UUID

    @jobs.job("ship", Order)
    async def ship(context: JobContext, order: Order) -> UUID:
        received.append(order.id)
        returned: UUID = await pool.fetchval("SELECT $1::uuid", order.id)
        return returned

    order_id = await pool.fetchval("SELECT gen_random_uuid()")
    async with running(worker_client, jobs):
        submitted = await worker_client.enqueue(ship, Order(order_id), tenant="acme")
        job = await finished(worker_client, submitted.job_id)
    assert received == [order_id]
    assert ship.results.decode(job.outcome.result or "") == order_id


async def test_blocked_handlers_hold_no_connection(worker_client: Client, pool: Any) -> None:
    jobs = JobRegistry()
    arrived = 0
    release = asyncio.Event()

    @jobs.reads("answer")
    async def answer(connection: Any) -> int:
        value: int = await connection.fetchval("SELECT 42")
        return value

    @jobs.job("call-out", Message)
    async def call_out(context: JobContext, payload: Message) -> int:
        nonlocal arrived
        value = await context.read(answer)
        arrived += 1
        await release.wait()
        return value

    async with running(worker_client, jobs, jobs_at_once=BLOCKED):
        submitted = [
            await worker_client.enqueue(call_out, Message("a"), tenant="acme")
            for _ in range(BLOCKED)
        ]
        await eventually(lambda: arrived == BLOCKED)
        await eventually(lambda: pool.get_idle_size() == pool.get_size())
        assert await pool.fetchval("SELECT 1", timeout=1) == 1
        idle_in_transaction = await pool.fetchval(
            "SELECT COUNT(*) FROM pg_stat_activity"
            " WHERE application_name = current_setting('application_name')"
            " AND state = 'idle in transaction'"
        )
        assert idle_in_transaction == 0
        release.set()
        for job in submitted:
            assert (await finished(worker_client, job.job_id)).state is JobState.SUCCEEDED


async def test_connection_without_a_transaction_is_refused(client: Client, pool: Any) -> None:
    async with pool.acquire() as connection:
        with pytest.raises(ConfigurationError, match="transaction"):
            await client.enqueue(reply, Message("a"), tenant="acme", connection=connection)


async def test_claiming_reads_through_indexes(
    client: Client, database: PostgresDatabase, pool: Any
) -> None:
    for _ in range(50):
        await client.enqueue(reply, Message("a"), tenant="acme", ordering_key="chat")
    async with pool.acquire() as connection, connection.transaction():
        await connection.execute("SET LOCAL enable_seqscan = off")
        plan = await connection.fetch(
            "EXPLAIN SELECT id FROM fairlane_jobs WHERE state = 'waiting' AND lane = 'standard'"
            " AND tenant = 'acme' ORDER BY priority DESC, sequence LIMIT 8"
        )
    text = "\n".join(row[0] for row in plan)
    assert "fairlane_jobs_urgent" in text
    assert "Sort" not in text


async def test_session_that_an_operation_changed_is_clean_for_the_next(
    client: Client, database: PostgresDatabase
) -> None:
    jobs = JobRegistry()

    @jobs.writes("change-session")
    async def change(connection: Any) -> None:
        await connection.execute("SET statement_timeout = '1s'")
        await connection.execute("SELECT pg_advisory_lock(7)")

    @jobs.job("change", Message)
    async def change_session(context: JobContext, payload: Message) -> None:
        await context.write(change)

    async with running(client, jobs):
        submitted = await client.enqueue(change_session, Message("a"), tenant="acme")
        assert (await finished(client, submitted.job_id)).state is JobState.SUCCEEDED
    left = await database.rows(
        "SELECT 1 FROM pg_locks l JOIN pg_stat_activity a USING (pid)"
        " WHERE l.locktype = 'advisory'"
        " AND a.application_name = current_setting('application_name')"
    )
    assert left == []
