"""Behaviour that only the PostgreSQL backend has."""

import asyncio
import time
from collections.abc import AsyncIterator
from contextlib import suppress
from dataclasses import dataclass
from typing import Any
from urllib.parse import urlsplit, urlunsplit
from uuid import UUID, uuid4

import asyncpg
import pytest
import pytest_asyncio

from fairlane import ALL, Client, JobContext, JobRegistry, JobState, Resolution, Settings
from fairlane.errors import (
    ConfigurationError,
    StoreBusyError,
    StoreError,
    UncertainOutcomeError,
)
from fairlane.infrastructure.persistence.postgres import PostgresPool
from fairlane.infrastructure.persistence.silent_server import SILENT_SECONDS
from support.jobs import Message, registry, reply
from support.postgres import PostgresDatabase
from support.sockets import longest_silence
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


async def test_operator_in_another_process_is_heard_at_once(
    client: Client, worker_client: Client
) -> None:
    """A running job stops, and the next job of its ordering key follows an uncertain one."""
    jobs = JobRegistry()
    started = asyncio.Event()

    @jobs.job("talk", Message)
    async def talk(context: JobContext, payload: Message) -> None:
        if payload.text == "unsure":
            raise UncertainOutcomeError("the bank did not answer")
        if payload.text == "long":
            started.set()
            await asyncio.Event().wait()

    async with running(worker_client, jobs):
        unsure, long, last = [
            await client.enqueue(talk, Message(text), tenant="acme", ordering_key="chat")
            for text in ("unsure", "long", "last")
        ]
        job = await finished(client, unsure.job_id)
        await client.resolve(job, Resolution.SUCCEEDED, actor="orla")
        async with asyncio.timeout(5):
            await started.wait()
        await client.cancel(long.job_id, tenant="acme", actor="orla")
        assert (await finished(client, long.job_id)).state is JobState.CANCELLED
        assert (await finished(client, last.job_id)).state is JobState.SUCCEEDED


async def test_connection_to_a_server_that_vanished_ends_soon(database: PostgresDatabase) -> None:
    """In a failover the former server closes nothing, and a worker would wait for it."""
    pool = PostgresPool(database.url, size=2, wait_seconds=5)
    async with pool.lend() as connection:
        assert longest_silence(connection) == SILENT_SECONDS
    await pool.close()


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


async def test_page_stays_fast_when_it_is_read_again_and_again(
    worker_client: Client, database: PostgresDatabase, pool: Any
) -> None:
    """After a few runs PostgreSQL keeps one plan for all values that a statement is given."""
    jobs = 20_000
    await worker_client.enqueue(reply, Message("a"), tenant="acme")
    columns = ", ".join(
        row[0]
        for row in await database.rows(
            "SELECT column_name FROM information_schema.columns WHERE table_name = 'fairlane_jobs'"
            " AND table_schema = current_schema() AND column_name NOT IN ('id', 'sequence')"
        )
    )
    copied = ("SELECT md5(number::text), ", columns, " FROM fairlane_jobs, generate_series(1, $1)")
    insert = "".join(("INSERT INTO fairlane_jobs (id, ", columns, ") ", *copied, " number"))
    await pool.execute(insert, jobs)
    await pool.execute("UPDATE fairlane_jobs SET state = 'succeeded'")
    await pool.execute("VACUUM ANALYZE fairlane_jobs")

    async def entries_read() -> int:
        async with pool.acquire() as one, pool.acquire() as other:
            for connection in (one, other):
                await connection.execute("SELECT pg_stat_force_next_flush()")
        read: int = await pool.fetchval(
            "SELECT SUM(idx_tup_read) FROM pg_stat_user_indexes WHERE relname = 'fairlane_jobs'"
            " AND schemaname = current_schema()"
        )
        return read

    for _ in range(10):
        await worker_client.page(tenant=ALL, limit=10)
    before = await entries_read()
    page = await worker_client.page(tenant=ALL, limit=10)
    assert len(page.jobs) == 10
    # It counts no more than 10,000 jobs, and passes none twice.
    assert await entries_read() - before < jobs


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


async def test_client_and_worker_leave_a_server_that_takes_no_writes(
    client: Client, database: PostgresDatabase
) -> None:
    """After a failover, connections to the former server stay open and refuse every write."""
    user = f"fairlane_app_{uuid4().hex}"
    url = await database.create_user(user)
    connection = await asyncpg.connect(database.url)
    try:
        # What a user is set to counts for the connections that it opens from then on.
        await connection.execute(f"ALTER ROLE {user} SET default_transaction_read_only = on")
        settings = Settings(poll_seconds=0.05, pool_size=2)
        async with Client.connect(url, settings=settings) as app, running(app, registry):
            with pytest.raises(StoreError, match="takes no writes"):
                await app.enqueue(reply, Message("a"), tenant="acme")
            await connection.execute(f"ALTER ROLE {user} RESET default_transaction_read_only")
            waiting = await client.enqueue(reply, Message("b"), tenant="acme")
            assert (await finished(client, waiting.job_id)).state is JobState.SUCCEEDED
            await app.enqueue(reply, Message("c"), tenant="acme")
    finally:
        await connection.close()
        await database.drop_user(user)


@pytest.mark.parametrize("wrong", ["password", "database"])
async def test_refused_connection_says_what_to_check_in_the_url(
    database: PostgresDatabase, wrong: str
) -> None:
    parts = urlsplit(database.url)
    host = parts.netloc.rpartition("@")[2]
    changed = {
        "password": parts._replace(netloc=f"nobody:wrong@{host}"),
        "database": parts._replace(path="/fairlane_no_such_database"),
    }
    async with Client.connect(urlunsplit(changed[wrong])) as client:
        with pytest.raises(StoreError, match=wrong):
            await client.check_schema()


async def test_server_that_is_still_starting_is_busy() -> None:
    """Services that start together find the database before it takes connections."""

    async def answer(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        await reader.read(1024)
        writer.write(b"N")  # No encryption. The driver then introduces itself.
        await reader.read(1024)
        fields = b"SFATAL\0VFATAL\0C57P03\0Mthe database system is starting up\0\0"
        writer.write(b"E" + (len(fields) + 4).to_bytes(4) + fields)
        await writer.drain()
        writer.close()

    async with await asyncio.start_server(answer, "127.0.0.1", 0) as server:
        port = server.sockets[0].getsockname()[1]
        async with Client.connect(f"postgresql://user:secret@127.0.0.1:{port}/app") as client:
            with pytest.raises(StoreBusyError):
                await client.check_schema()
