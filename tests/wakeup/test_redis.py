"""Wake-ups through a real Redis server, on the selected database."""

import asyncio
from collections.abc import AsyncIterator
from urllib.parse import urlsplit
from uuid import uuid4

import pytest
import pytest_asyncio

from fairlane import Client, JobState, Settings
from support.databases import Database
from support.jobs import Message, registry, reply
from support.proxy import Proxy, proxy_to
from support.workers import eventually, finished, running

pytestmark = pytest.mark.redis

# Nothing is found by polling within a test, so each start below was caused by a hint.
NO_POLLING = Settings(poll_seconds=60)


@pytest.fixture
def namespace() -> str:
    return f"test-{uuid4().hex}"


@pytest_asyncio.fixture
async def producer(database: Database, redis_url: str, namespace: str) -> AsyncIterator[Client]:
    async with Client.connect(
        database.url, redis_url=redis_url, redis_namespace=namespace, settings=NO_POLLING
    ) as client:
        await client.migrate()
        yield client


@pytest_asyncio.fixture
async def proxy(redis_url: str) -> AsyncIterator[Proxy]:
    parts = urlsplit(redis_url)
    async with proxy_to(parts.hostname or "localhost", parts.port or 6379) as relay:
        yield relay


@pytest_asyncio.fixture
async def consumer(
    producer: Client, database: Database, redis_url: str, namespace: str, proxy: Proxy
) -> AsyncIterator[Client]:
    """A worker's client in another process, reaching Redis through the proxy."""
    parts = urlsplit(redis_url)
    login = f"{parts.netloc.rpartition('@')[0]}@" if "@" in parts.netloc else ""
    url = parts._replace(netloc=f"{login}127.0.0.1:{proxy.port}").geturl()
    async with Client.connect(
        database.url, redis_url=url, redis_namespace=namespace, settings=NO_POLLING
    ) as client:
        yield client


async def test_commit_wakes_another_process(producer: Client, consumer: Client) -> None:
    async with running(consumer, registry):
        for _ in range(3):
            submitted = await producer.enqueue(reply, Message("a"), tenant="acme")
            assert (await finished(producer, submitted.job_id)).state is JobState.SUCCEEDED


async def test_caller_transaction_wakes_only_after_its_commit(
    producer: Client, consumer: Client, database: Database
) -> None:
    async with running(consumer, registry):
        undone = await database.begin()
        ghost = await producer.enqueue(
            reply, Message("a"), tenant="acme", connection=undone.connection
        )
        await undone.rollback()
        await undone.close()
        kept = await database.begin()
        real = await producer.enqueue(
            reply, Message("b"), tenant="acme", connection=kept.connection
        )
        await kept.commit()
        await kept.close()
        producer.wake()
        assert (await finished(producer, real.job_id)).state is JobState.SUCCEEDED
    assert await producer.get(ghost.job_id, tenant="acme") is None


async def test_work_submitted_during_an_outage_starts_on_reconnect(
    producer: Client, consumer: Client, proxy: Proxy
) -> None:
    assert consumer.transport is not None
    transport = consumer.transport
    async with running(consumer, registry):
        first = await producer.enqueue(reply, Message("a"), tenant="acme")
        await finished(producer, first.job_id)
        proxy.cut()
        await eventually(lambda: transport.degraded)
        missed = await producer.enqueue(reply, Message("b"), tenant="acme")
        proxy.restore()
        job = await finished(producer, missed.job_id)
        assert (job.state, job.attempts) == (JobState.SUCCEEDED, 1)
        # PostgreSQL can start the job through its own notification before Redis is back.
        await eventually(lambda: not transport.degraded)


async def test_repeated_hints_run_a_job_once(producer: Client, consumer: Client) -> None:
    async with running(consumer, registry), running(consumer, registry):
        submitted = await producer.enqueue(reply, Message("a"), tenant="acme")
        for _ in range(50):
            producer.wake()
        job = await finished(producer, submitted.job_id)
    assert job.attempts == 1
    assert len(await producer.history(job.id, tenant="acme")) == 1


@pytest.mark.engine("sqlite", "sqlserver")
def test_client_wakes_workers_from_one_event_loop_after_another(
    database: Database, redis_url: str, namespace: str
) -> None:
    """For example a script with several calls of asyncio.run."""

    def connect() -> Client:
        return Client.connect(
            database.url, redis_url=redis_url, redis_namespace=namespace, settings=NO_POLLING
        )

    client = connect()

    async def submit() -> None:
        await client.migrate()
        async with connect() as elsewhere, running(elsewhere, registry):
            for _ in range(3):
                submitted = await client.enqueue(reply, Message("a"), tenant="acme")
                assert (await finished(client, submitted.job_id)).state is JobState.SUCCEEDED

    for _ in range(3):
        asyncio.run(submit())
    asyncio.run(client.close())
