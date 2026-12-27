"""A command line worker and an application wake each other through the same Redis namespace."""

import asyncio
from collections.abc import AsyncIterator
from uuid import uuid4

import pytest
import pytest_asyncio
from redis.asyncio import Redis

from fairlane import Client, JobState, Settings
from support.databases import Database
from support.jobs import Message, reply
from support.operator import Operator
from support.workers import DEADLINE_SECONDS, finished, until

pytestmark = pytest.mark.redis

NO_POLLING = Settings(poll_seconds=60)
REPLY_JOBS = "support.jobs:registry"
WORKER_NAME = "cli-worker"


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


async def _started_worker(
    operator: Operator, producer: Client, redis_url: str, namespace: str
) -> asyncio.subprocess.Process:
    process = await operator.start("worker", REPLY_JOBS, "--name", WORKER_NAME)
    assert process.stderr is not None
    async with asyncio.timeout(DEADLINE_SECONDS):
        assert b"cli-worker is running" in await process.stderr.readline()

    async def listed() -> bool:
        return any(worker.report.name == WORKER_NAME for worker in await producer.workers())

    await until(listed)
    first_seen = next(
        worker.seen_at for worker in await producer.workers() if worker.report.name == WORKER_NAME
    )
    redis = Redis.from_url(redis_url)
    try:
        channel = f"fairlane:{namespace}:work"

        async def listening() -> bool:
            ((_, subscribers),) = await redis.pubsub_numsub(channel)
            return subscribers >= 1

        await until(listening)
    finally:
        await redis.aclose()

    async def looked_after_listening() -> bool:
        return any(
            worker.report.name == WORKER_NAME and worker.seen_at > first_seen
            for worker in await producer.workers()
        )

    # The next report is after the worker has subscribed and looked at the empty queue.
    await until(looked_after_listening)
    return process


async def _stop(process: asyncio.subprocess.Process) -> None:
    if process.returncode is None:
        process.kill()
    await process.communicate()


def _command_line_worker(database: Database, redis_url: str, namespace: str) -> Operator:
    return Operator(
        database.url,
        FAIRLANE_REDIS_URL=redis_url,
        FAIRLANE_REDIS_NAMESPACE=namespace,
        FAIRLANE_POLL_SECONDS="60",
        FAIRLANE_REPORT_SECONDS="1",
    )


async def test_application_wakes_a_command_line_worker_with_the_same_namespace(
    producer: Client, database: Database, redis_url: str, namespace: str
) -> None:
    process = await _started_worker(
        _command_line_worker(database, redis_url, namespace), producer, redis_url, namespace
    )
    try:
        for _ in range(2):
            submitted = await producer.enqueue(reply, Message("a"), tenant="acme")
            job = await finished(producer, submitted.job_id)
            assert job.state is JobState.SUCCEEDED
    finally:
        await _stop(process)


@pytest.mark.engine("sqlite", "mysql", "sqlserver")
async def test_command_line_worker_is_not_woken_by_another_namespace(
    producer: Client, database: Database, redis_url: str
) -> None:
    """PostgreSQL wakes its workers itself, whatever their Redis namespace."""
    other = f"other-{uuid4().hex}"
    process = await _started_worker(
        _command_line_worker(database, redis_url, other), producer, redis_url, other
    )
    try:
        missed = await producer.enqueue(reply, Message("b"), tenant="acme")
        with pytest.raises(TimeoutError):
            await producer.wait(missed.job_id, tenant="acme", timeout_seconds=2)
        job = await producer.get(missed.job_id, tenant="acme")
        assert job is not None
        assert job.state is JobState.WAITING
    finally:
        await _stop(process)
