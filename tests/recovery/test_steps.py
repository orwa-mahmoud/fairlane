"""A step name belongs to one call in an attempt."""

import asyncio
from collections.abc import AsyncIterator, Awaitable, Callable

import pytest_asyncio

from fairlane import Client, JobContext, JobRegistry, JobState, RetryPolicy, Settings
from fairlane.domain.jobs.registration import JobDefinition
from fairlane.errors import ConfigurationError, EffectNotAppliedError
from support.databases import Database, SqliteDatabase
from support.jobs import Message
from support.workers import finished, running

AT_ONCE = RetryPolicy(first_delay_seconds=0)
type Handler = Callable[[JobContext], Awaitable[None]]


@pytest_asyncio.fixture
async def client(database: Database) -> AsyncIterator[Client]:
    wait = 0.05 if isinstance(database, SqliteDatabase) else 5
    settings = Settings(poll_seconds=0.02, lease_seconds=0.5, database_wait_seconds=wait)
    async with Client.connect(database.url, settings=settings) as connected:
        await connected.migrate()
        yield connected


def define(
    jobs: JobRegistry, handler: Handler, *, attempts: int = 3
) -> JobDefinition[Message, None]:
    @jobs.job("task", Message, max_attempts=attempts, retry=AT_ONCE)
    async def task(context: JobContext, payload: Message) -> None:
        await handler(context)

    return task


async def test_a_loop_that_reuses_a_step_name_fails_at_the_second_step(client: Client) -> None:
    jobs = JobRegistry()
    sent: list[int] = []

    async def send() -> None:
        sent.append(1)

    async def handler(context: JobContext) -> None:
        for _ in range(3):
            await context.step("mail", send, repeatable=False)

    task = define(jobs, handler)
    async with running(client, jobs):
        submitted = await client.enqueue(task, Message("a"), tenant="acme")
        job = await finished(client, submitted.job_id)
    assert sent == [1]
    assert (job.state, job.attempts, job.outcome.error) == (
        JobState.FAILED,
        1,
        "ConfigurationError",
    )


async def test_two_steps_with_one_name_at_the_same_time_are_refused(client: Client) -> None:
    jobs = JobRegistry()
    started = asyncio.Event()
    release = asyncio.Event()
    ran: list[str] = []

    async def first() -> str:
        started.set()
        await release.wait()
        ran.append("first")
        return "first"

    async def second() -> str:
        ran.append("second")
        return "second"

    async def handler(context: JobContext) -> None:
        one = asyncio.create_task(context.step("mail", first))
        await started.wait()
        try:
            await context.step("mail", second)
        finally:
            release.set()
            await one

    task = define(jobs, handler, attempts=1)
    async with running(client, jobs):
        submitted = await client.enqueue(task, Message("a"), tenant="acme")
        job = await finished(client, submitted.job_id)
    assert ran == ["first"]
    assert job.state is JobState.FAILED
    assert job.outcome.error == "ConfigurationError"


async def test_a_retried_job_still_skips_its_finished_steps(client: Client) -> None:
    jobs = JobRegistry()
    downloads = 0
    stores = 0

    async def download() -> str:
        nonlocal downloads
        downloads += 1
        return "rows"

    async def store() -> str:
        nonlocal stores
        stores += 1
        if stores == 1:
            raise RuntimeError
        return "saved"

    async def handler(context: JobContext) -> None:
        await context.step("download", download)
        await context.step("store", store)

    task = define(jobs, handler)
    async with running(client, jobs):
        submitted = await client.enqueue(task, Message("a"), tenant="acme")
        job = await finished(client, submitted.job_id)
    assert (job.state, job.attempts) == (JobState.SUCCEEDED, 2)
    assert (downloads, stores) == (1, 2)


async def test_an_unfinished_step_can_be_tried_again_in_the_same_attempt(client: Client) -> None:
    jobs = JobRegistry()
    tries = 0

    async def download() -> str:
        nonlocal tries
        tries += 1
        if tries == 1:
            raise ConnectionError("busy")
        return "rows"

    async def handler(context: JobContext) -> None:
        try:
            await context.step("download", download)
        except ConnectionError:
            assert await context.step("download", download) == "rows"

    task = define(jobs, handler, attempts=1)
    async with running(client, jobs):
        submitted = await client.enqueue(task, Message("a"), tenant="acme")
        job = await finished(client, submitted.job_id)
    assert (job.state, tries) == (JobState.SUCCEEDED, 2)


async def test_a_cleared_unrepeatable_step_can_be_tried_again_in_the_same_attempt(
    client: Client,
) -> None:
    jobs = JobRegistry()
    tries = 0

    async def send() -> str:
        nonlocal tries
        tries += 1
        if tries == 1:
            raise EffectNotAppliedError("connection refused")
        return "sent"

    async def handler(context: JobContext) -> None:
        try:
            await context.step("send", send, repeatable=False)
        except EffectNotAppliedError:
            assert await context.step("send", send, repeatable=False) == "sent"

    task = define(jobs, handler, attempts=1)
    async with running(client, jobs):
        submitted = await client.enqueue(task, Message("a"), tenant="acme")
        job = await finished(client, submitted.job_id)
    assert (job.state, tries) == (JobState.SUCCEEDED, 2)


async def test_a_reused_name_after_an_unrepeatable_step_fails_the_job(client: Client) -> None:
    jobs = JobRegistry()
    sent = 0

    async def send() -> None:
        nonlocal sent
        sent += 1

    async def handler(context: JobContext) -> None:
        await context.step("send", send, repeatable=False)
        await context.step("send", send, repeatable=False)

    task = define(jobs, handler)
    async with running(client, jobs):
        submitted = await client.enqueue(task, Message("a"), tenant="acme")
        job = await finished(client, submitted.job_id)
    assert sent == 1
    assert (job.state, job.attempts) == (JobState.FAILED, 1)
    assert job.outcome.error == "ConfigurationError"


async def test_the_handler_sees_why_a_reused_step_name_was_refused(client: Client) -> None:
    jobs = JobRegistry()
    refusals: list[ConfigurationError] = []

    async def send() -> str:
        return "sent"

    async def handler(context: JobContext) -> None:
        await context.step("mail", send)
        try:
            await context.step("mail", send)
        except ConfigurationError as exc:
            refusals.append(exc)
            raise

    task = define(jobs, handler, attempts=1)
    async with running(client, jobs):
        submitted = await client.enqueue(task, Message("a"), tenant="acme")
        await finished(client, submitted.job_id)
    assert len(refusals) == 1
    assert "mail" in str(refusals[0])
