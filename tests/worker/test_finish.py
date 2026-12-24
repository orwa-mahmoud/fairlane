"""A handler can end its job in the transaction that makes its change."""

import asyncio
from contextlib import suppress
from typing import Any

import pytest

from fairlane import Client, JobContext, JobEvent, JobRegistry, JobState, RetryPolicy
from fairlane.domain.events import AttemptEnded, WorkerEvent
from fairlane.errors import ConfigurationError, FairlaneError, StoreError
from support.databases import Database
from support.effects import add_effect, create_effects, effects
from support.jobs import Message
from support.workers import finished, running

AT_ONCE = RetryPolicy(first_delay_seconds=0)


async def test_the_change_and_the_end_are_stored_together(
    client: Client, database: Database
) -> None:
    jobs = JobRegistry()
    add = jobs.writes("add-effect")(add_effect)
    after = asyncio.Event()

    @jobs.job("pay", Message, retry=AT_ONCE)
    async def pay(context: JobContext, payload: Message) -> None:
        await context.finish(add, context.job_id)
        after.set()
        raise RuntimeError("something small after the end")

    await create_effects(database)
    async with running(client, jobs):
        job = await client.enqueue(pay, Message("a"), tenant="acme")
        ended = await finished(client, job.job_id)
        await asyncio.wait_for(after.wait(), 10)
    assert (ended.state, ended.attempts) == (JobState.SUCCEEDED, 1)
    assert await effects(database) == [job.job_id]
    events = [entry.event for entry in await client.history(job.job_id, tenant="acme")]
    assert events == [JobEvent.SUCCEEDED]


async def test_a_second_end_is_refused_and_the_first_one_stays(
    client: Client, database: Database
) -> None:
    jobs = JobRegistry()
    add = jobs.writes("add-effect")(add_effect)
    outcomes: list[JobEvent] = []
    refusals: list[FairlaneError] = []
    went_on: list[str] = []

    def note(event: WorkerEvent) -> None:
        if isinstance(event, AttemptEnded):
            outcomes.append(event.outcome)

    @jobs.job("pay", Message, retry=AT_ONCE)
    async def pay(context: JobContext, payload: Message) -> None:
        await context.finish(add, context.job_id)
        try:
            await context.finish(add, context.job_id)
        except FairlaneError as exc:
            refusals.append(exc)
        await asyncio.sleep(0)
        went_on.append(context.job_id)

    await create_effects(database)
    async with running(client, jobs, observers=[note]):
        job = await client.enqueue(pay, Message("a"), tenant="acme")
        await finished(client, job.job_id)
    assert await effects(database) == [job.job_id]
    assert outcomes == [JobEvent.SUCCEEDED]
    assert [type(refusal) for refusal in refusals] == [ConfigurationError]
    assert went_on == [job.job_id]


async def test_a_lost_answer_does_not_repeat_the_change(
    client: Client, database: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    jobs = JobRegistry()
    add = jobs.writes("add-effect")(add_effect)
    finish = client.store.finish

    async def finish_unheard(*arguments: Any, **keywords: Any) -> None:
        await finish(*arguments, **keywords)
        raise StoreError("The connection broke during the commit.")

    monkeypatch.setattr(client.store, "finish", finish_unheard)

    @jobs.job("pay", Message, retry=AT_ONCE)
    async def pay(context: JobContext, payload: Message) -> None:
        await context.finish(add, context.job_id)

    await create_effects(database)
    async with running(client, jobs):
        job = await client.enqueue(pay, Message("a"), tenant="acme")
        await finished(client, job.job_id)
    ended = await client.get(job.job_id, tenant="acme")
    assert ended is not None
    assert (ended.state, ended.attempts) == (JobState.SUCCEEDED, 1)
    assert await effects(database) == [job.job_id]


async def test_a_worker_that_lost_the_job_changes_nothing(
    client: Client, database: Database
) -> None:
    jobs = JobRegistry()
    add = jobs.writes("add-effect")(add_effect)
    started = asyncio.Event()
    go_on = asyncio.Event()

    @jobs.job("pay", Message, retry=AT_ONCE)
    async def pay(context: JobContext, payload: Message) -> None:
        if context.attempt == 1:
            started.set()
            await go_on.wait()
        await context.finish(add, context.job_id)

    await create_effects(database)
    async with running(client, jobs):
        job = await client.enqueue(pay, Message("a"), tenant="acme")
        await asyncio.wait_for(started.wait(), 10)
        # Another worker takes the job over, as it does when this one was silent for too long.
        transaction = await database.begin()
        await transaction.run("UPDATE fairlane_jobs SET lease_owner = 'another worker'")
        await transaction.commit()
        await transaction.close()
        go_on.set()
    # The worker has stopped by now, so its handler has tried.
    assert await effects(database) == []
    kept = await client.get(job.job_id, tenant="acme")
    assert kept is not None
    assert kept.state is JobState.RUNNING


async def test_a_handler_stops_when_its_lease_ended_during_a_finish_that_failed(
    client: Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Another worker may have the job by then, so the handler must not go on beside it."""
    jobs = JobRegistry()
    add = jobs.writes("add-effect")(add_effect)
    attempts: list[int] = []

    async def fail(*arguments: Any, **keywords: Any) -> None:
        raise StoreError("The database cannot be reached.")

    async def fail_late(*arguments: Any, **keywords: Any) -> None:
        await asyncio.sleep(0.8)
        raise StoreError("The connection broke.")

    monkeypatch.setattr(client.store, "renew", fail)
    monkeypatch.setattr(client.store, "finish", fail_late)

    @jobs.job("pay", Message, retry=AT_ONCE)
    async def pay(context: JobContext, payload: Message) -> None:
        attempts.append(context.attempt)
        if context.attempt == 1:
            with suppress(StoreError):
                await context.finish(add, context.job_id)
            await asyncio.Event().wait()

    async with running(client, jobs, lease_seconds=0.5, poll_seconds=0.05):
        job = await client.enqueue(pay, Message("a"), tenant="acme")
        assert (await finished(client, job.job_id)).state is JobState.SUCCEEDED
    assert attempts == [1, 2]


async def test_a_result_that_cannot_be_stored_undoes_the_change(
    client: Client, database: Database
) -> None:
    jobs = JobRegistry()
    add = jobs.writes("add-effect")(add_effect)

    @jobs.job("pay", Message, max_attempts=1)
    async def pay(context: JobContext, payload: Message) -> str:
        await context.finish(add, context.job_id)  # Returns None, where the job promises a text.
        return "paid"

    await create_effects(database)
    async with running(client, jobs):
        job = await client.enqueue(pay, Message("a"), tenant="acme")
        assert (await finished(client, job.job_id)).state is JobState.FAILED
    assert await effects(database) == []
