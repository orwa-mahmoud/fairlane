"""Jobs are claimed and finished in groups, and no member of a group suffers for another."""

import asyncio
from collections.abc import Mapping, Sequence
from typing import Any

import pytest

from fairlane import (
    Client,
    Job,
    JobContext,
    JobEvent,
    JobRegistry,
    JobState,
    RetryPolicy,
    Settings,
    Worker,
)
from fairlane.domain.events import AttemptEnded, WorkerEvent
from fairlane.domain.jobs.ports import Settlement
from fairlane.errors import JobFailedError, StoreError
from support.databases import Database
from support.jobs import Message
from support.workers import DEADLINE_SECONDS, eventually, finished, own, running

MANY = 40


async def test_jobs_that_end_together_share_a_write(
    client: Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    jobs = JobRegistry()
    release = asyncio.Event()
    arrived = 0
    claims: list[int] = []
    settlements: list[int] = []
    claim, settle = client.store.claim, client.store.settle

    async def counted_claim(job_ids: Sequence[str], **options: Any) -> Mapping[str, Job]:
        claims.append(len(job_ids))
        return await claim(job_ids, **options)

    async def counted_settle(endings: Sequence[tuple[Job, Settlement]]) -> Mapping[str, JobState]:
        settlements.append(len(endings))
        return await settle(endings)

    monkeypatch.setattr(client.store, "claim", counted_claim)
    monkeypatch.setattr(client.store, "settle", counted_settle)

    @jobs.job("wait", Message)
    async def wait(context: JobContext, payload: Message) -> None:
        nonlocal arrived
        arrived += 1
        await release.wait()

    submitted = [await client.enqueue(wait, Message("a"), tenant="acme") for _ in range(MANY)]
    async with running(client, jobs, jobs_at_once=MANY):
        await eventually(lambda: arrived == MANY)
        release.set()
        for job in submitted:
            assert (await finished(client, job.job_id)).state is JobState.SUCCEEDED
    assert claims == [MANY], "One tenant alone has to fill every free place at once."
    assert settlements == [MANY]


async def test_places_that_become_free_together_are_filled_together(
    client: Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    jobs = JobRegistry()
    claims: list[int] = []
    claim = client.store.claim

    async def counted_claim(job_ids: Sequence[str], **options: Any) -> Mapping[str, Job]:
        claims.append(len(job_ids))
        return await claim(job_ids, **options)

    monkeypatch.setattr(client.store, "claim", counted_claim)

    @jobs.job("empty", Message)
    async def empty(context: JobContext, payload: Message) -> None: ...

    submitted = [await client.enqueue(empty, Message("a"), tenant="acme") for _ in range(200)]
    async with running(client, jobs, jobs_at_once=20):
        for job in submitted:
            await finished(client, job.job_id)
    assert sum(claims) == 200
    assert len(claims) <= 12, "Ten claims are enough for ten times twenty jobs."


async def test_outcome_that_cannot_be_stored_fails_alone(
    client: Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    jobs = JobRegistry()
    together = asyncio.Barrier(3)
    settle = client.store.settle
    refusals = 0

    async def refuse_one(endings: Sequence[tuple[Job, Settlement]]) -> Mapping[str, JobState]:
        nonlocal refusals
        if any(ending.result == '"REFUSED"' for _, ending in endings):
            refusals += 1
            if refusals < 3:
                raise StoreError("The database cannot store this value.")
        return await settle(endings)

    monkeypatch.setattr(client.store, "settle", refuse_one)

    @jobs.job("meet", Message)
    async def meet(context: JobContext, payload: Message) -> str:
        await together.wait()
        return payload.text

    submitted = [
        await client.enqueue(meet, Message(text), tenant="acme")
        for text in ("one", "REFUSED", "two")
    ]
    async with running(client, jobs):
        ended = [await finished(client, job.job_id) for job in submitted]
    assert [(job.state, job.attempts) for job in ended] == [(JobState.SUCCEEDED, 1)] * 3
    assert refusals == 3


async def test_job_that_ended_is_not_cancelled_while_its_outcome_is_written(
    client: Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    jobs = JobRegistry()
    writing, cancelled = asyncio.Event(), asyncio.Event()
    settle = client.store.settle
    requests = client.store.cancel_requests

    async def slow_settle(endings: Sequence[tuple[Job, Settlement]]) -> Mapping[str, JobState]:
        writing.set()
        await cancelled.wait()
        await asyncio.sleep(0.05)
        return await settle(endings)

    async def seen(owner: str) -> Sequence[str]:
        found = await requests(owner)
        if found:
            cancelled.set()
        return found

    monkeypatch.setattr(client.store, "settle", slow_settle)
    monkeypatch.setattr(client.store, "cancel_requests", seen)

    @jobs.job("send", Message)
    async def send(context: JobContext, payload: Message) -> str:
        return "sent"

    submitted = await client.enqueue(send, Message("a"), tenant="acme")
    async with running(client, jobs):
        async with asyncio.timeout(DEADLINE_SECONDS):
            await writing.wait()
        await client.cancel(submitted.job_id, tenant="acme", actor="orla")
        job = await finished(client, submitted.job_id)
    assert (job.state, job.outcome.result) == (JobState.SUCCEEDED, '"sent"')


async def test_worker_that_stops_still_stores_how_a_cancelled_job_ended(
    client: Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Without its outcome the job would count as running until the lease ends."""
    jobs = JobRegistry()
    started, writing = asyncio.Event(), asyncio.Event()
    ended: list[JobEvent] = []
    settle = client.store.settle

    async def slow_settle(endings: Sequence[tuple[Job, Settlement]]) -> Mapping[str, JobState]:
        writing.set()
        await asyncio.sleep(0.2)
        return await settle(endings)

    def see(event: WorkerEvent) -> None:
        if isinstance(event, AttemptEnded):
            ended.append(event.outcome)

    @jobs.job("send", Message)
    async def send(context: JobContext, payload: Message) -> None:
        started.set()
        await asyncio.Event().wait()

    submitted = await client.enqueue(send, Message("a"), tenant="acme")
    monkeypatch.setattr(client.store, "settle", slow_settle)
    async with asyncio.timeout(DEADLINE_SECONDS):
        async with running(client, jobs, observers=[see], drain_seconds=0.01):
            await started.wait()
            await client.cancel(submitted.job_id, tenant="acme", actor="orla")
            await writing.wait()
    job = await client.get(submitted.job_id, tenant="acme")
    assert job is not None
    assert (job.state, ended) == (JobState.CANCELLED, [JobEvent.CANCELLED])


async def test_worker_looks_again_when_others_took_its_choice(
    database: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Without that, free places would stay empty until the next poll."""
    jobs = JobRegistry()

    @jobs.job("task", Message)
    async def task(context: JobContext, payload: Message) -> None: ...

    async with Client.connect(database.url, settings=Settings(poll_seconds=60)) as client:
        await client.migrate()
        claim = client.store.claim
        refused = 0

        async def beaten_twice(job_ids: Sequence[str], **options: Any) -> Mapping[str, Job]:
            nonlocal refused
            refused += 1
            return {} if refused < 3 else await claim(job_ids, **options)

        monkeypatch.setattr(client.store, "claim", beaten_twice)
        submitted = await client.enqueue(task, Message("a"), tenant="acme")
        async with running(client, jobs):
            job = await finished(client, submitted.job_id)
    assert job.state is JobState.SUCCEEDED


async def test_next_job_starts_while_the_last_outcome_is_stored(
    client: Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    jobs = JobRegistry()
    second_ran = asyncio.Event()
    settle = client.store.settle

    async def settle_after_the_second(
        endings: Sequence[tuple[Job, Settlement]],
    ) -> Mapping[str, JobState]:
        await second_ran.wait()
        return await settle(endings)

    monkeypatch.setattr(client.store, "settle", settle_after_the_second)

    @jobs.job("task", Message)
    async def task(context: JobContext, payload: Message) -> None:
        if payload.text == "second":
            second_ran.set()

    submitted = [
        await client.enqueue(task, Message(text), tenant="acme") for text in ("first", "second")
    ]
    async with running(client, jobs, jobs_at_once=1):
        ended = [await finished(client, job.job_id) for job in submitted]
    assert [(job.state, job.attempts) for job in ended] == [(JobState.SUCCEEDED, 1)] * 2


async def test_retried_job_waits_until_its_last_attempt_is_put_away(
    client: Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The queue shows it as ready before the worker knows that its outcome is stored."""
    jobs = JobRegistry()
    order: list[str] = []
    settle = client.store.settle

    async def answer_late(endings: Sequence[tuple[Job, Settlement]]) -> Mapping[str, JobState]:
        stored = await settle(endings)
        client.wake()
        await asyncio.sleep(0.1)
        order.append("stored")
        return stored

    monkeypatch.setattr(client.store, "settle", answer_late)

    @jobs.job("task", Message, max_attempts=3, retry=RetryPolicy(first_delay_seconds=0))
    async def task(context: JobContext, payload: Message) -> None:
        order.append("began")
        if context.attempt < 3:
            raise JobFailedError("not yet")

    submitted = await client.enqueue(task, Message("a"), tenant="acme")
    async with running(client, jobs):
        job = await finished(client, submitted.job_id)
    assert (job.state, job.attempts) == (JobState.SUCCEEDED, 3)
    assert order == ["began", "stored"] * 3


async def test_renewal_that_comes_after_the_outcome_changes_nothing(
    database: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The database has stored the outcome, and the worker has not heard of it yet."""
    jobs = JobRegistry()
    outcomes: list[JobEvent] = []

    @jobs.job("task", Message)
    async def task(context: JobContext, payload: Message) -> None: ...

    def note(event: WorkerEvent) -> None:
        if isinstance(event, AttemptEnded):
            outcomes.append(event.outcome)

    async with Client.connect(database.url, settings=Settings(lease_seconds=0.3)) as client:
        await client.migrate()
        settle = client.store.settle

        async def answer_late(endings: Sequence[tuple[Job, Settlement]]) -> Mapping[str, JobState]:
            stored = await settle(endings)
            await asyncio.sleep(0.25)  # Two renewals find that the job no longer runs.
            return stored

        monkeypatch.setattr(client.store, "settle", answer_late)
        submitted = await client.enqueue(task, Message("a"), tenant="acme")
        worker = Worker(client, jobs, settings=own(client), observers=[note])
        working = asyncio.create_task(worker.run())
        await finished(client, submitted.job_id)
        worker.stop()
        await working
    assert outcomes == [JobEvent.SUCCEEDED]
