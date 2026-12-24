"""Running a delayed job before its time, on every database."""

import asyncio
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

from fairlane import Client, Job, JobContext, JobEvent, JobRegistry, JobState, Settings
from fairlane.domain.jobs.entities import JobSubmission
from fairlane.domain.jobs.ports import JobStore, OperatorAction, Settlement, WorkFilter
from fairlane.errors import JobNotFoundError
from support.claims import claim_one, settle_one
from support.clock import ManualClock
from support.databases import Database, SqliteDatabase
from support.jobs import Message, registry, reply
from support.workers import finished, running

ORLA = OperatorAction(actor="orla")
WORK = WorkFilter(lanes=["standard"], kinds=[[("reply", 1)]])
HOUR = 3600


async def stored(client: Client, job_id: str) -> Job:
    job = await client.get(job_id, tenant="acme")
    assert job is not None
    return job


async def candidates(store: JobStore) -> list[str]:
    return [candidate.job_id for candidate in (await store.ready(WORK)).candidates]


async def test_job_runs_now_and_not_again_at_its_old_time(
    store: JobStore, clock: ManualClock
) -> None:
    late = clock.now + timedelta(hours=1)
    submission = JobSubmission(tenant="acme", kind="reply", payload="{}", due_at=late)
    job_id = (await store.enqueue(submission)).job_id
    assert await candidates(store) == []
    answer = await store.run_now(job_id, tenant="acme", action=ORLA)
    assert (answer.changed, answer.job.due_at) == (True, clock.now)
    assert await candidates(store) == [job_id]
    job = await claim_one(store, job_id)
    assert job is not None
    assert await settle_one(store, job, Settlement(state=JobState.SUCCEEDED))
    clock.advance(2 * HOUR)
    assert await candidates(store) == []


async def test_job_that_waits_for_its_next_attempt_runs_now(
    store: JobStore, clock: ManualClock
) -> None:
    submission = JobSubmission(tenant="acme", kind="reply", payload="{}", ordering_key="k")
    job_id = (await store.enqueue(submission)).job_id
    job = await claim_one(store, job_id)
    assert job is not None
    await settle_one(store, job, Settlement(state=JobState.RETRYING, retry_after_seconds=HOUR))
    assert await candidates(store) == []
    assert (await store.run_now(job_id, tenant="acme", action=ORLA)).changed
    again = await claim_one(store, job_id)
    assert again is not None
    assert again.attempts == 2


async def test_handler_sees_the_time_that_was_first_asked_for(client: Client) -> None:
    jobs, seen = JobRegistry(), []

    @jobs.job("remind", Message)
    async def remind(context: JobContext, payload: Message) -> None:
        seen.append(context.scheduled_for)

    late = datetime(2100, 1, 1, 21, tzinfo=UTC)
    job_id = (await client.enqueue(remind, Message("a"), tenant="acme", due_at=late)).job_id
    with pytest.raises(JobNotFoundError):
        await client.run_now(job_id, actor="orla")
    async with running(client, jobs):
        await client.run_now(job_id, tenant="acme", actor="orla", reason="They called")
        assert (await finished(client, job_id)).state is JobState.SUCCEEDED
    assert seen == [late]
    entry = (await client.history(job_id, tenant="acme"))[0]
    assert (entry.event, entry.actor, entry.note) == ("run_now", "orla", "They called")


async def test_two_clicks_while_the_time_comes_run_the_job_once(database: Database) -> None:
    settings = Settings(poll_seconds=0.02)
    async with Client.connect(database.url, settings=settings) as client:
        await client.migrate()
        async with running(client, registry):
            for number in range(5):
                due_at = datetime.now(UTC) + timedelta(seconds=0.02 * number)
                job_id = (
                    await client.enqueue(reply, Message("a"), tenant="acme", due_at=due_at)
                ).job_id
                answers = await asyncio.gather(
                    *(client.run_now(job_id, tenant="acme", actor=name) for name in ("ada", "orla"))
                )
                assert sum(answer.changed for answer in answers) <= 1
                assert (await finished(client, job_id)).attempts == 1
                events = [entry.event for entry in await client.history(job_id, tenant="acme")]
                assert events.count(JobEvent.SUCCEEDED) == 1


async def ended_or_started(client: Client, state: JobState) -> Job:
    job_id = (await client.enqueue(reply, Message("a"), tenant="acme")).job_id
    if state is not JobState.WAITING:
        job = await claim_one(client.store, job_id, lease_seconds=60)
        assert job is not None
        if state is not JobState.RUNNING:
            await settle_one(client.store, job, Settlement(state=state))
    return await stored(client, job_id)


@pytest.mark.parametrize(
    "state", [JobState.WAITING, JobState.RUNNING, JobState.SUCCEEDED, JobState.FAILED]
)
async def test_job_whose_time_has_come_stays_and_the_callers_transaction_goes_on(
    client: Client, database: Database, state: JobState
) -> None:
    job = await ended_or_started(client, state)
    history = await client.history(job.id, tenant="acme")
    setup = await database.begin()
    await setup.run("CREATE TABLE orders (number INTEGER)")
    await setup.commit()
    await setup.close()

    mine = await database.begin()
    try:
        answer = await client.run_now(
            job.id, tenant="acme", actor="orla", connection=mine.connection
        )
        # SQLite refuses to write from a snapshot that is older than another connection's write.
        if state is JobState.RUNNING and not isinstance(database, SqliteDatabase):
            assert list(await client.store.renew([job], lease_seconds=60)) == [job.id]
        await mine.run("INSERT INTO orders (number) VALUES (1)")
        await mine.commit()
    finally:
        await mine.close()
    assert (answer.changed, answer.job.state) == (False, state)
    assert not (await client.run_now(job.id, tenant="acme", actor="orla")).changed
    assert len(await database.rows("SELECT number FROM orders")) == 1
    assert (await stored(client, job.id)).state is state
    assert await client.history(job.id, tenant="acme") == history


@pytest.mark.engine("postgres", "sqlserver")
async def test_job_that_starts_during_the_call_is_not_locked(
    client: Client, database: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    late = datetime(2100, 1, 1, tzinfo=UTC)
    job_id = (await client.enqueue(reply, Message("a"), tenant="acme", due_at=late)).job_id
    store: Any = client.store
    lock = store._lock_job
    started: list[Job] = []

    async def start_first(*arguments: Any) -> Any:
        monkeypatch.setattr(store, "_lock_job", lock)
        await client.run_now(job_id, tenant="acme", actor="ada")
        job = await claim_one(store, job_id, lease_seconds=60)
        assert job is not None
        started.append(job)
        return await lock(*arguments)

    monkeypatch.setattr(store, "_lock_job", start_first)
    mine = await database.begin()
    try:
        answer = await client.run_now(
            job_id, tenant="acme", actor="orla", connection=mine.connection
        )
        assert (answer.changed, answer.job.state) == (False, JobState.RUNNING)
        assert list(await store.renew(started, lease_seconds=60)) == [job_id]
        await mine.commit()
    finally:
        await mine.close()
