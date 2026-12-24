"""Acting on jobs and schedules inside the caller's own transaction, on every database."""

import asyncio
import logging
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
import pytest_asyncio

from fairlane import Client, Job, JobContext, JobRegistry, JobState, Resolution, Settings
from fairlane.domain.jobs.ports import Settlement
from fairlane.errors import (
    InvalidTransitionError,
    JobNotFoundError,
    JobRunningError,
    StaleJobError,
    StoreBusyError,
)
from support.databases import Database, SqliteDatabase, Transaction
from support.jobs import Message, registry, reply
from support.workers import eventually, finished, running, until

LEASE_SECONDS = 1.0


@pytest_asyncio.fixture
async def client(database: Database) -> AsyncIterator[Client]:
    settings = Settings(poll_seconds=0.05, lease_seconds=LEASE_SECONDS, database_wait_seconds=2)
    async with Client.connect(database.url, settings=settings) as connected:
        await connected.migrate()
        yield connected


@asynccontextmanager
async def begun(database: Database) -> AsyncIterator[Transaction]:
    transaction = await database.begin()
    try:
        yield transaction
    finally:
        await transaction.close()


async def submitted(client: Client, **options: Any) -> Job:
    job_id = (await client.enqueue(reply, Message("a"), tenant="acme", **options)).job_id
    return await stored(client, job_id)


async def stored(client: Client, job_id: str) -> Job:
    job = await client.get(job_id, tenant="acme")
    assert job is not None
    return job


async def claimed(client: Client, job: Job) -> Job:
    return (await client.store.claim([job.id], owner="w", lease_seconds=60))[job.id]


async def ended(client: Client, state: JobState) -> Job:
    job = await claimed(client, await submitted(client))
    if state is JobState.UNCERTAIN:
        await client.store.start_step(job, "send")
    await client.store.settle([(job, Settlement(state=state, error="broken"))])
    return await stored(client, job.id)


async def cancel(client: Client, connection: object) -> str:
    (job,) = await client.jobs(tenant="acme", states=[JobState.WAITING])
    cancelled = await client.cancel(job.id, tenant="acme", actor="orla", connection=connection)
    assert cancelled.state is JobState.CANCELLED
    return job.id


async def run_now(client: Client, connection: object) -> str:
    (job,) = await client.jobs(tenant="acme", states=[JobState.SCHEDULED])
    answer = await client.run_now(job.id, tenant="acme", actor="orla", connection=connection)
    assert (answer.changed, answer.job.state) == (True, JobState.WAITING)
    return job.id


async def retry(client: Client, connection: object) -> str:
    (job,) = await client.jobs(tenant="acme", states=[JobState.FAILED])
    retried = await client.retry(job, actor="orla", connection=connection)
    assert retried.state is JobState.WAITING
    return job.id


async def resolve(client: Client, connection: object) -> str:
    (job,) = await client.jobs(tenant="acme", states=[JobState.UNCERTAIN])
    resolved = await client.resolve(job, Resolution.REPEAT, actor="orla", connection=connection)
    assert resolved.state is JobState.WAITING
    return job.id


async def run_schedule(client: Client, connection: object) -> str:
    ran = await client.run_schedule("daily", tenant="acme", actor="orla", connection=connection)
    return ran.job_id


async def everything(client: Client) -> list[object]:
    jobs = await client.jobs(tenant="acme")
    return [
        jobs,
        [await client.history(job.id, tenant="acme") for job in jobs],
        [await client.store.step(job, "send") for job in jobs],
        await client.schedules(tenant="acme"),
    ]


@pytest.mark.parametrize("commit", [True, False])
@pytest.mark.parametrize("act", [cancel, run_now, retry, resolve, run_schedule])
async def test_an_action_shares_the_fate_of_the_business_row(
    client: Client,
    database: Database,
    caplog: pytest.LogCaptureFixture,
    act: Callable[[Client, object], Awaitable[str]],
    commit: bool,
) -> None:
    caplog.set_level(logging.INFO, "fairlane.audit")
    await submitted(client)
    await submitted(client, due_at=datetime.now(UTC) + timedelta(days=1))
    await ended(client, JobState.FAILED)
    await ended(client, JobState.UNCERTAIN)
    await client.schedule(
        reply, Message("a"), name="daily", tenant="acme", rule="0 3 * * *", zone="UTC"
    )
    async with begun(database) as setup:
        await setup.run("CREATE TABLE orders (number INTEGER)")
        await setup.commit()
    before = await everything(client)

    async with begun(database) as mine:
        await mine.run("INSERT INTO orders (number) VALUES (1)")
        job_id = await act(client, mine.connection)
        client.wake()  # Of another request, which knows nothing of this one.
        await asyncio.sleep(0.1)
        assert await everything(client) == before
        assert caplog.records == []
        await (mine.commit() if commit else mine.rollback())
    client.wake()

    after = await everything(client)
    assert (after != before) is commit
    assert after[-1] == before[-1]
    assert len(await database.rows("SELECT number FROM orders")) == int(commit)
    history = await client.history(job_id, tenant="acme")
    assert [entry.actor for entry in history if entry.actor != "w"] == ["orla"] * commit
    await client.close()
    logged = commit and act is not run_schedule
    assert [job_id in record.getMessage() for record in caplog.records] == [True] * logged


async def test_only_one_of_two_callers_retries_a_failure(
    client: Client, database: Database
) -> None:
    failed = await ended(client, JobState.FAILED)
    async with begun(database) as first, begun(database) as second:
        await client.retry(failed, actor="ada", connection=first.connection)
        await first.commit()
        with pytest.raises((StaleJobError, InvalidTransitionError)):
            await client.retry(failed, actor="orla", connection=second.connection)
        # The refusal left the job alone, although the second transaction is still open.
        await claimed(client, failed)
        await second.rollback()
    history = await client.history(failed.id, tenant="acme")
    assert [entry.actor for entry in history] == ["w", "ada"]


@pytest.mark.engine("postgres", "mysql")
async def test_two_callers_at_the_same_moment_do_not_wait_for_each_other_for_ever(
    client: Client, database: Database
) -> None:
    failed = await ended(client, JobState.FAILED)

    async def attempt(actor: str) -> bool:
        async with begun(database) as mine:
            try:
                await client.retry(failed, actor=actor, connection=mine.connection)
            except (StaleJobError, InvalidTransitionError):
                await mine.rollback()
                return False
            await mine.commit()
            return True

    assert sorted(await asyncio.gather(*map(attempt, "abcd"))) == [False, False, False, True]


async def test_no_worker_starts_a_job_that_an_open_transaction_cancels(
    client: Client, database: Database
) -> None:
    waiting = await submitted(client)
    due = await submitted(client, due_at=datetime.now(UTC) + timedelta(seconds=0.3))
    async with begun(database) as mine:
        for job in (waiting, due):
            await client.cancel(job.id, tenant="acme", actor="orla", connection=mine.connection)
        async with running(client, registry):
            if not isinstance(database, SqliteDatabase):  # It has one writer at a time.
                await asyncio.sleep(0.4)
                other = await submitted(client)
                assert (await finished(client, other.id)).state is JobState.SUCCEEDED
            else:
                await asyncio.sleep(0.4)
            assert (await stored(client, waiting.id)).state is JobState.WAITING
            assert (await stored(client, due.id)).attempts == 0
            await mine.rollback()
            for job in (waiting, due):
                assert (await finished(client, job.id)).state is JobState.SUCCEEDED


async def test_a_running_job_is_refused_and_its_worker_keeps_all_its_jobs(
    client: Client, database: Database
) -> None:
    jobs, release, attempts = JobRegistry(), asyncio.Event(), 0

    @jobs.job("long", Message)
    async def long(context: JobContext, payload: Message) -> None:
        nonlocal attempts
        attempts += 1
        await release.wait()

    ids = [(await client.enqueue(long, Message("a"), tenant="acme")).job_id for _ in range(3)]
    bystander = await submitted(client)
    async with begun(database) as mine:
        if not isinstance(database, SqliteDatabase):  # It refuses to write from an old snapshot.
            await mine.run("SELECT COUNT(*) FROM fairlane_history")
        async with running(client, jobs):
            await eventually(lambda: attempts == len(ids))
            with pytest.raises(JobRunningError, match="after the commit"):
                await client.cancel(ids[0], tenant="acme", actor="orla", connection=mine.connection)
            with pytest.raises(StaleJobError):
                await client.cancel(
                    ids[0], tenant="acme", generation=0, actor="orla", connection=mine.connection
                )
            if not isinstance(database, SqliteDatabase):
                await client.cancel(
                    bystander.id, tenant="acme", actor="orla", connection=mine.connection
                )
            since = [await stored(client, job_id) for job_id in ids]
            await asyncio.sleep(1.5 * LEASE_SECONDS)
            for old in since:
                new = await stored(client, old.id)
                assert old.lease is not None
                assert new.lease is not None
                assert new.lease.expires_at > old.lease.expires_at
            await mine.commit()

            async def stopped() -> bool:
                return (await stored(client, ids[0])).state is JobState.CANCELLED

            await client.cancel(ids[0], tenant="acme", actor="orla")
            await until(stopped)
            release.set()
            for job_id in ids[1:]:
                assert (await finished(client, job_id)).state is JobState.SUCCEEDED
    assert attempts == len(ids)


async def test_a_job_that_starts_during_the_call_is_not_locked(
    client: Client, database: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    job = await submitted(client)
    store: Any = client.store
    lock = store._lock_job
    started: dict[str, Job] = {}

    async def start_first(*arguments: Any) -> Any:
        monkeypatch.setattr(store, "_lock_job", lock)
        started.update(await store.claim([job.id], owner="w", lease_seconds=60))
        return await lock(*arguments)

    monkeypatch.setattr(store, "_lock_job", start_first)
    async with begun(database) as mine:
        try:
            await client.cancel(job.id, tenant="acme", actor="orla", connection=mine.connection)
        except (JobRunningError, StoreBusyError):
            assert list(await client.store.renew([started[job.id]], lease_seconds=60)) == [job.id]
        else:
            assert started == {}
        await mine.rollback()


async def test_a_job_of_the_same_transaction_can_be_cancelled(
    client: Client, database: Database
) -> None:
    async with begun(database) as mine:
        new = await client.enqueue(reply, Message("a"), tenant="acme", connection=mine.connection)
        with pytest.raises(JobNotFoundError):
            await client.cancel(new.job_id, actor="orla", connection=mine.connection)
        await client.cancel(new.job_id, tenant="acme", actor="orla", connection=mine.connection)
        with pytest.raises(InvalidTransitionError):
            await client.cancel(new.job_id, tenant="acme", actor="orla", connection=mine.connection)
        await mine.commit()
    assert (await stored(client, new.job_id)).state is JobState.CANCELLED


@pytest.mark.engine("postgres", "mysql", "sqlserver")
async def test_other_jobs_record_their_steps_while_a_transaction_resolves_one(
    client: Client, database: Database
) -> None:
    others = [await claimed(client, await submitted(client)) for _ in range(10)]
    uncertain = await ended(client, JobState.UNCERTAIN)
    async with begun(database) as mine:
        await client.resolve(
            uncertain, Resolution.CONTINUE, actor="orla", connection=mine.connection
        )
        for job in others:
            await client.store.start_step(job, "send")
        await mine.commit()
    step = await client.store.step(uncertain, "send")
    assert step is not None
    assert step.done


@pytest.mark.parametrize("end", ["wake", "close"])
async def test_audit_log_has_an_action_once_its_commit_is_known(
    client: Client, database: Database, caplog: pytest.LogCaptureFixture, end: str
) -> None:
    """An application reports the commit and runs on. A script only closes the client."""
    caplog.set_level(logging.INFO, "fairlane.audit")
    job = await submitted(client)
    async with begun(database) as mine:
        await client.cancel(job.id, tenant="acme", actor="orla", connection=mine.connection)
        await mine.commit()

    if end == "close":
        await client.close()
    else:
        client.wake()
        await eventually(lambda: bool(caplog.records))
    assert [job.id in record.getMessage() for record in caplog.records] == [True]
