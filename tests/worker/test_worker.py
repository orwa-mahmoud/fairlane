"""Workers run jobs without keeping database connections."""

import asyncio
import logging
import math
import sqlite3
from collections.abc import AsyncIterator, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any, cast

import pytest
import pytest_asyncio

from fairlane import (
    Client,
    Job,
    JobContext,
    JobRegistry,
    JobState,
    Progress,
    RetryPolicy,
    Settings,
    Worker,
)
from fairlane.application import progress
from fairlane.domain.workers import WorkerReport
from fairlane.errors import InvalidJobError, JobFailedError, StoreBusyError
from fairlane.infrastructure.persistence.sqlite_pool import SqlitePool
from support.databases import SqliteDatabase
from support.jobs import Message, registry, reply
from support.workers import DEADLINE_SECONDS, eventually, finished, own, running, until

BLOCKED = 20

pytestmark = pytest.mark.engine("sqlite")


@dataclass
class Order:
    number: int


@pytest_asyncio.fixture
async def pool(database: SqliteDatabase) -> AsyncIterator[SqlitePool]:
    """A pool the application owns and lends to Fairlane."""
    owned = SqlitePool(database.path, size=2, busy_timeout_seconds=5)
    yield owned
    await owned.close()


@pytest_asyncio.fixture
async def shared(database: SqliteDatabase, pool: SqlitePool) -> AsyncIterator[Client]:
    # Nothing here depends on polling, so a lost wake-up shows as a timeout.
    async with Client.connect(
        database.url, pool=pool, settings=Settings(poll_seconds=60)
    ) as client:
        await client.migrate()
        yield client


async def test_blocked_handlers_hold_no_connection(shared: Client, pool: SqlitePool) -> None:
    jobs = JobRegistry()
    arrived = 0
    release = asyncio.Event()

    @jobs.writes("record")
    def record(connection: sqlite3.Connection, number: int) -> None:
        connection.execute("CREATE TABLE IF NOT EXISTS orders (number INTEGER)")
        connection.execute("INSERT INTO orders VALUES (?)", (number,))

    @jobs.reads("count")
    def count(connection: sqlite3.Connection) -> int:
        total: int = connection.execute("SELECT COUNT(*) FROM orders").fetchone()[0]
        return total

    @jobs.job("call-out", Order)
    async def call_out(context: JobContext, order: Order) -> int:
        nonlocal arrived
        await context.write(record, number=order.number)
        arrived += 1
        await release.wait()
        return await context.read(count)

    async with running(shared, jobs, jobs_at_once=BLOCKED):
        submitted = [
            await shared.enqueue(call_out, Order(number), tenant="acme")
            for number in range(BLOCKED)
        ]
        await eventually(lambda: arrived == BLOCKED)
        await eventually(lambda: pool.in_use == 0)
        # Two connections serve twenty waiting jobs, and others can still read and write.
        extra = await shared.enqueue(call_out, Order(99), tenant="globex")
        waiting = await shared.get(extra.job_id, tenant="globex")
        assert waiting is not None
        assert waiting.state is JobState.WAITING
        release.set()
        for job in submitted:
            assert (await finished(shared, job.job_id)).state is JobState.SUCCEEDED
        await finished(shared, extra.job_id, tenant="globex")


async def test_failed_operation_rolls_back_and_is_named(
    shared: Client, pool: SqlitePool, caplog: pytest.LogCaptureFixture
) -> None:
    jobs = JobRegistry()

    @jobs.writes("charge-card")
    def charge(connection: sqlite3.Connection) -> None:
        connection.execute("CREATE TABLE charges (amount INTEGER)")
        raise ValueError("card 4111")

    @jobs.reads("lazy")
    def lazy(connection: sqlite3.Connection) -> sqlite3.Cursor:
        return connection.execute("SELECT 1")

    @jobs.reads("sneaky")
    def sneaky(connection: sqlite3.Connection) -> None:
        connection.execute("CREATE TABLE sneaky (amount INTEGER)")

    @jobs.job("pay", Order, max_attempts=1)
    async def pay(context: JobContext, order: Order) -> None:
        await context.write(charge)

    @jobs.job("leak", Order, max_attempts=1)
    async def leak(context: JobContext, order: Order) -> None:
        await context.read(lazy)

    @jobs.job("write-in-read", Order, max_attempts=1)
    async def write_in_read(context: JobContext, order: Order) -> None:
        await context.read(sneaky)

    @jobs.job("undecorated", Order, max_attempts=1)
    async def undecorated(context: JobContext, order: Order) -> None:
        await context.write(cast("Any", lambda connection: None))

    async with running(shared, jobs):
        for job, error in (
            (undecorated, "ConfigurationError"),
            (pay, "OperationError"),
            (leak, "OperationResultError"),
            (write_in_read, "OperationError"),
        ):
            submitted = await shared.enqueue(job, Order(1), tenant="acme")
            ended = await finished(shared, submitted.job_id)
            assert ended.state is JobState.FAILED
            assert ended.outcome.error is not None
            assert ended.outcome.error.startswith(error)
            assert "4111" not in ended.outcome.error
    assert "charge-card" in caplog.text
    async with pool.lend() as lent:
        names = await lent.call(
            lambda connection: connection.execute("SELECT name FROM sqlite_master").fetchall()
        )
    tables = {row[0] for row in names}
    assert tables.isdisjoint({"charges", "sneaky"})


async def test_application_pool_outlives_the_client(
    database: SqliteDatabase, pool: SqlitePool
) -> None:
    async with Client.connect(database.url, pool=pool) as client:
        await client.migrate()
    async with pool.lend() as lent:
        row = await lent.call(lambda connection: connection.execute("SELECT 1").fetchone())
    assert row == (1,)


async def test_handler_sees_whose_job_it_is(shared: Client) -> None:
    jobs = JobRegistry()

    @jobs.job("whose", Order)
    async def whose(context: JobContext, order: Order) -> list[str | None]:
        return [context.tenant, context.owner]

    async with running(shared, jobs):
        submitted = await shared.enqueue(whose, Order(1), owner="user-7")
        job = await shared.wait(submitted.job_id, timeout_seconds=DEADLINE_SECONDS)
    assert (job.state, job.outcome.result) == (JobState.SUCCEEDED, '[null,"user-7"]')


async def test_handler_sees_the_key_its_job_was_submitted_with(shared: Client) -> None:
    jobs = JobRegistry()

    @jobs.job("keyed", Order)
    async def keyed(context: JobContext, order: Order) -> str | None:
        return context.idempotency_key

    async with running(shared, jobs):
        for key, result in (("order-1", '"order-1"'), (None, "null")):
            submitted = await shared.enqueue(keyed, Order(1), idempotency_key=key)
            job = await shared.wait(submitted.job_id, timeout_seconds=DEADLINE_SECONDS)
            assert job.outcome.result == result


async def test_progress_of_many_jobs_is_saved_together_through_an_outage(
    shared: Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    jobs = JobRegistry()
    release = asyncio.Event()
    writes: list[int] = []
    save = shared.store.save_progress

    async def save_after_an_outage(reports: Sequence[tuple[Job, Progress]]) -> None:
        writes.append(len(reports))
        if len(writes) == 1:
            raise StoreBusyError("The database is away.")
        await save(reports)

    monkeypatch.setattr(shared.store, "save_progress", save_after_an_outage)
    monkeypatch.setattr(progress, "SECONDS_BETWEEN_SAVES", 0.05)

    @jobs.job("read", Order)
    async def read(context: JobContext, order: Order) -> None:
        for page in range(1000):
            context.progress(page / 10, f"Reading page {page}")
        await release.wait()
        await asyncio.to_thread(context.progress, 100)

    async def percents() -> set[int | None]:
        return {job.progress.percent for job in await shared.jobs() if job.progress is not None}

    async def all_saved() -> bool:
        return await percents() == {99}

    async with running(shared, jobs):
        submitted = [await shared.enqueue(read, Order(n)) for n in range(BLOCKED)]
        await until(all_saved)
        release.set()
        for job in submitted:
            ended = await shared.wait(job.job_id, timeout_seconds=DEADLINE_SECONDS)
            assert (ended.state, ended.attempts) == (JobState.SUCCEEDED, 1)
    assert await percents() == {100}
    assert len(writes) < BLOCKED, "Jobs that report together must share a write."


@pytest.mark.parametrize(
    ("percent", "text"), [(-1, None), (101, None), (math.nan, None), (None, None), (5, "a" * 201)]
)
async def test_progress_that_cannot_be_shown_is_refused(
    shared: Client, percent: float | None, text: str | None
) -> None:
    jobs = JobRegistry()

    @jobs.job("report", Order)
    async def report(context: JobContext, order: Order) -> None:
        with pytest.raises(InvalidJobError):
            context.progress(percent, text)

    async with running(shared, jobs):
        submitted = await shared.enqueue(report, Order(1))
        job = await shared.wait(submitted.job_id, timeout_seconds=DEADLINE_SECONDS)
    assert (job.state, job.progress) == (JobState.SUCCEEDED, None)


async def test_delayed_job_wakes_the_worker_when_due(shared: Client) -> None:
    jobs = JobRegistry()
    started_at = None

    @jobs.job("remind", Order)
    async def remind(context: JobContext, order: Order) -> None:
        nonlocal started_at
        started_at = datetime.now(UTC)

    async with running(shared, jobs):
        due = datetime.now(UTC) + timedelta(seconds=0.2)
        submitted = await shared.enqueue(remind, Order(1), tenant="acme", due_at=due)
        await finished(shared, submitted.job_id)
    assert started_at is not None
    assert started_at >= due


async def test_job_starts_at_once_when_the_one_before_it_is_cancelled(shared: Client) -> None:
    """Jobs of one ordering key run one after another, and a retry keeps the next one waiting."""
    jobs = JobRegistry()

    @jobs.job("talk", Order)
    async def talk(context: JobContext, order: Order) -> None:
        if order.number == 1:
            raise JobFailedError("closed until tomorrow", retry_after_seconds=3600)

    async with running(shared, jobs):
        first, second = [
            await shared.enqueue(talk, Order(number), tenant="acme", ordering_key="chat")
            for number in (1, 2)
        ]

        async def retrying() -> bool:
            job = await shared.get(first.job_id, tenant="acme")
            return job is not None and job.state is JobState.RETRYING

        await until(retrying)
        await asyncio.sleep(0.2)  # The worker has seen that nothing more may start.
        await shared.cancel(first.job_id, tenant="acme", actor="orla")
        assert (await finished(shared, second.job_id)).state is JobState.SUCCEEDED


async def test_waiting_block_lends_its_cpu_and_takes_it_back(shared: Client) -> None:
    jobs = JobRegistry()
    order: list[str] = []
    second_ran = asyncio.Event()

    @jobs.job("first", Message, cpu_millicores=1000, memory_mib=10)
    async def first(context: JobContext, payload: Message) -> None:
        async with context.waiting():
            await second_ran.wait()
        order.append("first resumed")

    @jobs.job("second", Message, cpu_millicores=1000, memory_mib=10)
    async def second(context: JobContext, payload: Message) -> None:
        second_ran.set()
        await asyncio.sleep(0)
        order.append("second done")

    async with running(shared, jobs, jobs_at_once=None, cpu_millicores=1000, memory_mib=100):
        one = await shared.enqueue(first, Message("a"), tenant="acme")
        two = await shared.enqueue(second, Message("b"), tenant="acme")
        await finished(shared, one.job_id)
        await finished(shared, two.job_id)
    assert order == ["second done", "first resumed"]


async def test_task_that_outlives_its_job_may_still_wait(shared: Client) -> None:
    jobs = JobRegistry()
    ended = asyncio.Event()
    left: list[asyncio.Task[str]] = []

    @jobs.job("start", Order, cpu_millicores=100, memory_mib=10)
    async def start(context: JobContext, order: Order) -> None:
        within = asyncio.Event()

        async def during() -> str:
            async with context.waiting():
                within.set()
                await ended.wait()
            return "during"

        async def after() -> str:
            await ended.wait()
            async with context.waiting():
                return "after"

        left.extend([asyncio.create_task(during()), asyncio.create_task(after())])
        await within.wait()

    async with running(shared, jobs, jobs_at_once=None, cpu_millicores=100, memory_mib=10):
        submitted = await shared.enqueue(start, Order(1))
        await shared.wait(submitted.job_id, timeout_seconds=DEADLINE_SECONDS)
        ended.set()
        assert await asyncio.gather(*left) == ["during", "after"]


async def test_task_left_by_an_attempt_does_not_lend_out_the_cpu_of_the_next(
    shared: Client,
) -> None:
    jobs = JobRegistry()
    order: list[str] = []
    next_attempt, left_waits = asyncio.Event(), asyncio.Event()
    left: list[asyncio.Task[None]] = []

    at_once = RetryPolicy(first_delay_seconds=0)

    @jobs.job("again", Order, cpu_millicores=100, memory_mib=10, retry=at_once)
    async def again(context: JobContext, payload: Order) -> None:
        async def wait_late() -> None:
            await next_attempt.wait()
            async with context.waiting():
                left_waits.set()
                await asyncio.sleep(0.2)

        if context.attempt == 1:
            left.append(asyncio.create_task(wait_late()))
            raise ConnectionError
        next_attempt.set()
        await left_waits.wait()
        await asyncio.sleep(0.3)  # Computes, while the other job looks for CPU.
        order.append("again ended")

    @jobs.job("other", Order, cpu_millicores=100, memory_mib=10)
    async def other(context: JobContext, payload: Order) -> None:
        order.append("other started")

    async with running(shared, jobs, jobs_at_once=None, cpu_millicores=100, memory_mib=20):
        await shared.enqueue(again, Order(1))
        await next_attempt.wait()
        submitted = await shared.enqueue(other, Order(2))
        await shared.wait(submitted.job_id, timeout_seconds=DEADLINE_SECONDS)
        await asyncio.gather(*left)
    assert order == ["again ended", "other started"]


async def test_time_limit_around_a_waiting_block_does_not_give_its_cpu_away(
    shared: Client,
) -> None:
    jobs = JobRegistry()
    order: list[str] = []
    paused, computing = asyncio.Event(), asyncio.Event()

    @jobs.job("first", Message, cpu_millicores=1000, memory_mib=10)
    async def first(context: JobContext, payload: Message) -> None:
        with pytest.raises(TimeoutError):
            async with asyncio.timeout(0.02), context.waiting():
                await asyncio.Event().wait()
        paused.set()
        await computing.wait()
        order.append("first done")

    @jobs.job("second", Message, cpu_millicores=1000, memory_mib=10)
    async def second(context: JobContext, payload: Message) -> None:
        order.append("second started")

    async with running(shared, jobs, jobs_at_once=None, cpu_millicores=1000, memory_mib=100):
        one = await shared.enqueue(first, Message("a"), tenant="acme")
        await paused.wait()
        two = await shared.enqueue(second, Message("b"), tenant="acme")
        with pytest.raises(TimeoutError):
            async with asyncio.timeout(0.2):
                await shared.wait(two.job_id, tenant="acme")
        computing.set()
        await finished(shared, one.job_id)
        await finished(shared, two.job_id)
    assert order == ["first done", "second started"]


async def test_cancelled_worker_returns_jobs_and_connections(
    shared: Client, pool: SqlitePool
) -> None:
    jobs = JobRegistry()
    started = asyncio.Event()

    @jobs.job("hang", Message)
    async def hang(context: JobContext, payload: Message) -> None:
        started.set()
        await asyncio.Event().wait()

    submitted = await shared.enqueue(hang, Message("a"), tenant="acme")
    task = asyncio.create_task(Worker(shared, jobs, settings=own(shared)).run())
    await started.wait()
    task.cancel()
    await asyncio.gather(task, return_exceptions=True)
    job = await shared.get(submitted.job_id, tenant="acme")
    assert job is not None
    assert (job.state, job.lease) == (JobState.WAITING, None)
    assert pool.in_use == 0


async def test_job_can_be_cancelled_while_its_worker_waits_for_it_to_end(shared: Client) -> None:
    """Workers with long jobs are given a long time to stop in."""
    jobs = JobRegistry()
    started = asyncio.Event()

    @jobs.job("hang", Message)
    async def hang(context: JobContext, payload: Message) -> None:
        started.set()
        await asyncio.Event().wait()

    submitted = await shared.enqueue(hang, Message("a"), tenant="acme")
    async with running(shared, jobs, poll_seconds=0.05, drain_seconds=60) as worker:
        await started.wait()
        worker.stop()
        await shared.cancel(submitted.job_id, tenant="acme", actor="orla")
        job = await finished(shared, submitted.job_id)
    assert job.state is JobState.CANCELLED


async def test_worker_cancelled_during_a_claim_returns_the_job_uncounted(
    shared: Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    jobs = JobRegistry()

    @jobs.job("task", Message, max_attempts=1)
    async def task(context: JobContext, payload: Message) -> None: ...

    submitted = await shared.enqueue(task, Message("a"), tenant="acme")
    claim = shared.store.claim
    claimed = asyncio.Event()

    async def claim_with_a_late_answer(*args: Any, **options: Any) -> Any:
        answer = await claim(*args, **options)
        claimed.set()
        await asyncio.sleep(0.05)
        return answer

    monkeypatch.setattr(shared.store, "claim", claim_with_a_late_answer)
    run = asyncio.create_task(Worker(shared, jobs, settings=own(shared)).run())
    await claimed.wait()
    run.cancel()
    await asyncio.gather(run, return_exceptions=True)
    job = await shared.get(submitted.job_id, tenant="acme")
    assert job is not None
    assert (job.state, job.attempts) == (JobState.WAITING, 0)


@pytest.mark.parametrize("broken", ["renew", "report_worker"])
async def test_worker_ends_with_an_error_in_what_it_does_beside_its_jobs(
    client: Client, monkeypatch: pytest.MonkeyPatch, broken: str
) -> None:
    """Going on without renewals would run every long job again and again."""
    jobs, began = JobRegistry(), asyncio.Event()

    @jobs.job("long", Message)
    async def long(context: JobContext, payload: Message) -> None:
        began.set()
        await asyncio.Event().wait()

    async def fail(*_: Any, **__: Any) -> None:
        raise RuntimeError("a mistake in the driver")

    job = await client.enqueue(long, Message("a"))
    settings = own(client, lease_seconds=0.6, report_seconds=0.2)
    task = asyncio.create_task(Worker(client, jobs, settings=settings).run())
    async with asyncio.timeout(DEADLINE_SECONDS):
        await began.wait()
        monkeypatch.setattr(client.store, broken, fail)
        with pytest.raises(RuntimeError, match="mistake"):
            await task
    given_back = await client.get(job.job_id)
    assert given_back is not None
    assert given_back.state is JobState.WAITING


async def test_error_in_looking_for_cancellations_ends_a_drain(
    client: Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    jobs, began, asked = JobRegistry(), asyncio.Event(), asyncio.Event()

    @jobs.job("long", Message)
    async def long(context: JobContext, payload: Message) -> None:
        began.set()
        await asked.wait()

    async def fail(_: str) -> None:
        asked.set()
        raise RuntimeError("a mistake in the driver")

    await client.enqueue(long, Message("a"))
    worker = Worker(client, jobs, settings=own(client, poll_seconds=60))
    task = asyncio.create_task(worker.run())
    async with asyncio.timeout(DEADLINE_SECONDS):
        await began.wait()
        monkeypatch.setattr(client.store, "cancel_requests", fail)
        worker.stop()
        with pytest.raises(RuntimeError, match="mistake"):
            await task


async def test_worker_that_cannot_listen_goes_on(
    client: Client, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    jobs = JobRegistry()

    @jobs.job("short", Message)
    async def short(context: JobContext, payload: Message) -> None: ...

    async def fail(_: object) -> None:
        raise RuntimeError("a mistake in the driver")

    monkeypatch.setattr(client.store, "listen", fail)
    async with running(client, jobs, poll_seconds=0.05):
        job = await client.enqueue(short, Message("a"), tenant="acme")
        assert (await finished(client, job.job_id)).state is JobState.SUCCEEDED
    (record,) = [each for each in caplog.records if each.exc_info]
    assert "cannot listen for new work" in record.getMessage()


async def test_worker_cancelled_while_it_starts_is_not_listed(
    client: Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An application may stop before its worker has read the queue for the first time."""
    report, listed = client.store.report_worker, asyncio.Event()

    async def slowly(said: WorkerReport, *, next_in_seconds: float) -> None:
        await report(said, next_in_seconds=next_in_seconds)
        listed.set()
        await asyncio.Event().wait()

    monkeypatch.setattr(client.store, "report_worker", slowly)
    task = asyncio.create_task(Worker(client, JobRegistry()).run())
    async with asyncio.timeout(DEADLINE_SECONDS):
        await listed.wait()
    assert len(await client.workers()) == 1
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert await client.workers() == []


async def test_payload_stays_out_of_failure_logs(
    shared: Client, caplog: pytest.LogCaptureFixture
) -> None:
    jobs = JobRegistry()

    @jobs.job("strict", Message, max_attempts=1)
    async def strict(context: JobContext, payload: Message) -> int:
        return cast("int", "not a number")

    with caplog.at_level(logging.DEBUG, "fairlane"):
        async with running(shared, jobs):
            submitted = await shared.enqueue(strict, Message("private-text"), tenant="acme")
            assert (await finished(shared, submitted.job_id)).state is JobState.FAILED
    assert submitted.job_id in caplog.text
    assert "private-text" not in caplog.text


async def test_sustained_load_does_not_hold_up_cancellation_and_schedules(
    database: SqliteDatabase,
) -> None:
    """Short jobs free capacity as fast as the worker can fill it.

    What is due is submitted all the same. It then waits behind the jobs that came before it.
    """
    jobs = JobRegistry()
    started = asyncio.Event()

    @jobs.job("short", Order)
    async def short(context: JobContext, order: Order) -> None: ...

    @jobs.job("long", Order)
    async def long(context: JobContext, order: Order) -> None:
        started.set()
        await asyncio.Event().wait()

    @jobs.job("tick", Order)
    async def tick(context: JobContext, order: Order) -> None: ...

    now = datetime.now(UTC)
    ahead = now.replace(second=0, microsecond=0) + timedelta(seconds=59) - now
    async with Client.connect(
        database.url,
        settings=Settings(poll_seconds=0.05),
        clock=lambda: datetime.now(UTC) + ahead,
    ) as client:
        await client.migrate()
        await client.schedule(
            tick, Order(0), name="tick", tenant="clock", rule="* * * * *", zone="UTC"
        )
        endless = await client.enqueue(long, Order(0), tenant="acme")
        for number in range(3000):
            await client.enqueue(short, Order(number), tenant="flood")

        async def is_submitted() -> bool:
            return bool(await client.jobs(tenant="clock"))

        async with running(client, jobs, jobs_at_once=10):
            await started.wait()
            await client.cancel(endless.job_id, tenant="acme", actor="orla")
            job = await finished(client, endless.job_id)
            await until(is_submitted)
            waiting = await client.jobs(tenant="flood", states=[JobState.WAITING], limit=1)
            assert job.state is JobState.CANCELLED
            assert waiting, "The load ended before the worker was tested."


async def test_worker_cancelled_while_it_runs_schedules_can_run_again(
    shared: Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    looking = asyncio.Event()

    async def look_for_ever(*, limit: int) -> float | None:
        looking.set()
        await asyncio.Event().wait()
        return None

    worker = Worker(shared, registry)
    with monkeypatch.context() as patched:
        patched.setattr(shared.store, "run_schedules", look_for_ever)
        first = asyncio.create_task(worker.run())
        await looking.wait()
        first.cancel()
        await asyncio.gather(first, return_exceptions=True)
    submitted = await shared.enqueue(reply, Message("a"), tenant="acme")
    second = asyncio.create_task(worker.run())
    assert (await finished(shared, submitted.job_id)).state is JobState.SUCCEEDED
    worker.stop()
    await second
