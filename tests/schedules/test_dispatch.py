"""Submitting the jobs of recurring work, on every database."""

import asyncio
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

from fairlane import ALL, Client, JobContext, JobRegistry, Missed, Recurrence, Schedule, Settings
from fairlane.application.worker import SCHEDULES_PER_ROUND
from fairlane.domain.jobs.entities import MAX_PRIORITY, Job, JobState, JobSubmission
from fairlane.domain.jobs.ports import JobQuery, JobStore, OperatorAction
from fairlane.errors import ConfigurationError, ScheduleNotFoundError, StoreBusyError
from fairlane.infrastructure.persistence.schedule_queries import ScheduleQueries
from support.claims import claim_one
from support.clock import ManualClock
from support.databases import Database
from support.jobs import Message, reply
from support.workers import eventually, running

HOUR = 3600


def hourly(
    *,
    rule: str = "0 * * * *",
    payload: str = "{}",
    tenant: str | None = "acme",
    owner: str | None = None,
    **options: Any,
) -> Schedule:
    return Schedule(
        name="report",
        recurrence=Recurrence.parse(rule, "UTC"),
        submission=JobSubmission(tenant=tenant, owner=owner, kind="reply", payload=payload),
        **options,
    )


async def submitted(database: Database, store: JobStore) -> list[Job]:
    rows = await database.rows("SELECT id FROM fairlane_jobs ORDER BY sequence")
    jobs = [await store.get(row[0], tenant="acme") for row in rows]
    return [job for job in jobs if job is not None]


def hours(jobs: list[Job]) -> list[int]:
    return [job.due_at.hour for job in jobs]


async def test_competing_schedulers_submit_each_run_once(
    store: JobStore, other_store: JobStore, clock: ManualClock, database: Database
) -> None:
    await store.put_schedule(hourly())
    for _ in range(3):
        clock.advance(HOUR)
        await asyncio.gather(
            *(scheduler.run_schedules(limit=10) for scheduler in (store, other_store) * 3)
        )
    assert hours(await submitted(database, store)) == [1, 2, 3]


async def test_schedule_that_cannot_run_is_logged_once_until_it_works_again(
    store: JobStore, clock: ManualClock, database: Database, caplog: pytest.LogCaptureFixture
) -> None:
    lose_the_zone = "UPDATE fairlane_schedules SET zone = 'Mars/Olympus'"
    find_the_zone = "UPDATE fairlane_schedules SET zone = 'UTC'"

    async def write(sql: str) -> None:
        transaction = await database.begin()
        await transaction.run(sql)
        await transaction.commit()
        await transaction.close()

    async def errors_of_three_rounds() -> int:
        caplog.clear()
        clock.advance(HOUR)
        for _ in range(3):
            await store.run_schedules(limit=10)
        return len([record for record in caplog.records if record.exc_info])

    await store.put_schedule(hourly())
    await write(lose_the_zone)
    assert await errors_of_three_rounds() == 1
    assert await errors_of_three_rounds() == 0
    await write(find_the_zone)
    assert await errors_of_three_rounds() == 0
    await write(lose_the_zone)
    assert await errors_of_three_rounds() == 1


@pytest.mark.engine("postgres", "mysql")
async def test_schedule_that_has_to_wait_holds_up_no_other_work(
    client: Client, database: Database
) -> None:
    """An application submits a job with the ordering key of a schedule and commits late."""
    jobs = JobRegistry()
    ran: list[str] = []

    @jobs.job("reply", Message)
    async def handler(context: JobContext, payload: Message) -> None:
        ran.append(payload.text)

    for name, key in (("blocked", "report"), ("free", None)):
        await client.schedule(
            handler,
            Message(name),
            name=name,
            rule="* * * * *",
            zone="UTC",
            tenant="acme",
            ordering_key=key,
        )
    earlier = await database.begin()
    await earlier.run("UPDATE fairlane_schedules SET next_run_at = next_run_at - 60000000")
    await earlier.commit()
    await earlier.close()
    transaction = await database.begin()
    await client.enqueue(
        handler,
        Message("late"),
        tenant="acme",
        ordering_key="report",
        connection=transaction.connection,
    )
    async with running(client, jobs):
        await client.enqueue(handler, Message("other"), tenant="other")
        try:
            await eventually(lambda: "other" in ran)
            assert "blocked" not in ran
        finally:
            await transaction.commit()
            await transaction.close()
        await eventually(lambda: {"late", "blocked", "free"} <= set(ran))


async def test_schedule_without_a_tenant_runs_once_and_apart(
    store: JobStore, other_store: JobStore, clock: ManualClock
) -> None:
    await store.put_schedule(hourly(tenant=None, owner="user-7"))
    await store.put_schedule(hourly())
    await store.pause_schedule("report", tenant="acme", paused=True)
    clock.advance(HOUR)
    await asyncio.gather(
        *(scheduler.run_schedules(limit=10) for scheduler in (store, other_store) * 3)
    )
    (job,) = await store.jobs(JobQuery())
    assert (job.submission.owner, job.due_at.hour) == ("user-7", 1)
    assert await store.jobs(JobQuery(tenant="acme")) == []
    await store.delete_schedule("report", tenant=None)
    assert len(await store.schedules(tenant="acme", owner=None)) == 1
    await store.put_schedule(hourly(tenant=None, owner="user-7"))
    assert len(await store.schedules(tenant=ALL, owner=None)) == 2
    (owned,) = await store.schedules(tenant=ALL, owner="user-7")
    assert owned.schedule.submission.tenant is None


@pytest.mark.parametrize(
    "case",
    [(Missed.LATEST, [5]), (Missed.SKIP, []), (Missed.ALL, [1, 2, 3, 4, 5])],
)
async def test_downtime_follows_the_rule_for_missed_runs(
    store: JobStore,
    other_store: JobStore,
    clock: ManualClock,
    database: Database,
    case: tuple[Missed, list[int]],
) -> None:
    missed, expected = case
    await store.put_schedule(hourly(missed=missed))
    clock.advance(5.5 * HOUR)
    await asyncio.gather(store.run_schedules(limit=10), other_store.run_schedules(limit=10))
    jobs = await submitted(database, store)
    assert hours(jobs) == expected
    # Catching up waits behind the tenant's current work.
    assert all(job.submission.priority == -MAX_PRIORITY for job in jobs)
    clock.advance(0.5 * HOUR)
    await store.run_schedules(limit=10)
    last = (await submitted(database, store))[-1]
    assert (last.due_at.hour, last.submission.priority) == (6, 0)


async def test_long_downtime_of_a_frequent_schedule_is_bounded(
    store: JobStore, clock: ManualClock, database: Database
) -> None:
    await store.put_schedule(hourly(rule="* * * * *", missed=Missed.ALL))
    clock.advance(30 * 24 * HOUR)
    await store.run_schedules(limit=10)
    assert await database.rows("SELECT COUNT(*) FROM fairlane_jobs") == [(100,)]


async def test_storing_the_same_rule_on_every_start_keeps_missed_runs(
    store: JobStore, clock: ManualClock, database: Database
) -> None:
    await store.put_schedule(hourly())
    clock.advance(1.5 * HOUR)
    same_rule = await store.put_schedule(hourly(payload='{"text":"new"}'))
    assert same_rule.next_run_at == datetime(2026, 1, 1, 1, tzinfo=UTC)
    await store.run_schedules(limit=10)
    (job,) = await submitted(database, store)
    assert job.submission.payload == '{"text":"new"}'
    changed = await store.put_schedule(hourly(rule="30 * * * *"))
    assert changed.next_run_at == clock.now + timedelta(hours=1)


async def test_edit_during_dispatch_gives_one_rule_or_the_other(
    store: JobStore, other_store: JobStore, clock: ManualClock, database: Database
) -> None:
    await store.put_schedule(hourly())
    clock.advance(HOUR)
    await asyncio.gather(
        store.run_schedules(limit=10), other_store.put_schedule(hourly(rule="15 * * * *"))
    )
    assert hours(await submitted(database, store)) in ([], [1])
    clock.advance(0.25 * HOUR)
    await store.run_schedules(limit=10)
    assert (await submitted(database, store))[-1].due_at.minute == 15


async def test_paused_and_deleted_schedules_stay_silent(
    store: JobStore, clock: ManualClock, database: Database
) -> None:
    await store.put_schedule(hourly(missed=Missed.ALL))
    await store.pause_schedule("report", tenant="acme", paused=True)
    clock.advance(2.5 * HOUR)
    await store.run_schedules(limit=10)
    still = await store.put_schedule(hourly(missed=Missed.ALL))
    assert still.schedule.paused
    resumed = await store.pause_schedule("report", tenant="acme", paused=False)
    assert resumed.next_run_at.hour == 3
    await store.run_schedules(limit=10)
    assert await submitted(database, store) == []
    with pytest.raises(ScheduleNotFoundError):
        await store.delete_schedule("report", tenant="globex")
    await store.delete_schedule("report", tenant="acme")
    clock.advance(5 * HOUR)
    await store.run_schedules(limit=10)
    assert await submitted(database, store) == []


async def test_cancelled_future_job_never_runs(store: JobStore, clock: ManualClock) -> None:
    future = JobSubmission(
        tenant="acme", kind="reply", payload="{}", due_at=clock.now + timedelta(hours=1)
    )
    job = await store.enqueue(future)
    await store.cancel(job.job_id, tenant="acme", action=OperatorAction(actor="orla"))
    clock.advance(2 * HOUR)
    assert await claim_one(store, job.job_id) is None
    stored = await store.get(job.job_id, tenant="acme")
    assert stored is not None
    assert stored.state is JobState.CANCELLED


async def test_schedules_that_cannot_run_do_not_hide_the_others(
    store: JobStore, clock: ManualClock, database: Database
) -> None:
    for number in range(4):
        await store.put_schedule(replace(hourly(), name=f"report-{number}"))
    transaction = await database.begin()
    await transaction.run(
        "UPDATE fairlane_schedules SET zone = 'Mars/Olympus' WHERE name <> 'report-3'"
    )
    await transaction.commit()
    await transaction.close()
    clock.advance(HOUR)
    await store.run_schedules(limit=2)
    assert hours(await submitted(database, store)) == [1]


async def test_worker_runs_a_schedule_and_knows_which_run_it_is(database: Database) -> None:
    jobs = JobRegistry()
    runs: list[datetime | None] = []

    @jobs.job("tick", Message)
    async def tick(context: JobContext, payload: Message) -> None:
        runs.append(context.scheduled_for)

    ahead = timedelta()

    async with Client.connect(
        database.url, settings=Settings(poll_seconds=60), clock=lambda: datetime.now(UTC) + ahead
    ) as client:
        await client.migrate()
        # Move the clock so that a minute turns shortly after the schedule is stored.
        now = datetime.now(UTC)
        turn = now.replace(second=0, microsecond=0) + timedelta(minutes=1)
        ahead = turn - now - timedelta(seconds=0.5)
        stored = await client.schedule(
            tick, Message("a"), name="tick", tenant="acme", rule="* * * * *", zone="UTC"
        )
        async with running(client, jobs):
            await eventually(lambda: len(runs) == 1)
    assert runs == [stored.next_run_at] == [turn]


async def test_wait_for_another_transaction_makes_no_later_run_late(
    store: ScheduleQueries, clock: ManualClock, monkeypatch: pytest.MonkeyPatch
) -> None:
    run_due = store._run_due

    async def wait_a_quarter(name: str, tenant: str) -> None:
        clock.advance(HOUR / 4)
        await run_due(name, tenant)

    async def give_up(name: str, tenant: str) -> None:
        raise StoreBusyError("locked by another transaction")

    await store.put_schedule(hourly())
    clock.advance(HOUR)
    monkeypatch.setattr(store, "_run_due", give_up)
    again_in = await store.run_schedules(limit=10)
    assert again_in is not None
    assert again_in <= 1
    monkeypatch.setattr(store, "_run_due", wait_a_quarter)
    assert await store.run_schedules(limit=10) == 0.75 * HOUR


async def test_very_many_schedules_due_at_once_wait_for_no_other_look(database: Database) -> None:
    jobs = JobRegistry()
    ran: set[str | None] = set()
    many = 2 * SCHEDULES_PER_ROUND + 1
    next_look = 60.0

    @jobs.job("tick", Message)
    async def tick(context: JobContext, payload: Message) -> None:
        ran.add(context.tenant)

    ahead = timedelta()

    async with Client.connect(
        database.url,
        settings=Settings(poll_seconds=next_look),
        clock=lambda: datetime.now(UTC) + ahead,
    ) as client:
        await client.migrate()
        for number in range(many):
            await client.schedule(
                tick, Message("a"), name="tick", tenant=f"t{number}", rule="0 0 * * *", zone="UTC"
            )
        ahead = timedelta(days=1)
        async with running(client, jobs):
            await eventually(lambda: len(ran) == many, timeout_seconds=next_look / 2)


def test_schedule_cannot_carry_a_due_time() -> None:
    with pytest.raises(ConfigurationError):
        Schedule(
            name="a",
            recurrence=Recurrence.parse("* * * * *", "UTC"),
            submission=JobSubmission(
                tenant="a", kind=reply.options.kind, payload="{}", due_at=datetime.now(UTC)
            ),
        )
