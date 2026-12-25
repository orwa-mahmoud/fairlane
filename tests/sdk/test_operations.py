"""Operator calls that application code can make."""

import asyncio
import itertools
import logging
import os
import threading
from contextlib import aclosing
from datetime import UTC, date, datetime, timedelta
from typing import Any
from uuid import UUID

import pytest

from fairlane import (
    Client,
    JobContext,
    JobRegistry,
    JobState,
    Settings,
    TenantRule,
    Worker,
    WorkerHealth,
)
from fairlane.application.worker import UPKEEP_PAUSE_SECONDS
from fairlane.domain.events import AttemptEnded, WorkerEvent
from fairlane.domain.jobs.changes import JobChange
from fairlane.domain.jobs.ports import JobStore, Settlement
from fairlane.domain.scheduling.resources import Resources
from fairlane.domain.workers import WorkerReport
from fairlane.errors import InvalidJobError, JobNotFoundError, StoreError
from support.claims import claim_one, settle_one
from support.clock import ManualClock
from support.databases import Database
from support.jobs import Message, registry, reply
from support.workers import DEADLINE_SECONDS, eventually, finished, running, until


async def test_silent_worker_is_reported_as_lost_and_later_forgotten(
    store: JobStore, clock: ManualClock, database: Database
) -> None:
    limits: dict[str | None, TenantRule | None] = {"acme": TenantRule(jobs=2), None: None}

    def report(name: str) -> WorkerReport:
        return WorkerReport(
            name=name,
            running=0,
            stopping=False,
            capacity=Settings().capacity,
            used={},
            used_by_compute=Resources(),
            tenant_rule=TenantRule(),
            tenant_rules=limits,
            demands={},
        )

    await store.report_worker(report("old"), next_in_seconds=10)
    clock.advance(31)
    limits = {"acme": TenantRule(jobs=3), "globex": TenantRule(jobs=1)}
    await store.report_worker(report("new"), next_in_seconds=10)
    clock.advance(1)
    limits = {"acme": TenantRule(jobs=4)}
    await store.report_worker(report("new"), next_in_seconds=10)
    stored = {worker.report.name: worker.report.tenant_rules for worker in await store.workers()}
    assert stored == {"old": {"acme": TenantRule(jobs=2), None: None}, "new": limits}
    health = {worker.report.name: worker.health for worker in await store.workers()}
    assert health == {"old": WorkerHealth.LOST, "new": WorkerHealth.RUNNING}
    clock.advance(86_401)
    await store.report_worker(report("newest"), next_in_seconds=10)
    assert "old" not in {worker.report.name for worker in await store.workers()}
    named = await database.rows("SELECT DISTINCT worker FROM fairlane_worker_tenants")
    assert {worker for (worker,) in named} == {"new", "newest"}


async def test_operator_actions_are_audited_with_their_correlation(
    client: Client, caplog: pytest.LogCaptureFixture
) -> None:
    submitted = await client.enqueue(
        reply, Message("private"), tenant="acme", correlation_id="request-7"
    )
    with caplog.at_level(logging.INFO, "fairlane.audit"):
        await client.cancel(submitted.job_id, tenant="acme", actor="orla")
    (record,) = caplog.records
    for part in ("orla", submitted.job_id, "acme", "request-7"):
        assert part in record.getMessage()


async def test_waiting_reports_missing_jobs_and_gives_up_on_time(client: Client) -> None:
    with pytest.raises(JobNotFoundError):
        await client.wait("no-such-job", tenant="acme")
    submitted = await client.enqueue(reply, Message("a"), tenant="acme")
    with pytest.raises(TimeoutError):
        await client.wait(submitted.job_id, tenant="acme", timeout_seconds=0.05)
    with pytest.raises(InvalidJobError):
        await client.jobs(tenant="acme", limit=0)


async def test_filter_that_can_match_no_job_is_refused(client: Client) -> None:
    """An empty list would tell somebody who looks for failed jobs that there are none."""
    asked: Any = client
    for states in (JobState.FAILED, ["faild"]):
        with pytest.raises(InvalidJobError, match="states"):
            await asked.jobs(states=states)
    assert await asked.jobs(states=["failed"]) == []
    with pytest.raises(InvalidJobError, match="sort"):
        await asked.page(sort="newest")
    with pytest.raises(InvalidJobError, match="since"):
        await asked.jobs(since=date(2026, 1, 1))


async def test_filter_takes_no_states_and_the_time_of_another_library(client: Client) -> None:
    """Such as a time of Arrow, which has the methods of a datetime and is none."""

    class Moment:
        def __init__(self, moment: datetime) -> None:
            self._moment = moment

        def __getattr__(self, name: str) -> Any:
            return getattr(self._moment, name)

        def __sub__(self, other: datetime) -> timedelta:
            return self._moment - other

    submitted = await client.enqueue(reply, Message("a"))
    asked: Any = client
    hour_ago = Moment(datetime.now(UTC) - timedelta(hours=1))
    [found] = await asked.jobs(states=None, since=hour_ago)
    assert found.id == submitted.job_id
    assert await asked.jobs(until=hour_ago) == []


async def test_id_may_be_a_uuid(client: Client) -> None:
    """A web framework may turn the id in an address into one."""
    submitted = await client.enqueue(reply, Message("a"))
    asked: Any = client
    job_id = UUID(submitted.job_id)
    [listed] = await asked.jobs(job_id=job_id)
    assert listed.id == (await asked.get(job_id)).id == submitted.job_id
    await asked.run_now(job_id, actor="orla")
    assert (await asked.cancel(job_id, actor="orla")).state is JobState.CANCELLED
    assert [entry.actor for entry in await asked.history(job_id)] == ["orla"]


async def test_id_of_another_type_is_not_taken_for_an_outage(client: Client) -> None:
    asked: Any = client
    for call in (
        asked.get(7),
        asked.history(7),
        asked.jobs(job_id=7),
        asked.cancel(7, actor="orla"),
        asked.run_now(7, actor="orla"),
    ):
        with pytest.raises(InvalidJobError, match="job_id"):
            await call


async def test_job_that_is_not_registered_is_named(client: Client) -> None:
    async def send(context: Any, payload: Message) -> None: ...

    asked: Any = client
    for job, name in ((send, "send"), ("reply", "'reply'")):
        with pytest.raises(InvalidJobError, match=f"^{name} is not a registered job"):
            await asked.enqueue(job, Message("a"))


async def test_two_workers_share_one_client(client: Client, database: Database) -> None:
    async with running(client, registry) as first, running(client, registry) as second:

        async def both_are_listed() -> bool:
            listed = {worker.report.name for worker in await client.workers()}
            return listed == {first.name, second.name}

        await until(both_are_listed)
    assert await client.workers() == []


@pytest.mark.engine("postgres", "mysql")
async def test_use_of_a_closed_client_is_named_as_the_mistake(client: Client) -> None:
    await client.enqueue(reply, Message("private"))
    await client.close()
    with pytest.raises(StoreError, match="client is closed"):
        await client.enqueue(reply, Message("private"))


async def test_wait_with_long_pauses_finds_a_job_that_ended_within_its_time(
    database: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with Client.connect(database.url, settings=Settings(poll_seconds=60)) as client:
        await client.migrate()
        job_id = (await client.enqueue(reply, Message("a"))).job_id
        read, looks = client.store.get, itertools.count(1)

        async def read_and_end_the_job_after_the_seventh_look(*args: Any, **named: Any) -> Any:
            found = await read(*args, **named)
            if next(looks) == 7:  # The eighth would come after more than a second.
                job = await claim_one(client.store, job_id)
                assert job is not None
                await settle_one(client.store, job, Settlement(state=JobState.SUCCEEDED))
            return found

        monkeypatch.setattr(client.store, "get", read_and_end_the_job_after_the_seventh_look)
        done = await client.wait(job_id, timeout_seconds=1.2)
    assert done.state is JobState.SUCCEEDED


async def _cancel_while_the_worker_waits(operator: Client, client: Client) -> None:
    """Cancel a running job and the one behind it. The third has the same key and may then run."""
    jobs = JobRegistry()

    @jobs.job("wait", Message)
    async def wait(_: JobContext, payload: Message) -> None:
        if payload.text != "third":
            await asyncio.Event().wait()

    async def is_in(job_id: str, state: JobState) -> bool:
        job = await client.get(job_id)
        return job is not None and job.state is state

    async with running(client, jobs, poll_seconds=60):
        start = await operator.enqueue(wait, Message("third"))
        await until(lambda: is_in(start.job_id, JobState.SUCCEEDED))
        first, second, third = [
            (await operator.enqueue(wait, Message(text), ordering_key="one")).job_id
            for text in ("first", "second", "third")
        ]
        await until(lambda: is_in(first, JobState.RUNNING))
        await asyncio.sleep(4 * UPKEEP_PAUSE_SECONDS)  # The look after the submissions is over.
        await operator.cancel(second, actor="orla")
        await operator.cancel(first, actor="orla")
        await until(lambda: is_in(first, JobState.CANCELLED))
        await until(lambda: is_in(third, JobState.SUCCEEDED))


async def test_cancellation_does_not_wait_for_the_next_poll(client: Client) -> None:
    await _cancel_while_the_worker_waits(client, client)


@pytest.mark.engine("postgres")
async def test_cancellation_by_another_process_does_not_wait_for_the_next_poll(
    client: Client, database: Database
) -> None:
    async with Client.connect(database.url) as operator:
        await _cancel_while_the_worker_waits(operator, client)


@pytest.mark.engine("sqlite", "sqlserver")
async def test_use_of_a_client_after_a_fork_is_named_as_the_mistake(
    client: Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    with monkeypatch.context() as forked:
        forked.setattr(os, "getpid", lambda: 0)
        for use in (client.jobs, client.close):
            with pytest.raises(StoreError, match="forked"):
                await use()
    assert await client.jobs() == []


async def test_closed_client_opens_again_in_the_event_loop_that_enters_it(
    database: Database,
) -> None:
    """The tests of a web app start its lifespan, with one client, in a new loop each time."""
    client = Client.connect(database.url)

    async def visit(number: int) -> tuple[int, JobChange]:
        async with client:
            await client.migrate()
            async with asyncio.timeout(DEADLINE_SECONDS), aclosing(client.changes()) as changes:
                told = asyncio.ensure_future(anext(changes))
                while not told.done():
                    await client.enqueue(reply, Message(f"visit {number}"), tenant="acme")
                    await asyncio.wait([told], timeout=0.2)
            return len(await client.jobs(tenant="acme")), told.result()

    seen = [await asyncio.to_thread(asyncio.run, visit(number)) for number in range(3)]
    assert 0 < seen[0][0] < seen[1][0] < seen[2][0]


@pytest.mark.engine("postgres", "mysql")
async def test_use_of_a_client_in_a_second_event_loop_is_named_as_the_mistake(
    client: Client,
) -> None:
    def call_from_synchronous_code() -> None:
        asyncio.run(client.jobs())

    with pytest.raises(StoreError, match="another event loop"):
        await asyncio.to_thread(call_from_synchronous_code)
    assert await client.jobs() == []


@pytest.mark.engine("sqlite", "sqlserver")
def test_client_serves_one_event_loop_after_another(database: Database) -> None:
    """For example a script with several calls of asyncio.run."""
    client = Client.connect(database.url)

    async def submit_together() -> None:
        async with asyncio.TaskGroup() as group:
            for _ in range(5):
                group.create_task(client.enqueue(reply, Message("a"), tenant="acme"))

    asyncio.run(client.migrate())
    for _ in range(2):
        asyncio.run(submit_together())
    assert len(asyncio.run(client.jobs(tenant="acme"))) == 10
    asyncio.run(client.close())


async def _run_one_job(client: Client, worker: Worker) -> str:
    """Open the client, run the worker for one job, and close the client."""
    async with client:
        await client.migrate()
        run = asyncio.create_task(worker.run())
        submitted = await client.enqueue(reply, Message("a"), tenant="acme")
        assert (await finished(client, submitted.job_id)).state is JobState.SUCCEEDED
        run.cancel()
        await asyncio.gather(run, return_exceptions=True)
    return submitted.job_id


def test_observers_hear_of_a_worker_that_runs_again_in_another_event_loop(
    database: Database,
) -> None:
    client = Client.connect(database.url)
    ended: list[str] = []

    def observe(event: WorkerEvent) -> None:
        if isinstance(event, AttemptEnded):
            ended.append(event.job.job_id)

    worker = Worker(client, registry, observers=[observe])
    assert [asyncio.run(_run_one_job(client, worker)) for _ in range(2)] == ended


async def test_worker_leaves_no_connection_open_when_its_client_was_opened_again(
    database: Database,
) -> None:
    client = Client.connect(database.url)
    worker = Worker(client, registry)
    for _ in range(2):
        await _run_one_job(client, worker)

    def all_closed() -> bool:
        return not any(each.name.startswith("fairlane-database") for each in threading.enumerate())

    await eventually(all_closed)


async def test_client_whose_closing_was_cancelled_hears_of_changes_when_opened_again(
    database: Database,
) -> None:
    client = Client.connect(database.url)

    async def first_change() -> str | None:
        async with aclosing(client.changes()) as changes:
            async for change in changes:
                return change.job_id
        return None

    async def submit_until(told: asyncio.Task[str | None]) -> None:
        while not told.done():
            await client.enqueue(reply, Message("a"), tenant="acme")
            await asyncio.wait([told], timeout=0.2)

    leaving = asyncio.Event()

    async def visit() -> None:
        async with client:
            await client.migrate()
            asyncio.create_task(first_change()).add_done_callback(ends.append)
            await asyncio.sleep(0)  # The watch now looks, and closing has to wait for it.
            leaving.set()

    ends: list[asyncio.Task[str | None]] = []
    visiting = asyncio.create_task(visit())
    await leaving.wait()
    visiting.cancel()
    with pytest.raises(asyncio.CancelledError):
        await visiting
    await eventually(lambda: bool(ends))

    async with client, asyncio.timeout(DEADLINE_SECONDS):
        told = asyncio.create_task(first_change())
        await submit_until(told)
        assert told.result() is not None
