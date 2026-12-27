"""Events and metrics never slow down or fail a job."""

import asyncio
import threading
from collections.abc import AsyncIterator, Awaitable

import pytest
import pytest_asyncio

from fairlane import Client, ErrorCode, JobContext, JobRegistry, JobState, Metrics, Settings, Worker
from fairlane.application import observe
from fairlane.domain.events import AttemptEnded, JobReference, Observer, WorkerEvent, WorkerSampled
from fairlane.domain.jobs.entities import JobEvent, Lane
from fairlane.errors import JobFailedError
from support.databases import Database
from support.jobs import Message
from support.workers import eventually, finished, own, running


@pytest_asyncio.fixture
async def client(database: Database) -> AsyncIterator[Client]:
    settings = Settings(poll_seconds=0.02, report_seconds=0.02)
    async with Client.connect(database.url, settings=settings) as connected:
        await connected.migrate()
        yield connected


def define(seconds: float = 0.0) -> JobRegistry:
    jobs = JobRegistry()

    @jobs.job("send", Message, max_attempts=1)
    async def send(context: JobContext, payload: Message) -> None:
        await asyncio.sleep(seconds)
        if payload.text == "fail":
            raise JobFailedError("refused")

    return jobs


async def run(
    client: Client, jobs: JobRegistry, texts: list[str], *observers: Observer, **changes: float
) -> None:
    """Run one job per text to its end with the observers and ``changes`` to the settings."""
    definition = jobs.resolve("send", 1)
    worker = Worker(client, jobs, settings=own(client, **changes), name="w", observers=observers)
    task = asyncio.create_task(worker.run())
    for text in texts:
        submitted = await client.enqueue(
            definition, Message(text), tenant="private-tenant", correlation_id="request-7"
        )
        job = await finished(client, submitted.job_id, tenant="private-tenant")
        assert job.state in (JobState.SUCCEEDED, JobState.FAILED)
        assert job.outcome.error_code != ErrorCode.WORKER_LOST
        assert job.attempts == 1
    worker.stop()
    async with asyncio.timeout(10):
        await task


async def test_metrics_count_outcomes_without_identifying_anyone(client: Client) -> None:
    metrics = Metrics()
    await run(client, define(), ["private-text", "fail", "b"], metrics)
    text = metrics.prometheus()
    labels = 'kind="send",lane="standard"'
    assert f'fairlane_attempts_total{{{labels},outcome="succeeded"}} 2.0' in text
    assert f'fairlane_attempts_total{{{labels},outcome="failed"}} 1.0' in text
    assert f"fairlane_start_delay_seconds_count{{{labels}}} 3.0" in text
    assert 'fairlane_pool_size{worker="w"} 5.0' in text
    assert 'fairlane_worker_info{worker="w",mode="fifo"} 1.0' in text
    assert 'fairlane_capacity{worker="w",resource="tasks"} 20.0' in text
    assert 'fairlane_lane_most{worker="w",lane="standard",resource="tasks"} 20.0' in text
    assert "memory_mib" not in text  # A worker that counts jobs has none to show.
    assert "private" not in text
    assert "request-7" not in text


async def test_job_that_fails_on_being_cancelled_counts_as_cancelled(client: Client) -> None:
    """It would run again, but the database cancels it instead."""
    jobs, started, metrics = JobRegistry(), asyncio.Event(), Metrics()

    @jobs.job("send", Message, max_attempts=3)
    async def send(context: JobContext, payload: Message) -> None:
        started.set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            raise ConnectionError from None

    async with running(client, jobs, observers=[metrics]):
        submitted = await client.enqueue(send, Message("a"), tenant="acme")
        async with asyncio.timeout(10):
            await started.wait()
        await client.cancel(submitted.job_id, tenant="acme", actor="orla")
        assert (await finished(client, submitted.job_id)).state is JobState.CANCELLED
    text = metrics.prometheus()
    assert 'fairlane_attempts_total{kind="send",lane="standard",outcome="cancelled"} 1.0' in text
    assert 'outcome="retrying"' not in text


async def test_stopped_worker_leaves_no_wait_behind_that_would_raise_an_alarm(
    client: Client,
) -> None:
    jobs, metrics = define(seconds=0.3), Metrics()
    send = jobs.resolve("send", 1)
    settings = own(client, jobs_at_once=2, lanes="interactive:1-2")
    worker = Worker(client, jobs, settings=settings, name="w", observers=[metrics])
    task = asyncio.create_task(worker.run())
    for _ in range(3):
        await client.enqueue(send, Message("a"), tenant="acme")
    await eventually(lambda: 'fairlane_oldest_wait_seconds{worker="w"' in metrics.prometheus())
    worker.stop()
    async with asyncio.timeout(10):
        await task
    text = metrics.prometheus()
    assert 'fairlane_running_jobs{worker="w"} 0.0' in text
    assert "fairlane_oldest_wait_seconds{" not in text
    assert "fairlane_waiting_jobs{" not in text


async def test_events_carry_the_correlation_for_traces(client: Client) -> None:
    ended: list[AttemptEnded] = []

    async def observer(event: WorkerEvent) -> None:
        if isinstance(event, AttemptEnded):
            ended.append(event)

    await run(client, define(), ["a"], observer)
    (event,) = ended
    assert (event.job.correlation_id, event.outcome) == ("request-7", JobEvent.SUCCEEDED)
    assert event.duration_seconds >= 0


async def test_plain_function_that_returns_an_awaitable_receives_events(client: Client) -> None:
    received: list[WorkerEvent] = []

    async def export(event: WorkerEvent) -> None:
        received.append(event)

    def forward(event: WorkerEvent) -> Awaitable[None]:
        return export(event)

    await run(client, define(), ["a"], forward)
    assert any(isinstance(event, AttemptEnded) for event in received)


async def test_stalled_exporter_stops_neither_jobs_nor_renewals(
    client: Client, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    monkeypatch.setattr(observe, "EVENT_QUEUE_LENGTH", 5)
    monkeypatch.setattr(observe, "CLOSING_SECONDS", 0.05)
    release = threading.Event()
    dropped: list[int] = []

    def stalled(event: WorkerEvent) -> None:
        release.wait()

    async def healthy(event: WorkerEvent) -> None:
        if isinstance(event, WorkerSampled):
            dropped.append(event.events_dropped)

    # Each job lasts longer than a lease, so it succeeds at once only if renewals went on.
    await run(client, define(seconds=2), ["a", "b"], stalled, healthy, lease_seconds=1.5)
    release.set()
    assert dropped[-1] > 0
    assert "Events are being dropped" in caplog.text
    assert "'a'" not in caplog.text


async def test_failing_exporter_is_logged_once_per_streak(
    client: Client, caplog: pytest.LogCaptureFixture
) -> None:
    def broken(event: WorkerEvent) -> None:
        raise ConnectionError("collector is down")

    await run(client, define(), ["a", "b", "c"], broken)
    assert caplog.text.count("An observer failed") == 1


def test_number_of_label_sets_is_bounded() -> None:
    metrics = Metrics()
    for number in range(500):
        job = JobReference(
            job_id="j",
            tenant="t",
            owner=None,
            correlation_id=None,
            kind=f'kind"{number}',
            lane=Lane.STANDARD,
            attempt=1,
        )
        metrics(AttemptEnded(job=job, outcome=JobEvent.SUCCEEDED, duration_seconds=1.0))
    lines = [
        line for line in metrics.prometheus().splitlines() if line.startswith("fairlane_attempts")
    ]
    assert len(lines) == 101
    assert any('kind="other"' in line and line.endswith(" 400.0") for line in lines)
    assert 'kind="kind\\"0"' in lines[0]
