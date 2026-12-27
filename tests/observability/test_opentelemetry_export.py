"""OpenTelemetry export never delays a job, and never records private data."""

import asyncio
import threading
from collections.abc import AsyncIterator

import pytest
import pytest_asyncio

from fairlane import (
    Client,
    ErrorCode,
    JobContext,
    JobRegistry,
    Metrics,
    OpenTelemetry,
    Settings,
    Worker,
)
from fairlane.application import observe
from fairlane.domain.events import (
    AttemptEnded,
    AttemptStarted,
    JobReference,
    Observer,
    WorkerEvent,
    WorkerSampled,
)
from fairlane.domain.jobs.entities import JobEvent, Lane
from fairlane.domain.jobs.ports import PoolUsage
from fairlane.domain.metrics import MOST_KINDS
from fairlane.domain.scheduling.capacity import Capacity, LaneRoom, Mode
from fairlane.domain.scheduling.resources import Resources
from support.databases import Database
from support.jobs import Message
from support.workers import finished, own

pytest.importorskip("opentelemetry")

from observability.fakes import FakeMeterProvider, FakeSpan, FakeTracerProvider

TRACEPARENT = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"
TRACE_ID = 0x0AF7651916CD43DD8448EB211C80319C
PARENT_SPAN = 0xB7AD6B7169203331


@pytest_asyncio.fixture
async def client(database: Database) -> AsyncIterator[Client]:
    settings = Settings(poll_seconds=0.02, report_seconds=0.02)
    async with Client.connect(database.url, settings=settings) as connected:
        await connected.migrate()
        yield connected


def providers() -> tuple[FakeTracerProvider, FakeMeterProvider, OpenTelemetry]:
    traces, meters = FakeTracerProvider(), FakeMeterProvider()
    observer = OpenTelemetry(tracer_provider=traces, meter_provider=meters)
    return traces, meters, observer


def job(
    *,
    job_id: str = "job-1",
    kind: str = "send",
    correlation_id: str | None = "request-7",
) -> JobReference:
    return JobReference(
        job_id=job_id,
        tenant="private-tenant",
        owner="private-owner",
        correlation_id=correlation_id,
        kind=kind,
        lane=Lane.STANDARD,
        attempt=1,
    )


async def run(
    client: Client,
    texts: list[str],
    *observers: Observer,
    seconds: float = 0.0,
    **changes: float,
) -> None:
    jobs = JobRegistry()

    @jobs.job("send", Message, max_attempts=1)
    async def send(context: JobContext, payload: Message) -> None:
        await asyncio.sleep(seconds)
        if payload.text == "fail":
            raise RuntimeError("secret-error-text")

    definition = jobs.resolve("send", 1)
    worker = Worker(client, jobs, settings=own(client, **changes), name="w", observers=observers)
    task = asyncio.create_task(worker.run())
    for text in texts:
        submitted = await client.enqueue(
            definition,
            Message(text),
            tenant="private-tenant",
            owner="private-owner",
            correlation_id="request-7",
        )
        job = await finished(client, submitted.job_id, tenant="private-tenant")
        assert job.outcome.error_code != ErrorCode.WORKER_LOST
    worker.stop()
    async with asyncio.timeout(10):
        await task


def test_attempt_span_keeps_its_duration_and_hides_private_fields() -> None:
    traces, meters, observer = providers()
    reference = job()
    observer(AttemptStarted(job=reference, waited_seconds=0.2))
    observer(AttemptEnded(job=reference, outcome=JobEvent.SUCCEEDED, duration_seconds=1.5))
    (span,) = traces.spans
    assert span.name == "process send"
    assert span.attributes["fairlane.job.kind"] == "send"
    assert span.attributes["fairlane.job.lane"] == "standard"
    assert span.attributes["fairlane.job.attempt"] == 1
    assert span.attributes["fairlane.job.id"] == "job-1"
    assert span.attributes["fairlane.job.outcome"] == "succeeded"
    assert span.attributes["fairlane.job.correlation_id"] == "request-7"
    assert "fairlane.job.tenant" not in span.attributes
    assert "fairlane.job.owner" not in span.attributes
    assert span.start_time is not None
    assert span.end_time is not None
    assert span.end_time - span.start_time == 1_500_000_000
    recorded = " ".join(str(value) for value in span.attributes.values())
    assert "private-tenant" not in recorded
    assert "private-owner" not in recorded
    assert "secret" not in recorded
    kinds = {measure.attributes.get("kind") for measure in meters.meter.measures}
    assert kinds == {"send"}
    for measure in meters.meter.measures:
        assert "job-1" not in measure.attributes.values()
        assert "private-tenant" not in measure.attributes.values()


def test_tenant_and_owner_appear_only_when_asked() -> None:
    traces, meters = FakeTracerProvider(), FakeMeterProvider()
    observer = OpenTelemetry(
        include_tenant=True,
        include_owner=True,
        tracer_provider=traces,
        meter_provider=meters,
    )
    observer(AttemptEnded(job=job(), outcome=JobEvent.FAILED, duration_seconds=0.1))
    (span,) = traces.spans
    assert span.attributes["fairlane.job.tenant"] == "private-tenant"
    assert span.attributes["fairlane.job.owner"] == "private-owner"


def test_traceparent_joins_the_trace_and_a_wrong_value_does_not_break() -> None:
    traces, _, observer = providers()
    observer(
        AttemptEnded(
            job=job(correlation_id=TRACEPARENT),
            outcome=JobEvent.SUCCEEDED,
            duration_seconds=0.1,
        )
    )
    observer(
        AttemptEnded(
            job=job(
                job_id="job-2",
                correlation_id="00-00000000000000000000000000000000-0000000000000000-01",
            ),
            outcome=JobEvent.SUCCEEDED,
            duration_seconds=0.1,
        )
    )
    joined, broken = traces.spans
    assert joined.parent_trace_id == TRACE_ID
    assert joined.parent_span_id == PARENT_SPAN
    assert "fairlane.job.correlation_id" not in joined.attributes
    assert broken.parent_trace_id is None
    assert broken.attributes["fairlane.job.correlation_id"].startswith("00-0000")


def test_kinds_beyond_the_limit_share_the_label_other() -> None:
    _, meters, observer = providers()
    for number in range(MOST_KINDS + 5):
        observer(
            AttemptEnded(
                job=job(kind=f"kind{number}", job_id=f"job-{number}"),
                outcome=JobEvent.SUCCEEDED,
                duration_seconds=0.1,
            )
        )
    kinds = {measure.attributes["kind"] for measure in meters.meter.measures}
    assert "other" in kinds
    assert len(kinds) == MOST_KINDS + 1


def test_worker_sample_metrics_never_carry_ids() -> None:
    _, meters, observer = providers()
    observer(
        WorkerSampled(
            worker="w",
            running=2,
            used={"standard": Resources(tasks=2)},
            used_by_compute=Resources(),
            capacity=Capacity(
                mode=Mode.FIFO,
                total=Resources(tasks=20),
                lanes={"standard": LaneRoom()},
            ),
            pool=PoolUsage(size=5, in_use=1, waiting=0),
            waiting={},
            oldest_wait_seconds={"standard": 3.0},
            wakeups_degraded=False,
            events_dropped=4,
        )
    )
    collected = meters.meter.collect()
    assert collected["fairlane.events_dropped"][0].value == 4
    for observations in collected.values():
        for observation in observations:
            attributes = observation.attributes or {}
            assert "job_id" not in attributes
            assert "tenant" not in attributes
            assert "private-tenant" not in attributes.values()


async def test_worker_records_a_span_and_metrics_without_private_data(client: Client) -> None:
    traces, meters, observer = providers()
    await run(client, ["private-text"], observer)
    assert traces.spans
    span = traces.spans[0]
    text = " ".join(str(value) for value in span.attributes.values())
    assert "private-text" not in text
    assert "private-tenant" not in text
    collected = meters.meter.collect()
    dropped = collected["fairlane.events_dropped"]
    assert dropped
    for observations in collected.values():
        for observation in observations:
            attributes = observation.attributes or {}
            assert "private-tenant" not in attributes.values()
            assert "job-1" not in str(attributes)


async def test_stalled_exporter_stops_neither_jobs_nor_renewals(
    client: Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(observe, "EVENT_QUEUE_LENGTH", 5)
    monkeypatch.setattr(observe, "CLOSING_SECONDS", 0.05)
    release = threading.Event()
    dropped: list[int] = []
    traces, _meters, observer = providers()

    original = FakeSpan.end

    def stalled(self: FakeSpan, end_time: int | None = None) -> None:
        release.wait()
        original(self, end_time)

    monkeypatch.setattr(FakeSpan, "end", stalled)

    async def healthy(event: WorkerEvent) -> None:
        if isinstance(event, WorkerSampled):
            dropped.append(event.events_dropped)

    try:
        # Each job lasts longer than a lease, so it ends well only if renewals went on.
        await run(client, ["a", "b"], observer, healthy, seconds=2, lease_seconds=1.5)
    finally:
        release.set()
    assert dropped[-1] > 0
    assert len(traces.spans) <= 5 + 4


async def test_full_buffer_drops_events_and_keeps_memory_bounded(
    client: Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(observe, "EVENT_QUEUE_LENGTH", 3)
    monkeypatch.setattr(observe, "CLOSING_SECONDS", 0.05)
    release = threading.Event()
    traces, _meters, observer = providers()
    original = FakeSpan.end

    def stalled(self: FakeSpan, end_time: int | None = None) -> None:
        release.wait()
        original(self, end_time)

    monkeypatch.setattr(FakeSpan, "end", stalled)
    metrics = Metrics()
    try:
        await run(client, ["a", "b", "c", "d"], observer, metrics, seconds=0.0)
    finally:
        release.set()
    assert "fairlane_events_dropped_total" in metrics.prometheus()
    assert any(
        line.startswith("fairlane_events_dropped_total") and not line.endswith(" 0.0")
        for line in metrics.prometheus().splitlines()
    )
    assert len(traces.spans) <= 20
