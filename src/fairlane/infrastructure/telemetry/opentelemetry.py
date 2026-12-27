"""Turns worker events into OpenTelemetry spans and metrics.

The application chooses the exporter, the endpoint and the sampling with its own OpenTelemetry
SDK. This observer only uses the API.
"""

import threading
import time
from collections.abc import Callable, Iterable
from importlib.metadata import version
from typing import Final

from opentelemetry import metrics, trace
from opentelemetry.context import Context
from opentelemetry.metrics import CallbackOptions, Counter, Histogram, Meter, Observation
from opentelemetry.trace import Link, SpanKind, Status, StatusCode, Tracer
from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator

from fairlane.domain.events import (
    EVENT_QUEUE_LENGTH,
    AttemptEnded,
    AttemptStarted,
    JobLost,
    JobReference,
    WorkerEvent,
    WorkerSampled,
)
from fairlane.domain.jobs.entities import JobEvent
from fairlane.domain.metrics import BUCKETS, WORKER_READINGS, Values, kind_label

NANOSECONDS: Final = 1_000_000_000
INSTRUMENT: Final = "fairlane"
FAILED: Final = frozenset({JobEvent.FAILED, JobEvent.UNCERTAIN, JobEvent.LEASE_LOST})
PARENT: Final = TraceContextTextMapPropagator()
NO_PARENT: Final = Context()

OPENTELEMETRY_WORKER_NAMES: Final = {
    "worker_info": "fairlane.worker.info",
    "running_jobs": "fairlane.running_jobs",
    "reserved": "fairlane.reserved",
    "capacity": "fairlane.capacity",
    "lane_kept": "fairlane.lane_kept",
    "lane_most": "fairlane.lane_most",
    "compute_reserved": "fairlane.compute_reserved",
    "compute_most": "fairlane.compute_most",
    "waiting_jobs": "fairlane.waiting_jobs",
    "oldest_wait_seconds": "fairlane.oldest_wait",
    "pool_size": "fairlane.pool.size",
    "pool_in_use": "fairlane.pool.in_use",
    "pool_waiting": "fairlane.pool.waiting",
    "pool_lent": "fairlane.pool.lent",
    "pool_lent_seconds": "fairlane.pool.lent_seconds",
    "wakeups_degraded": "fairlane.wakeups_degraded",
    "events_dropped": "fairlane.events_dropped",
}
OPENTELEMETRY_UNITS: Final = {
    "oldest_wait_seconds": "s",
    "pool_lent_seconds": "s",
}


class OpenTelemetry:
    """Pass an instance to a worker's ``observers``.

    Each attempt becomes one span, from its start to its end. A ``correlation_id`` that is a W3C
    ``traceparent`` joins that trace; any other value is an attribute. Tenant and owner stay off
    unless asked for. Metric attributes never hold a job id, a tenant or an owner.
    """

    def __init__(
        self,
        *,
        include_tenant: bool = False,
        include_owner: bool = False,
        tracer_provider: trace.TracerProvider | None = None,
        meter_provider: metrics.MeterProvider | None = None,
    ) -> None:
        library = version("fairlane")
        self._include_tenant = include_tenant
        self._include_owner = include_owner
        self._tracer: Tracer = trace.get_tracer(
            INSTRUMENT, library, tracer_provider=tracer_provider
        )
        meter: Meter = metrics.get_meter(INSTRUMENT, library, meter_provider=meter_provider)
        self._attempts: Counter = meter.create_counter("fairlane.attempts", unit="1")
        self._lost: Counter = meter.create_counter("fairlane.lost_jobs", unit="1")
        self._waits: Histogram = meter.create_histogram(
            "fairlane.start_delay",
            unit="s",
            explicit_bucket_boundaries_advisory=BUCKETS,
        )
        self._durations: Histogram = meter.create_histogram(
            "fairlane.attempt.duration",
            unit="s",
            explicit_bucket_boundaries_advisory=BUCKETS,
        )
        self._lock = threading.Lock()
        self._samples: dict[str, WorkerSampled] = {}
        self._kinds: set[str] = set()
        self._started: dict[tuple[str, int], int] = {}
        self._watch(meter)

    def __call__(self, event: WorkerEvent) -> None:
        match event:
            case AttemptStarted():
                self._attempt_started(event)
            case AttemptEnded():
                self._attempt_ended(event)
            case JobLost():
                self._job_lost(event)
            case WorkerSampled():
                with self._lock:
                    self._samples[event.worker] = event

    def _attempt_started(self, event: AttemptStarted) -> None:
        started = time.time_ns()
        with self._lock:
            self._waits.record(event.waited_seconds, attributes=_metric_labels(event, self._kinds))
            self._remember_start(event.job, started)

    def _attempt_ended(self, event: AttemptEnded) -> None:
        ended = time.time_ns()
        duration = max(0.0, event.duration_seconds)
        with self._lock:
            started = self._started.pop(_attempt_key(event.job), None)
            labels = _metric_labels(event, self._kinds)
            self._durations.record(duration, attributes=labels)
            self._attempts.add(1, attributes={**labels, "outcome": event.outcome.value})
        if started is None:
            started = ended - int(duration * NANOSECONDS)
        else:
            ended = started + int(duration * NANOSECONDS)
        self._span(event.job, event.outcome, started, ended)

    def _job_lost(self, event: JobLost) -> None:
        now = time.time_ns()
        with self._lock:
            labels = _metric_labels(event, self._kinds)
            self._lost.add(1, attributes={**labels, "outcome": event.outcome.value})
        self._span(event.job, event.outcome, now, now)

    def _remember_start(self, job: JobReference, started: int) -> None:
        """Keep no more starts than the observer queue can hold, so a dropped end cannot grow."""
        key = _attempt_key(job)
        if key not in self._started and len(self._started) >= EVENT_QUEUE_LENGTH:
            del self._started[next(iter(self._started))]
        self._started[key] = started

    def _span(self, job: JobReference, outcome: JobEvent, started: int, ended: int) -> None:
        parent, attributes = self._trace(job)
        attributes["fairlane.job.outcome"] = outcome.value
        span = self._tracer.start_span(
            f"process {job.kind}",
            context=parent,
            kind=SpanKind.CONSUMER,
            attributes=attributes,
            links=_links(parent),
            start_time=started,
        )
        if outcome in FAILED:
            span.set_status(Status(StatusCode.ERROR, outcome.value))
        span.end(end_time=ended)

    def _trace(self, job: JobReference) -> tuple[Context, dict[str, str | int]]:
        attributes: dict[str, str | int] = {
            "fairlane.job.kind": job.kind,
            "fairlane.job.lane": job.lane,
            "fairlane.job.attempt": job.attempt,
            "fairlane.job.id": job.job_id,
            "messaging.operation.name": "process",
            "messaging.operation.type": "process",
            "messaging.system.name": "fairlane",
            "messaging.destination.name": job.lane,
        }
        if self._include_tenant and job.tenant is not None:
            attributes["fairlane.job.tenant"] = job.tenant
        if self._include_owner and job.owner is not None:
            attributes["fairlane.job.owner"] = job.owner
        parent = _parent(job.correlation_id)
        if parent is None:
            if job.correlation_id is not None:
                attributes["fairlane.job.correlation_id"] = job.correlation_id
            return NO_PARENT, attributes
        return parent, attributes

    def _watch(self, meter: Meter) -> None:
        for key, (kind, values_of) in WORKER_READINGS.items():
            name = OPENTELEMETRY_WORKER_NAMES[key]
            unit = OPENTELEMETRY_UNITS.get(key, "1")
            callback = self._reading(values_of)
            if kind == "counter":
                meter.create_observable_counter(name, callbacks=[callback], unit=unit)
            else:
                meter.create_observable_gauge(name, callbacks=[callback], unit=unit)

    def _reading(
        self, values_of: Callable[[WorkerSampled], Values]
    ) -> Callable[[CallbackOptions], Iterable[Observation]]:
        def observe(_options: CallbackOptions) -> Iterable[Observation]:
            readings: list[Observation] = []
            with self._lock:
                samples = tuple(self._samples.values())
            for sample in samples:
                for labels, value in values_of(sample):
                    readings.append(
                        Observation(value, attributes={"worker": sample.worker, **dict(labels)})
                    )
            return readings

        return observe


def _attempt_key(job: JobReference) -> tuple[str, int]:
    return (job.job_id, job.attempt)


def _metric_labels(
    event: AttemptStarted | AttemptEnded | JobLost, known: set[str]
) -> dict[str, str]:
    return {"kind": kind_label(event.job.kind, known), "lane": event.job.lane}


def _parent(correlation_id: str | None) -> Context | None:
    if correlation_id is None:
        return None
    extracted = PARENT.extract({"traceparent": correlation_id}, context=Context())
    span = trace.get_current_span(extracted).get_span_context()
    if not span.is_valid:
        return None
    return extracted


def _links(parent: Context) -> tuple[Link, ...]:
    span = trace.get_current_span(parent).get_span_context()
    if not span.is_valid:
        return ()
    return (Link(span),)
