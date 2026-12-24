"""An observer that counts events and prints them in the Prometheus text format."""

import threading
from bisect import bisect_left
from collections import defaultdict
from collections.abc import Iterator
from typing import Final

from fairlane.domain.events import (
    AttemptEnded,
    AttemptStarted,
    JobLost,
    WorkerEvent,
    WorkerSampled,
)
from fairlane.domain.scheduling.resources import Dimension

BUCKETS: Final = (0.01, 0.05, 0.1, 0.5, 1.0, 5.0, 15.0, 60.0, 300.0, 1800.0)
MOST_KINDS: Final = 100
OTHER: Final = "other"

type Labels = tuple[tuple[str, str], ...]


class _Histogram:
    def __init__(self) -> None:
        self.counts = [0] * (len(BUCKETS) + 1)
        self.total = 0.0

    def add(self, value: float) -> None:
        self.counts[bisect_left(BUCKETS, value)] += 1
        self.total += value


class Metrics:
    """Pass an instance to a worker's ``observers`` and serve ``prometheus()``.

    Labels are the job kind, the lane, an outcome, a reason, a resource and the worker. Tenants,
    job ids and correlation ids never become labels. Kinds beyond the first hundred share the
    label ``other``.
    """

    def __init__(self) -> None:
        self._lock = threading.Lock()  # Events come from a thread, and readers from anywhere.
        self._ended: dict[Labels, int] = defaultdict(int)
        self._lost: dict[Labels, int] = defaultdict(int)
        self._waits: dict[Labels, _Histogram] = defaultdict(_Histogram)
        self._durations: dict[Labels, _Histogram] = defaultdict(_Histogram)
        self._samples: dict[str, WorkerSampled] = {}
        self._kinds: set[str] = set()

    def __call__(self, event: WorkerEvent) -> None:
        with self._lock:
            match event:
                case AttemptStarted():
                    self._waits[self._job_labels(event)].add(event.waited_seconds)
                case AttemptEnded():
                    labels = self._job_labels(event)
                    self._durations[labels].add(event.duration_seconds)
                    self._ended[(*labels, ("outcome", event.outcome.value))] += 1
                case JobLost():
                    labels = self._job_labels(event)
                    self._lost[(*labels, ("outcome", event.outcome.value))] += 1
                case WorkerSampled():
                    self._samples[event.worker] = event

    def prometheus(self) -> str:
        """Return every metric as text."""
        with self._lock:
            return "\n".join(self._lines()) + "\n"

    def _job_labels(self, event: AttemptStarted | AttemptEnded | JobLost) -> Labels:
        kind = event.job.kind
        if kind not in self._kinds and len(self._kinds) >= MOST_KINDS:
            kind = OTHER
        self._kinds.add(kind)
        return (("kind", kind), ("lane", event.job.lane.value))

    def _lines(self) -> Iterator[str]:
        for name, counts in (
            ("fairlane_attempts_total", self._ended),
            ("fairlane_lost_jobs_total", self._lost),
        ):
            yield f"# TYPE {name} counter"
            for labels, count in counts.items():
                yield _line(name, labels, count)
        for name, histograms in (
            ("fairlane_start_delay_seconds", self._waits),
            ("fairlane_attempt_duration_seconds", self._durations),
        ):
            yield f"# TYPE {name} histogram"
            for labels, histogram in histograms.items():
                yield from _histogram_lines(name, labels, histogram)
        for name, kind, values in self._worker_metrics():
            yield f"# TYPE {name} {kind}"
            for labels, value in values:
                yield _line(name, labels, value)

    def _worker_metrics(self) -> Iterator[tuple[str, str, list[tuple[Labels, float]]]]:
        samples = [((("worker", name),), sample) for name, sample in self._samples.items()]
        yield "fairlane_running_jobs", "gauge", [(w, s.running) for w, s in samples]
        yield (
            "fairlane_reserved",
            "gauge",
            [
                ((*w, ("lane", lane.value), ("resource", d.value)), amount.amount(d))
                for w, s in samples
                for lane, amount in s.used.items()
                for d in Dimension
            ],
        )
        yield (
            "fairlane_capacity",
            "gauge",
            [
                ((*w, ("resource", d.value)), s.usable.amount(d))
                for w, s in samples
                for d in Dimension
            ],
        )
        yield (
            "fairlane_waiting_jobs",
            "gauge",
            [
                ((*w, ("lane", lane.value), ("reason", reason.value)), count)
                for w, s in samples
                for (lane, reason), count in s.waiting.items()
            ],
        )
        yield (
            "fairlane_oldest_wait_seconds",
            "gauge",
            [
                ((*w, ("lane", lane.value)), age)
                for w, s in samples
                for lane, age in s.oldest_wait_seconds.items()
            ],
        )
        yield "fairlane_pool_size", "gauge", [(w, s.pool.size) for w, s in samples]
        yield "fairlane_pool_in_use", "gauge", [(w, s.pool.in_use) for w, s in samples]
        yield "fairlane_pool_waiting", "gauge", [(w, s.pool.waiting) for w, s in samples]
        yield "fairlane_pool_lent_total", "counter", [(w, s.pool.lent) for w, s in samples]
        yield (
            "fairlane_pool_lent_seconds_total",
            "counter",
            [(w, s.pool.lent_seconds) for w, s in samples],
        )
        yield "fairlane_wakeups_degraded", "gauge", [(w, s.wakeups_degraded) for w, s in samples]
        yield (
            "fairlane_events_dropped_total",
            "counter",
            [(w, s.events_dropped) for w, s in samples],
        )


def _histogram_lines(name: str, labels: Labels, histogram: _Histogram) -> Iterator[str]:
    running = 0
    for limit, count in zip((*BUCKETS, "+Inf"), histogram.counts, strict=True):
        running += count
        yield _line(f"{name}_bucket", (*labels, ("le", str(limit))), running)
    yield _line(f"{name}_sum", labels, histogram.total)
    yield _line(f"{name}_count", labels, running)


def _line(name: str, labels: Labels, value: float) -> str:
    text = ",".join(f'{label}="{_escaped(content)}"' for label, content in labels)
    return f"{name}{{{text}}} {float(value)!r}"


def _escaped(text: str) -> str:
    return text.replace("\\", "\\\\").replace('"', '\\"').replace("\n", "\\n")
