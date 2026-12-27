"""An observer that counts events and prints them in the Prometheus text format."""

import threading
from bisect import bisect_left
from collections import defaultdict
from collections.abc import Iterator
from typing import Final

from fairlane.domain import metrics as shared
from fairlane.domain.events import (
    AttemptEnded,
    AttemptStarted,
    JobLost,
    WorkerEvent,
    WorkerSampled,
)

BUCKETS = shared.BUCKETS
MOST_KINDS = shared.MOST_KINDS
OTHER = shared.OTHER

PROMETHEUS_WORKER_NAMES: Final = {
    "worker_info": "fairlane_worker_info",
    "running_jobs": "fairlane_running_jobs",
    "reserved": "fairlane_reserved",
    "capacity": "fairlane_capacity",
    "lane_kept": "fairlane_lane_kept",
    "lane_most": "fairlane_lane_most",
    "compute_reserved": "fairlane_compute_reserved",
    "compute_most": "fairlane_compute_most",
    "waiting_jobs": "fairlane_waiting_jobs",
    "oldest_wait_seconds": "fairlane_oldest_wait_seconds",
    "pool_size": "fairlane_pool_size",
    "pool_in_use": "fairlane_pool_in_use",
    "pool_waiting": "fairlane_pool_waiting",
    "pool_lent": "fairlane_pool_lent_total",
    "pool_lent_seconds": "fairlane_pool_lent_seconds_total",
    "wakeups_degraded": "fairlane_wakeups_degraded",
    "events_dropped": "fairlane_events_dropped_total",
}


class _Histogram:
    def __init__(self) -> None:
        self.counts = [0] * (len(BUCKETS) + 1)
        self.total = 0.0

    def add(self, value: float) -> None:
        self.counts[bisect_left(BUCKETS, value)] += 1
        self.total += value


class Metrics:
    """Pass an instance to a worker's ``observers`` and serve ``prometheus()``.

    Labels are the job kind, the lane, an outcome, a reason, a resource, the worker and its
    mode. Tenants, job ids and correlation ids never become labels. Kinds beyond the first hundred
    share the label ``other``. Resources are those that the worker's mode counts: ``tasks``, or
    ``cpu_millicores`` and ``memory_mib``.
    """

    def __init__(self) -> None:
        self._lock = threading.Lock()  # Events come from a thread, and readers from anywhere.
        self._ended: dict[shared.Labels, int] = defaultdict(int)
        self._lost: dict[shared.Labels, int] = defaultdict(int)
        self._waits: dict[shared.Labels, _Histogram] = defaultdict(_Histogram)
        self._durations: dict[shared.Labels, _Histogram] = defaultdict(_Histogram)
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

    def _job_labels(self, event: AttemptStarted | AttemptEnded | JobLost) -> shared.Labels:
        return (("kind", shared.kind_label(event.job.kind, self._kinds)), ("lane", event.job.lane))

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
        for key, (kind, values_of) in shared.WORKER_READINGS.items():
            name = PROMETHEUS_WORKER_NAMES[key]
            yield f"# TYPE {name} {kind}"
            for worker, sample in self._samples.items():
                for labels, value in values_of(sample):
                    yield _line(name, (("worker", worker), *labels), value)


def _histogram_lines(name: str, labels: shared.Labels, histogram: _Histogram) -> Iterator[str]:
    running = 0
    for limit, count in zip((*BUCKETS, "+Inf"), histogram.counts, strict=True):
        running += count
        yield _line(f"{name}_bucket", (*labels, ("le", str(limit))), running)
    yield _line(f"{name}_sum", labels, histogram.total)
    yield _line(f"{name}_count", labels, running)


def _line(name: str, labels: shared.Labels, value: float) -> str:
    text = ",".join(f'{label}="{_escaped(content)}"' for label, content in labels)
    return f"{name}{{{text}}} {float(value)!r}"


def _escaped(text: str) -> str:
    return text.replace("\\", "\\\\").replace('"', '\\"').replace("\n", "\\n")
