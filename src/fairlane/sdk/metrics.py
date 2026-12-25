"""An observer that counts events and prints them in the Prometheus text format."""

import threading
from bisect import bisect_left
from collections import defaultdict
from collections.abc import Callable, Iterator, Mapping, Sequence
from typing import Final

from fairlane.domain.events import (
    AttemptEnded,
    AttemptStarted,
    JobLost,
    WorkerEvent,
    WorkerSampled,
)
from fairlane.domain.scheduling.capacity import Capacity
from fairlane.domain.scheduling.resources import Resources

BUCKETS: Final = (0.01, 0.05, 0.1, 0.5, 1.0, 5.0, 15.0, 60.0, 300.0, 1800.0)
MOST_KINDS: Final = 100
OTHER: Final = "other"

type Labels = tuple[tuple[str, str], ...]
type Values = Sequence[tuple[Labels, float]]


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
        return (("kind", kind), ("lane", event.job.lane))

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
        for name, (kind, values_of) in _WORKER_METRICS.items():
            yield f"# TYPE {name} {kind}"
            for worker, sample in self._samples.items():
                for labels, value in values_of(sample):
                    yield _line(name, (("worker", worker), *labels), value)


def _amounts(amount: Resources, capacity: Capacity) -> Values:
    """Return one value for each resource that the worker's mode counts."""
    return [((("resource", d.value),), amount.amount(d)) for d in capacity.counted]


def _in_lanes(amounts: Mapping[str, Resources], capacity: Capacity) -> Values:
    return [
        ((("lane", lane), *labels), value)
        for lane, amount in amounts.items()
        for labels, value in _amounts(amount, capacity)
    ]


def _lanes_kept(sample: WorkerSampled) -> Values:
    kept = {lane: room.kept for lane, room in sample.capacity.lanes.items()}
    return _in_lanes(kept, sample.capacity)


def _lanes_most(sample: WorkerSampled) -> Values:
    capacity = sample.capacity
    return _in_lanes({lane: capacity.obtainable(lane) for lane in capacity.lanes}, capacity)


def _waiting(sample: WorkerSampled) -> Values:
    return [
        ((("lane", lane), ("reason", reason.value)), count)
        for (lane, reason), count in sample.waiting.items()
    ]


_WORKER_METRICS: Final[Mapping[str, tuple[str, Callable[[WorkerSampled], Values]]]] = {
    "fairlane_worker_info": ("gauge", lambda s: [((("mode", s.capacity.mode.value),), 1)]),
    "fairlane_running_jobs": ("gauge", lambda s: [((), s.running)]),
    "fairlane_reserved": ("gauge", lambda s: _in_lanes(s.used, s.capacity)),
    "fairlane_capacity": ("gauge", lambda s: _amounts(s.capacity.total, s.capacity)),
    "fairlane_lane_kept": ("gauge", _lanes_kept),
    "fairlane_lane_most": ("gauge", _lanes_most),
    "fairlane_compute_reserved": ("gauge", lambda s: _amounts(s.used_by_compute, s.capacity)),
    "fairlane_compute_most": (
        "gauge",
        lambda s: _amounts(s.capacity.compute_most or s.capacity.total, s.capacity),
    ),
    "fairlane_waiting_jobs": ("gauge", _waiting),
    "fairlane_oldest_wait_seconds": (
        "gauge",
        lambda s: [((("lane", lane),), age) for lane, age in s.oldest_wait_seconds.items()],
    ),
    "fairlane_pool_size": ("gauge", lambda s: [((), s.pool.size)]),
    "fairlane_pool_in_use": ("gauge", lambda s: [((), s.pool.in_use)]),
    "fairlane_pool_waiting": ("gauge", lambda s: [((), s.pool.waiting)]),
    "fairlane_pool_lent_total": ("counter", lambda s: [((), s.pool.lent)]),
    "fairlane_pool_lent_seconds_total": ("counter", lambda s: [((), s.pool.lent_seconds)]),
    "fairlane_wakeups_degraded": ("gauge", lambda s: [((), s.wakeups_degraded)]),
    "fairlane_events_dropped_total": ("counter", lambda s: [((), s.events_dropped)]),
}
"""The type of each metric that a worker reports, and its values without the worker's name."""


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
