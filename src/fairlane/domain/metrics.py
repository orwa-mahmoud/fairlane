"""Limits and readings that every metrics observer shares."""

from collections.abc import Callable, Mapping, Sequence
from typing import Final

from fairlane.domain.events import WorkerSampled
from fairlane.domain.scheduling.capacity import Capacity
from fairlane.domain.scheduling.resources import Resources

BUCKETS: Final = (0.01, 0.05, 0.1, 0.5, 1.0, 5.0, 15.0, 60.0, 300.0, 1800.0)
MOST_KINDS: Final = 100
OTHER: Final = "other"

type Labels = tuple[tuple[str, str], ...]
type Values = Sequence[tuple[Labels, float]]


def kind_label(kind: str, known: set[str]) -> str:
    """Return ``kind``, or ``other`` once too many kinds have been seen."""
    if kind not in known and len(known) >= MOST_KINDS:
        kind = OTHER
    known.add(kind)
    return kind


def amounts(amount: Resources, capacity: Capacity) -> Values:
    """Return one value for each resource that the worker's mode counts."""
    return [
        ((("resource", dimension.value),), amount.amount(dimension))
        for dimension in capacity.counted
    ]


def in_lanes(amounts_by_lane: Mapping[str, Resources], capacity: Capacity) -> Values:
    return [
        ((("lane", lane), *labels), value)
        for lane, amount in amounts_by_lane.items()
        for labels, value in amounts(amount, capacity)
    ]


def lanes_kept(sample: WorkerSampled) -> Values:
    kept = {lane: room.kept for lane, room in sample.capacity.lanes.items()}
    return in_lanes(kept, sample.capacity)


def lanes_most(sample: WorkerSampled) -> Values:
    capacity = sample.capacity
    return in_lanes({lane: capacity.obtainable(lane) for lane in capacity.lanes}, capacity)


def waiting(sample: WorkerSampled) -> Values:
    return [
        ((("lane", lane), ("reason", reason.value)), count)
        for (lane, reason), count in sample.waiting.items()
    ]


WORKER_READINGS: Final[Mapping[str, tuple[str, Callable[[WorkerSampled], Values]]]] = {
    "worker_info": ("gauge", lambda sample: [((("mode", sample.capacity.mode.value),), 1.0)]),
    "running_jobs": ("gauge", lambda sample: [((), float(sample.running))]),
    "reserved": ("gauge", lambda sample: in_lanes(sample.used, sample.capacity)),
    "capacity": ("gauge", lambda sample: amounts(sample.capacity.total, sample.capacity)),
    "lane_kept": ("gauge", lanes_kept),
    "lane_most": ("gauge", lanes_most),
    "compute_reserved": ("gauge", lambda sample: amounts(sample.used_by_compute, sample.capacity)),
    "compute_most": (
        "gauge",
        lambda sample: amounts(
            sample.capacity.compute_most or sample.capacity.total, sample.capacity
        ),
    ),
    "waiting_jobs": ("gauge", waiting),
    "oldest_wait_seconds": (
        "gauge",
        lambda sample: [
            ((("lane", lane),), age) for lane, age in sample.oldest_wait_seconds.items()
        ],
    ),
    "pool_size": ("gauge", lambda sample: [((), float(sample.pool.size))]),
    "pool_in_use": ("gauge", lambda sample: [((), float(sample.pool.in_use))]),
    "pool_waiting": ("gauge", lambda sample: [((), float(sample.pool.waiting))]),
    "pool_lent": ("counter", lambda sample: [((), float(sample.pool.lent))]),
    "pool_lent_seconds": ("counter", lambda sample: [((), sample.pool.lent_seconds)]),
    "wakeups_degraded": ("gauge", lambda sample: [((), float(sample.wakeups_degraded))]),
    "events_dropped": ("counter", lambda sample: [((), float(sample.events_dropped))]),
}
"""The type of each reading of a worker, and its values without the worker's name."""
