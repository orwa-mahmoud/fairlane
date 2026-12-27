"""Turns the sums that were seen into a size for a worker, without changing any worker."""

from dataclasses import dataclass, field
from datetime import datetime

from fairlane.domain.scheduling.fit import (
    AskedSize,
    Suggestion,
    asked_fits,
    asked_room,
    refused_size,
    suggestion_of,
)
from fairlane.domain.scheduling.queue_limit import QueueLimit, limit_of, limit_text
from fairlane.domain.scheduling.seen import (
    Demand,
    KindSeen,
    WorkerSeen,
    asked_worker,
    oldest_wait,
)
from fairlane.errors import ConfigurationError


@dataclass(frozen=True, slots=True, kw_only=True)
class CapacityReport:
    """What an operator needs to choose the size of a worker."""

    window_starts_at: datetime
    window_ends_at: datetime
    attempts: int
    history_rows: int
    history_cut: bool
    waiting_cut: bool
    kinds: tuple[KindSeen, ...]
    workers: tuple[WorkerSeen, ...]
    waiting: int
    oldest_wait_seconds: float | None
    oldest_wait_lane: str | None
    oldest_wait_kind: str | None
    limit: QueueLimit
    bottleneck: str
    refused: str | None
    suggestion: Suggestion
    asked: AskedSize = field(default_factory=AskedSize)


def report_of(demand: Demand, *, asked: AskedSize | None = None) -> CapacityReport:
    """Return the capacity report for these sums.

    ``asked`` is a size to try. A size in which a seen job can never fit is refused by name.
    """
    asked = asked or AskedSize()
    workers = tuple(_under_asked(worker, asked) for worker in demand.workers)
    refused = refused_size(demand.kinds, workers, asked)
    oldest = oldest_wait(demand.waiting)
    limit = limit_of(
        demand,
        workers,
        refused=refused,
        asked_fits=asked_fits(asked),
        asked_jobs_at_once=asked.jobs_at_once,
        asked_cpu_millicores=asked.cpu_millicores,
        asked_memory_mib=asked.memory_mib,
    )
    extra = _current_waits(demand)
    return CapacityReport(
        window_starts_at=demand.window_starts_at,
        window_ends_at=demand.window_ends_at,
        attempts=demand.attempts,
        history_rows=demand.history_rows,
        history_cut=demand.history_cut,
        waiting_cut=demand.waiting_cut,
        kinds=demand.kinds,
        workers=workers,
        waiting=demand.waiting_jobs,
        oldest_wait_seconds=None
        if oldest is None
        else max(0.0, (demand.window_ends_at - oldest.oldest_due_at).total_seconds()),
        oldest_wait_lane=None if oldest is None else oldest.lane,
        oldest_wait_kind=None if oldest is None else oldest.kind,
        limit=limit,
        bottleneck=limit_text(limit),
        refused=refused,
        suggestion=suggestion_of(
            demand.kinds,
            demand.workers,
            demand.waiting,
            window_seconds=demand.window_seconds,
            now_waits=extra,
        ),
        asked=asked,
    )


def require_possible(report: CapacityReport) -> None:
    """Refuse a size in which a seen job can never run."""
    if report.refused is not None:
        raise ConfigurationError(report.refused)


def _under_asked(worker: WorkerSeen, asked: AskedSize) -> WorkerSeen:
    if not asked_fits(asked):
        return worker
    mode, total, same = asked_room(asked, worker)
    return asked_worker(worker, mode=mode, total=total, same_mode=same)


def _current_waits(demand: Demand) -> dict[str, float]:
    waits: dict[str, float] = {}
    for job in demand.waiting:
        seconds = max(0.0, (demand.window_ends_at - job.oldest_due_at).total_seconds())
        waits[job.lane] = max(waits.get(job.lane, 0.0), seconds)
    return waits
