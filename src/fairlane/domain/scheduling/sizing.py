"""Turns the sums that were seen into a size for a worker, without changing any worker."""

from dataclasses import dataclass

from fairlane.domain.scheduling.fit import (
    AskedSize,
    Suggestion,
    asked_worker,
    refuse_impossible,
    suggestion_of,
)
from fairlane.domain.scheduling.queue_limit import QueueLimit, limit_of
from fairlane.domain.scheduling.seen import Demand, WorkerSeen


@dataclass(frozen=True, slots=True, kw_only=True)
class CapacityReport:
    """What an operator needs to choose the size of a worker."""

    demand: Demand
    workers: tuple[WorkerSeen, ...]
    limit: QueueLimit
    suggestion: Suggestion
    asked: AskedSize


def report_of(demand: Demand, *, asked: AskedSize | None = None) -> CapacityReport:
    """Return the capacity report for these sums.

    ``asked`` is a size to try. A size in which a seen job can never fit is refused by name.
    """
    asked = asked or AskedSize()
    refuse_impossible(demand.kinds, asked)
    workers = (
        tuple(asked_worker(worker, asked) for worker in demand.workers)
        if asked.given
        else demand.workers
    )
    return CapacityReport(
        demand=demand,
        workers=workers,
        limit=limit_of(demand, workers, asked),
        suggestion=suggestion_of(demand),
        asked=asked,
    )
