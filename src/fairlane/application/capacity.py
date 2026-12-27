"""Reads observed demand and turns it into the sums a capacity report needs."""

from datetime import timedelta

from fairlane.domain.jobs.ports import JobStore
from fairlane.domain.scheduling.fit import AskedSize, require_asked
from fairlane.domain.scheduling.seen import (
    HISTORY_ROWS,
    WAITING_ROWS,
    WINDOW_SECONDS,
    Demand,
    demand_of,
)
from fairlane.domain.scheduling.sizing import CapacityReport, report_of, require_possible
from fairlane.errors import InvalidJobError


async def read_demand(store: JobStore, *, window_seconds: float = WINDOW_SECONDS) -> Demand:
    """Read the queue and the workers, then reduce them to sums. Nothing is written."""
    if window_seconds <= 0:
        raise InvalidJobError("The window must be longer than zero seconds.")
    workers = tuple(await store.workers())
    ends = await store.clock_now()
    starts = ends - timedelta(seconds=window_seconds)
    attempts = tuple(await store.ended_attempts(since=starts, limit=HISTORY_ROWS + 1))
    waiting = tuple(await store.due_waiting(limit=WAITING_ROWS + 1))
    return demand_of(
        window_starts_at=starts,
        window_ends_at=ends,
        attempts=attempts[:HISTORY_ROWS],
        history_cut=len(attempts) > HISTORY_ROWS,
        waiting=waiting[:WAITING_ROWS],
        waiting_cut=len(waiting) > WAITING_ROWS,
        workers=workers,
    )


def advise(demand: Demand, *, asked: AskedSize | None = None) -> CapacityReport:
    """Advise from sums already read. A size that cannot hold a seen job is refused."""
    asked = asked or AskedSize()
    if (
        asked.jobs_at_once is not None
        or asked.cpu_millicores is not None
        or asked.memory_mib is not None
    ):
        require_asked(asked)
    report = report_of(demand, asked=asked)
    require_possible(report)
    return report


async def read_capacity(
    store: JobStore,
    *,
    window_seconds: float = WINDOW_SECONDS,
    asked: AskedSize | None = None,
) -> CapacityReport:
    """Read the queue and the workers, then advise. Nothing is written."""
    return advise(await read_demand(store, window_seconds=window_seconds), asked=asked)
