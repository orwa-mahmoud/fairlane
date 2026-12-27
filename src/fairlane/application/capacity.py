"""Reads observed demand and turns it into the sums a capacity report needs."""

from datetime import timedelta

from fairlane.domain.jobs.ports import JobStore
from fairlane.domain.scheduling.seen import (
    HISTORY_ROWS,
    WAITING_ROWS,
    WINDOW_SECONDS,
    Demand,
    demand_of,
)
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
