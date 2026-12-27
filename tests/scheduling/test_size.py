"""The size of a worker from the sums that were seen, with the numbers worked out by hand."""

from datetime import UTC, datetime, timedelta
from math import ceil

import pytest

from fairlane.domain.jobs.ports import EndedAttempt
from fairlane.domain.scheduling.fit import jobs_at_once, suggestion_of
from fairlane.domain.scheduling.resources import Resources
from fairlane.domain.scheduling.seen import Demand, KindSeen, TimeSeen, demand_of
from fairlane.domain.scheduling.sizing import report_of

ENDS = datetime(2026, 12, 27, 15, 0, tzinfo=UTC)
HOUR = 3_600.0


def test_a_mixed_queue_needs_the_sum_of_each_kind_not_the_longest_run() -> None:
    """600 quick jobs a minute of 0.1 s and one report an hour of 300 s need about 1.3 places."""
    kinds = (
        _kind("quick", attempts=36_000, average=0.1, window=HOUR),
        _kind("report", attempts=1, average=300.0, window=HOUR),
    )
    quick = 36_000 / HOUR * 0.1
    report = 1 / HOUR * 300.0
    needed = (quick + report) * 1.2
    assert needed == pytest.approx(1.3)
    assert sum(kind.places(HOUR) for kind in kinds) == quick + report
    assert jobs_at_once(kinds, HOUR) == 2
    assert jobs_at_once(kinds, HOUR) != 3600
    suggestion = suggestion_of(kinds, (), (), window_seconds=HOUR, now_waits={})
    assert suggestion.jobs_at_once == 2
    assert suggestion.too_few is False


def test_a_cut_history_uses_the_window_that_was_really_seen() -> None:
    """10,000 attempts in 100 seconds are a busy queue, not 10,000 over the whole hour."""
    starts = ENDS - timedelta(hours=1)
    oldest = ENDS - timedelta(seconds=100)
    attempts = tuple(
        EndedAttempt(
            kind="quick",
            lane="standard",
            started_at=oldest + timedelta(seconds=index * 0.01),
            ended_at=oldest + timedelta(seconds=index * 0.01 + 0.2),
            due_at=oldest,
            demand=Resources(),
        )
        for index in range(3)
    )
    # The last ended_at of the three rows is still inside the 100 seconds.
    demand = demand_of(
        window_starts_at=starts,
        window_ends_at=ENDS,
        attempts=attempts,
        history_cut=True,
        waiting=(),
        waiting_cut=False,
        workers=(),
    )
    seen = (ENDS - demand.window_starts_at).total_seconds()
    assert demand.window_starts_at == attempts[0].ended_at
    assert seen < HOUR
    kind = demand.kinds[0]
    wrong = 3 * 60.0 / HOUR
    right = 3 * 60.0 / seen
    assert kind.per_minute == right
    assert kind.per_minute != wrong
    report = report_of(demand)
    assert report.window_starts_at == demand.window_starts_at
    assert report.kinds[0].per_minute == right


def test_a_slow_lane_asks_to_keep_room_for_the_faster_one() -> None:
    kinds = (
        _kind("reply", attempts=20, average=0.1, window=HOUR, lane="replies", waited=0.2),
        _kind("nightly", attempts=20, average=2.0, window=HOUR, lane="reports", waited=8.0),
    )
    suggestion = suggestion_of(kinds, (), (), window_seconds=HOUR, now_waits={})
    assert suggestion.role_split is not None
    assert "Keep room for replies" in suggestion.role_split
    assert "reports waited longer" in suggestion.role_split


def _kind(
    name: str,
    *,
    attempts: int,
    average: float,
    window: float,
    lane: str = "standard",
    waited: float | None = None,
) -> KindSeen:
    running = TimeSeen(
        attempts=attempts,
        shortest=average,
        longest=average,
        average=average,
        typical=None if attempts < 20 else average,
    )
    waiting = None
    if waited is not None:
        waiting = TimeSeen(
            attempts=attempts,
            shortest=waited,
            longest=waited,
            average=waited,
            typical=waited,
        )
    return KindSeen(
        kind=name,
        lane=lane,
        attempts=attempts,
        per_minute=attempts * 60.0 / window,
        running=running,
        waiting=waiting,
        reserved=Resources(),
        compute=False,
        child_cpu=None,
        child_memory_mib=None,
        too_few=attempts < 20,
    )


def test_cpu_and_memory_sum_each_kind_and_never_go_below_the_largest_job() -> None:
    kinds = (
        _kind_with_room("quick", attempts=36_000, average=0.1, cpu=10, memory=16),
        _kind_with_room("report", attempts=1, average=300.0, cpu=1000, memory=512),
    )
    suggestion = suggestion_of(kinds, (), (), window_seconds=HOUR, now_waits={})
    quick_places = 36_000 / HOUR * 0.1
    report_places = 1 / HOUR * 300.0
    cpu = max(ceil((quick_places * 10 + report_places * 1000) * 1.2), 1000)
    memory = max(ceil((quick_places * 16 + report_places * 512) * 1.2), 512)
    assert suggestion.cpu_millicores == cpu
    assert suggestion.memory_mib == memory
    demand = Demand(
        window_starts_at=ENDS - timedelta(hours=1),
        window_ends_at=ENDS,
        history_rows=36_001,
        history_cut=False,
        waiting_cut=False,
        kinds=kinds,
        workers=(),
        waiting=(),
    )
    report = report_of(demand)
    assert report.suggestion.cpu_millicores == cpu


def _kind_with_room(name: str, *, attempts: int, average: float, cpu: int, memory: int) -> KindSeen:
    kind = _kind(name, attempts=attempts, average=average, window=HOUR)
    return KindSeen(
        kind=kind.kind,
        lane=kind.lane,
        attempts=kind.attempts,
        per_minute=kind.per_minute,
        running=kind.running,
        waiting=kind.waiting,
        reserved=Resources(cpu_millicores=cpu, memory_mib=memory),
        compute=kind.compute,
        child_cpu=kind.child_cpu,
        child_memory_mib=kind.child_memory_mib,
        too_few=kind.too_few,
    )
