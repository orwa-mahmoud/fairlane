"""The size of a worker from the sums that were seen, with the numbers worked out by hand."""

from dataclasses import replace
from datetime import UTC, datetime, timedelta

import pytest

from fairlane.domain.jobs.ports import EndedAttempt
from fairlane.domain.scheduling.fit import AskedSize, jobs_at_once, suggestion_of
from fairlane.domain.scheduling.resources import Resources
from fairlane.domain.scheduling.seen import Demand, KindSeen, TimeSeen, WaitingSeen, demand_of
from fairlane.domain.scheduling.sizing import report_of
from fairlane.errors import ConfigurationError

ENDS = datetime(2026, 12, 27, 15, 0, tzinfo=UTC)
HOUR = 3_600.0


def test_a_mixed_queue_needs_the_sum_of_each_kind_not_the_longest_run() -> None:
    """600 quick jobs a minute of 0.1 s and one report an hour of 300 s need 2 places."""
    kinds = (
        _kind("quick", attempts=36_000, average=0.1, window=HOUR),
        _kind("report", attempts=1, average=300.0, window=HOUR),
    )
    assert jobs_at_once(kinds, HOUR) == 2
    suggestion = suggestion_of(_demand(kinds))
    assert suggestion.jobs_at_once == 2
    assert suggestion.too_few is False


def test_a_cut_history_uses_the_window_that_was_really_seen() -> None:
    """Three attempts in the 100 seconds really seen are 1.8 a minute, not 0.05 over the hour."""
    starts = ENDS - timedelta(hours=1)
    attempts = tuple(
        EndedAttempt(
            kind="quick",
            lane="standard",
            started_at=ENDS - timedelta(seconds=100.2 - index),
            ended_at=ENDS - timedelta(seconds=100 - index),
            due_at=ENDS - timedelta(seconds=100),
            demand=Resources(),
        )
        for index in range(3)
    )
    demand = demand_of(
        window_starts_at=starts,
        window_ends_at=ENDS,
        attempts=attempts,
        history_cut=True,
        waiting=(),
        waiting_cut=False,
        workers=(),
    )
    assert demand.window_starts_at == attempts[0].ended_at
    kind = demand.kinds[0]
    assert kind.per_minute == 1.8


def test_a_slow_lane_asks_to_keep_room_for_the_faster_one() -> None:
    kinds = (
        _kind("reply", attempts=20, average=0.1, window=HOUR, lane="replies", waited=0.2),
        _kind("nightly", attempts=20, average=2.0, window=HOUR, lane="reports", waited=8.0),
    )
    suggestion = suggestion_of(_demand(kinds))
    assert suggestion.role_split is not None
    assert "Keep room for replies" in suggestion.role_split
    assert "reports waited longer" in suggestion.role_split


def test_a_small_gap_in_lane_waits_does_not_ask_to_change_the_lanes() -> None:
    kinds = (
        _kind("reply", attempts=20, average=0.1, window=HOUR, lane="replies", waited=0.2),
        _kind("nightly", attempts=20, average=2.0, window=HOUR, lane="reports", waited=0.3),
    )
    suggestion = suggestion_of(_demand(kinds))
    assert suggestion.role_split is None


def test_a_lane_waiting_now_can_ask_to_keep_room_for_the_faster_one() -> None:
    kinds = (
        _kind("reply", attempts=20, average=0.1, window=HOUR, lane="interactive", waited=0.0),
        _kind("invoice", attempts=20, average=0.05, window=HOUR, lane="standard", waited=0.0),
    )
    demand = replace(
        _demand(kinds),
        waiting=(
            WaitingSeen(
                kind="held-invoice",
                lane="standard",
                jobs=2,
                oldest_due_at=ENDS - timedelta(seconds=8),
            ),
        ),
    )
    suggestion = suggestion_of(demand)
    assert suggestion.role_split is not None
    assert "Keep room for interactive" in suggestion.role_split
    assert "standard waited longer" in suggestion.role_split


def test_cpu_and_memory_sum_each_kind_and_never_go_below_the_largest_job() -> None:
    kinds = (
        _kind_with_room("quick", attempts=36_000, average=0.1, cpu=10, memory=16),
        _kind_with_room("report", attempts=1, average=300.0, cpu=1000, memory=512),
    )
    suggestion = suggestion_of(_demand(kinds, history_rows=36_001))
    assert suggestion.cpu_millicores == 1000
    assert suggestion.memory_mib == 512


def test_a_reused_child_peak_does_not_refuse_a_size_that_holds_the_reservation() -> None:
    kind = replace(
        _kind_with_room("light", attempts=20, average=0.1, cpu=10, memory=16),
        compute=True,
        child_memory_mib=400,
    )
    demand = _demand((kind,), history_rows=20)
    report = report_of(demand, asked=AskedSize(cpu_millicores=100, memory_mib=100))
    assert report.suggestion.memory_mib == 400
    with pytest.raises(ConfigurationError, match="light"):
        report_of(demand, asked=AskedSize(cpu_millicores=100, memory_mib=8))


def _demand(kinds: tuple[KindSeen, ...], *, history_rows: int | None = None) -> Demand:
    rows = sum(kind.attempts for kind in kinds) if history_rows is None else history_rows
    return Demand(
        window_starts_at=ENDS - timedelta(hours=1),
        window_ends_at=ENDS,
        history_rows=rows,
        history_cut=False,
        waiting_cut=False,
        kinds=kinds,
        workers=(),
        waiting=(),
    )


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
