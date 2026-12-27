"""What a capacity report keeps of the times it saw."""

from datetime import UTC, datetime, timedelta

from fairlane.domain.jobs.ports import EndedAttempt
from fairlane.domain.scheduling.capacity import Capacity, LaneRoom, Mode
from fairlane.domain.scheduling.resources import Resources
from fairlane.domain.scheduling.seen import FEW_ATTEMPTS, demand_of
from fairlane.domain.workers import ComputeUse, StoredWorker, WorkerHealth, WorkerReport

ENDS = datetime(2026, 12, 27, 15, 0, tzinfo=UTC)


def test_child_cpu_has_no_typical_time_because_the_middle_value_was_not_kept() -> None:
    attempts = tuple(
        EndedAttempt(
            kind="inspect",
            lane="standard",
            started_at=ENDS - timedelta(seconds=2),
            ended_at=ENDS - timedelta(seconds=1),
            due_at=ENDS - timedelta(seconds=2),
            demand=Resources(processes=1),
        )
        for _ in range(FEW_ATTEMPTS)
    )
    worker = StoredWorker(
        report=WorkerReport(
            name="jobs-1",
            running=0,
            stopping=False,
            capacity=Capacity(
                mode=Mode.FIFO,
                total=Resources(tasks=1),
                lanes={"standard": LaneRoom()},
            ),
            used={},
            used_by_compute=Resources(),
            tenant_rule=None,
            tenant_rules={},
            demands={},
            compute={
                "inspect": ComputeUse(
                    attempts=FEW_ATTEMPTS,
                    cpu_seconds=40.0,
                    cpu_shortest_seconds=0.1,
                    cpu_peak_seconds=10.0,
                    memory_peak_mib=12,
                )
            },
        ),
        health=WorkerHealth.RUNNING,
        started_at=ENDS - timedelta(hours=1),
        seen_at=ENDS,
    )
    demand = demand_of(
        window_starts_at=ENDS - timedelta(hours=1),
        window_ends_at=ENDS,
        attempts=attempts,
        history_cut=False,
        waiting=(),
        waiting_cut=False,
        workers=(worker,),
    )
    kind = demand.kinds[0]
    assert kind.child_cpu is not None
    assert kind.child_cpu.average == 2.0
    assert kind.child_cpu.shortest == 0.1
    assert kind.child_cpu.longest == 10.0
    assert kind.child_cpu.typical is None
