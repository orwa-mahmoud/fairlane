"""Jobs never hold more than the worker has."""

import random
from datetime import UTC, datetime

import pytest

from fairlane.domain.jobs.entities import Lane
from fairlane.domain.scheduling.budget import ResourceLedger
from fairlane.domain.scheduling.capacity import Capacity, LaneRoom, Mode
from fairlane.domain.scheduling.picker import Picker
from fairlane.domain.scheduling.ports import (
    Candidate,
    Decision,
    SchedulingPolicy,
    WaitReason,
    WorkerLoad,
)
from fairlane.domain.scheduling.resources import Dimension, Resources
from fairlane.errors import CapacityExceededError

NOW = datetime(2026, 1, 1, tzinfo=UTC)
USABLE = Resources(cpu_millicores=2000, memory_mib=1024)
LIGHT = Resources(cpu_millicores=50, memory_mib=32)
EXPORT = Resources(cpu_millicores=1500, memory_mib=900)
CAPACITY = Capacity(mode=Mode.WEIGHTED, total=USABLE, lanes={Lane.STANDARD: LaneRoom()})


def candidate(sequence: int, demand: Resources) -> Candidate:
    return Candidate(
        job_id=f"job-{sequence}",
        sequence=sequence,
        tenant="acme",
        kind="work",
        lane=Lane.STANDARD,
        demand=demand,
        ready_at=NOW,
    )


def pick(candidates: list[Candidate], free: Resources) -> Decision:
    return Picker(CAPACITY, SchedulingPolicy()).pick(candidates, WorkerLoad(now=NOW, free=free))


def test_random_mixtures_fill_the_worker_without_overcommitting() -> None:
    random_source = random.Random(7)
    for _ in range(200):
        ledger = ResourceLedger(CAPACITY)
        waiting = [
            candidate(
                sequence,
                Resources(
                    cpu_millicores=random_source.randrange(0, 1200),
                    memory_mib=random_source.randrange(0, 700),
                ),
            )
            for sequence in range(20)
        ]
        for job in pick(waiting, ledger.free).starts:
            ledger.reserve(job.job_id, Lane.STANDARD, job.demand)
            waiting.remove(job)
        assert ledger.used.fits(USABLE)
        assert not any(job.demand.fits(ledger.free) for job in waiting)


def test_light_job_uses_the_room_a_large_job_cannot() -> None:
    ledger = ResourceLedger(CAPACITY)
    ledger.reserve("running", Lane.STANDARD, EXPORT)
    decision = pick([candidate(1, EXPORT), candidate(2, LIGHT)], ledger.free)
    assert [job.sequence for job in decision.starts] == [2]
    assert decision.waits["job-1"].reason is WaitReason.BUSY
    assert decision.waits["job-1"].short_of == (Dimension.CPU, Dimension.MEMORY)


@pytest.mark.parametrize("dimension", [Dimension.CPU, Dimension.MEMORY])
def test_one_exhausted_dimension_is_enough_to_wait(dimension: Dimension) -> None:
    free = USABLE - Resources(**{dimension.value: USABLE.amount(dimension)})
    demand = Resources(cpu_millicores=1, memory_mib=1)
    decision = pick([candidate(1, demand)], free)
    assert not decision.starts
    assert decision.waits["job-1"].short_of == (dimension,)


def test_oversized_job_is_reported_instead_of_waiting_silently() -> None:
    oversized = Resources(cpu_millicores=100, memory_mib=2048)
    decision = pick([candidate(1, oversized)], USABLE)
    assert decision.waits["job-1"].reason is WaitReason.UNSCHEDULABLE
    assert decision.waits["job-1"].short_of == (Dimension.MEMORY,)


def test_releasing_twice_does_not_create_capacity() -> None:
    ledger = ResourceLedger(CAPACITY)
    ledger.reserve("a", Lane.STANDARD, EXPORT)
    ledger.reserve("b", Lane.STANDARD, LIGHT)
    assert ledger.release("a")
    assert not ledger.release("a")
    assert ledger.used == LIGHT
    with pytest.raises(CapacityExceededError, match="already holds"):
        ledger.reserve("b", Lane.STANDARD, LIGHT)


def test_paused_job_keeps_memory_and_gets_its_cpu_back_before_new_work() -> None:
    ledger = ResourceLedger(CAPACITY)
    ledger.reserve("export", Lane.STANDARD, EXPORT)
    ledger.pause_cpu("export")
    assert ledger.free.memory_mib == USABLE.memory_mib - EXPORT.memory_mib
    ledger.reserve("other", Lane.STANDARD, Resources(cpu_millicores=1000, memory_mib=10))
    assert not ledger.resume_cpu("export")
    assert ledger.free.cpu_millicores == 0
    ledger.release("other")
    assert ledger.free.cpu_millicores == USABLE.cpu_millicores - EXPORT.cpu_millicores
    assert ledger.resume_cpu("export")
    assert ledger.used == EXPORT


def test_job_that_ends_while_paused_leaves_nothing_behind() -> None:
    ledger = ResourceLedger(CAPACITY)
    for job in ("first", "second"):
        ledger.reserve(job, Lane.STANDARD, LIGHT)
        ledger.pause_cpu(job)
        ledger.pause_cpu(job)
    assert ledger.resume_cpu("second")
    assert ledger.release("first")
    assert ledger.used == LIGHT
    assert ledger.release("second")
    assert (ledger.used, ledger.free) == (Resources(), USABLE)
