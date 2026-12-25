"""Lane guarantees, tenant turns and progress for large jobs, on deterministic arrival traces."""

import random
from collections import Counter
from collections.abc import Callable, Iterable
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from itertools import count
from typing import Any

import pytest

from fairlane.application.tenants import RuleBook
from fairlane.domain.jobs.entities import Lane
from fairlane.domain.scheduling.budget import ResourceLedger
from fairlane.domain.scheduling.capacity import Capacity, LaneRoom, Mode
from fairlane.domain.scheduling.picker import Picker
from fairlane.domain.scheduling.ports import (
    Candidate,
    Decision,
    HoldTime,
    SchedulingPolicy,
    WaitingJob,
    WaitReason,
    WorkerLoad,
)
from fairlane.domain.scheduling.resources import Resources
from fairlane.domain.scheduling.tenants import Scope, TenantRule, TenantRules, counted
from fairlane.errors import ConfigurationError

START = datetime(2026, 1, 1, tzinfo=UTC)
TINY = Resources(cpu_millicores=100, memory_mib=100)
EXPORT = Resources(cpu_millicores=500, memory_mib=500)


def units(number: int) -> Resources:
    """Room for ``number`` tiny jobs."""
    return Resources(cpu_millicores=100 * number, memory_mib=100 * number)


def only(lane: Lane, *, size: int = 10) -> Capacity:
    """A worker of one lane that holds ``size`` tiny jobs."""
    return Capacity(mode=Mode.WEIGHTED, total=units(size), lanes={lane: LaneRoom()})


def fifo(size: int, *, compute: int | None = None, **lanes: LaneRoom) -> Capacity:
    """A worker that runs ``size`` jobs, first in, first out."""
    return Capacity(
        mode=Mode.FIFO,
        total=Resources(tasks=size),
        lanes={lane.value: LaneRoom() for lane in Lane} | lanes,
        compute_most=None if compute is None else Resources(tasks=compute),
    )


SHARED = Capacity(
    mode=Mode.WEIGHTED, total=units(10), lanes={lane: LaneRoom(kept=units(2)) for lane in Lane}
)


class Simulation:
    """One worker and its queue, advanced one second at a time."""

    def __init__(self, capacity: Capacity, policy: SchedulingPolicy | None = None) -> None:
        self.capacity = capacity
        policy = policy or SchedulingPolicy()
        self.picker = Picker(capacity, policy)
        self.rules = RuleBook(policy.tenant_rule, mode=capacity.mode, worker="simulated")
        self.ledger = ResourceLedger(capacity)
        self.now = START
        self.queue: list[Candidate] = []
        self.running: dict[str, tuple[Candidate, datetime]] = {}
        self.started: list[Candidate] = []
        self.last_started: dict[tuple[str | None, str], datetime] = {}
        self.lane_started: dict[str, datetime] = {}
        self._sequence = count(1)

    def add(
        self,
        lane: str,
        *,
        tenant: str | None = "acme",
        kind: str = "work",
        demand: Resources = TINY,
        priority: int = 0,
        key: str | None = None,
    ) -> Candidate:
        sequence = next(self._sequence)
        job = Candidate(
            job_id=f"job-{sequence}",
            sequence=sequence,
            tenant=tenant,
            kind=kind,
            lane=lane,
            demand=demand,
            ready_at=self.now,
            priority=priority,
            ordering_key=key,
        )
        self.queue.append(job)
        return job

    def decide(self) -> Decision:
        active = [job for job, _ in self.running.values()]
        running: dict[Scope, Resources] = {}
        for job in active:
            scope = job.tenant, job.lane
            running[scope] = running.get(scope, Resources()) + counted(job.demand)
        load = WorkerLoad(
            now=self.now,
            free=self.ledger.free,
            used=self.ledger.used_by_lane,
            used_by_compute=self.ledger.used_by_compute,
            rules=self.rules.of({job.tenant for job in self.queue}),
            running=running,
            last_started=self.last_started,
            lane_started=self.lane_started,
            active_keys=frozenset(
                (job.tenant, job.ordering_key) for job in active if job.ordering_key
            ),
        )
        return self.picker.pick(self.queue, load)

    def fill(self, *, seconds: int) -> Decision:
        """Start every job that may start. Each lasts ``seconds``."""
        for job in (decision := self.decide()).starts:
            self.start(job, seconds=seconds)
        assert not self.decide().starts, "A decision left out a job that may start."
        return decision

    def start(self, job: Candidate, *, seconds: int) -> None:
        self.ledger.reserve(job.job_id, job.lane, job.demand)
        assert self.ledger.used.fits(self.capacity.total)
        self.queue.remove(job)
        self.running[job.job_id] = (job, self.now + timedelta(seconds=seconds))
        self.last_started[job.tenant, job.lane] = self.lane_started[job.lane] = self.now
        self.started.append(job)

    def tick(self) -> None:
        self.now += timedelta(seconds=1)
        for job, ends_at in list(self.running.values()):
            if ends_at <= self.now:
                del self.running[job.job_id]
                self.ledger.release(job.job_id)

    def run_until_started(
        self, job: Candidate, arrivals: Callable[[], object], *, limit: int
    ) -> int:
        """Advance with fresh arrivals every second and return the seconds until ``job`` starts."""
        for second in range(limit):
            arrivals()
            self.fill(seconds=3)
            if job in self.started:
                return second
            self.tick()
        pytest.fail(f"{job.job_id} did not start within {limit} seconds")


def weighing(**weights: int) -> TenantRules:
    return lambda tenant: TenantRule(weight=weights.get(tenant or "", 1))


def repeat(number: int, action: Callable[[], object]) -> Callable[[], None]:
    def run() -> None:
        for _ in range(number):
            action()

    return run


@pytest.mark.parametrize("flood_lane", list(Lane))
def test_large_export_starts_under_endless_small_work(flood_lane: Lane) -> None:
    policy = SchedulingPolicy(hold_after_seconds=10)
    worker = Simulation(SHARED, policy)
    flood = repeat(8, lambda: worker.add(flood_lane, priority=100))
    for _ in range(3):
        flood()
        worker.fill(seconds=3)
        worker.tick()
    # It needs more than its lane's guarantee, so running work has to drain first.
    export = worker.add(Lane.HEAVY, tenant="globex", demand=EXPORT)
    assert worker.run_until_started(export, flood, limit=60) <= 10 + 3


def by_lane(job: WaitingJob) -> float:
    return 5 if job.lane == Lane.HEAVY else 600


def by_kind(job: WaitingJob) -> float:
    return 5 if job.kind == "invoice" else 600


def by_tenant(job: WaitingJob) -> float:
    return 5 if job.tenant == "globex" else 600


@pytest.mark.parametrize(
    ("hold", "soon", "late"),
    [
        (by_lane, (Lane.HEAVY, "acme", "work"), (Lane.STANDARD, "acme", "work")),
        (by_kind, (Lane.HEAVY, "acme", "invoice"), (Lane.HEAVY, "acme", "report")),
        (by_tenant, (Lane.HEAVY, "globex", "work"), (Lane.HEAVY, "initech", "work")),
    ],
)
def test_function_sets_the_hold_time_of_each_job(
    hold: HoldTime, soon: tuple[Lane, str, str], late: tuple[Lane, str, str]
) -> None:
    def waits(large: tuple[Lane, str, str], *, limit: int) -> int:
        lane, tenant, kind = large
        worker = Simulation(SHARED, SchedulingPolicy(hold_after_seconds=hold))
        # Two start and two end every second, so there is never room for the large one by chance.
        flood = repeat(2, lambda: worker.add(lane, tenant="small", priority=100))
        for _ in range(3):
            flood()
            worker.fill(seconds=3)
            worker.tick()
        export = worker.add(lane, tenant=tenant, kind=kind, demand=EXPORT)
        return worker.run_until_started(export, flood, limit=limit)

    assert 5 <= waits(soon, limit=60) <= 5 + 3
    assert 600 <= waits(late, limit=700) <= 600 + 3


@pytest.mark.parametrize("seconds", [0, -1, float("nan"), float("inf")])
def test_hold_time_must_be_a_time(seconds: float) -> None:
    with pytest.raises(ConfigurationError, match="greater than zero"):
        SchedulingPolicy(hold_after_seconds=seconds)


def test_async_hold_function_is_refused() -> None:
    async def later(job: WaitingJob) -> float:
        return 5

    hold: Any = later
    with pytest.raises(ConfigurationError, match="plain function"):
        SchedulingPolicy(hold_after_seconds=hold)


def test_same_tenant_urgent_work_cannot_pass_a_large_job_forever() -> None:
    policy = SchedulingPolicy(aging_seconds=0.1, hold_after_seconds=10)
    worker = Simulation(only(Lane.HEAVY), policy)
    flood = repeat(8, lambda: worker.add(Lane.HEAVY, priority=100))
    flood()
    worker.fill(seconds=3)
    export = worker.add(Lane.HEAVY, demand=EXPORT)
    assert worker.run_until_started(export, flood, limit=60) <= 10 + 3


def test_reply_starts_at_once_while_bulk_fills_everything_it_may_borrow() -> None:
    worker = Simulation(SHARED)
    for _ in range(50):
        worker.add(Lane.STANDARD, tenant="bulk", priority=100)
    worker.fill(seconds=1000)
    assert len(worker.running) == 6  # Its own guarantee of 2 and the shared 4.
    first = worker.add(Lane.INTERACTIVE, tenant="second", key="chat")
    follow_up = worker.add(Lane.INTERACTIVE, tenant="second", key="chat")
    decision = worker.fill(seconds=1)
    assert first in worker.started
    assert decision.waits[follow_up.job_id].reason is WaitReason.ORDERING
    worker.tick()
    worker.fill(seconds=1)
    assert follow_up in worker.started


def test_background_work_advances_during_continuous_replies() -> None:
    worker = Simulation(SHARED)
    replies = repeat(20, lambda: worker.add(Lane.INTERACTIVE))
    replies()
    worker.fill(seconds=1000)
    standard = worker.add(Lane.STANDARD)
    heavy = worker.add(Lane.HEAVY)
    replies()
    worker.fill(seconds=1000)
    assert standard in worker.started
    assert heavy in worker.started


def test_flooding_tenant_does_not_delay_others_in_its_lane() -> None:
    worker = Simulation(only(Lane.STANDARD, size=2))
    for _ in range(1500):
        worker.add(Lane.STANDARD, tenant="flood", priority=100)
    worker.fill(seconds=1)
    for name in ("a", "b", "c"):
        worker.add(Lane.STANDARD, tenant=name)
    for _ in range(2):
        worker.tick()
        worker.fill(seconds=1)
    assert {"a", "b", "c"} <= {job.tenant for job in worker.started}


def test_level_tenants_take_turns_and_weights_set_their_shares() -> None:
    def starts(policy: SchedulingPolicy) -> Counter[str | None]:
        worker = Simulation(only(Lane.STANDARD, size=4), policy)
        for tenant in ("a", "b"):
            for _ in range(200):
                worker.add(Lane.STANDARD, tenant=tenant)
        for _ in range(20):
            worker.fill(seconds=1)
            worker.tick()
        return Counter(job.tenant for job in worker.started)

    assert starts(SchedulingPolicy()) == {"a": 40, "b": 40}
    assert starts(SchedulingPolicy(tenant_rule=weighing(a=3))) == {"a": 60, "b": 20}


def test_a_small_weight_always_keeps_one_job_running() -> None:
    policy = SchedulingPolicy(tenant_rule=weighing(a=10, b=1))
    worker = Simulation(only(Lane.STANDARD, size=11), policy)
    for tenant in ("a", "b"):
        for _ in range(300):
            worker.add(Lane.STANDARD, tenant=tenant)
    for _ in range(20):
        worker.fill(seconds=1)
        assert Counter(job.tenant for job, _ in worker.running.values()) == {"a": 10, "b": 1}
        worker.tick()


@pytest.mark.parametrize("pair", [("a", None), (None, "a")])
def test_jobs_without_a_tenant_take_turns_like_one_tenant(
    pair: tuple[str | None, str | None],
) -> None:
    flooding, waiting = pair
    worker = Simulation(only(Lane.STANDARD, size=1))
    for _ in range(50):
        worker.add(Lane.STANDARD, tenant=flooding)
    worker.fill(seconds=1)
    last = worker.add(Lane.STANDARD, tenant=waiting)
    # The first job lasts one second, and one more of three seconds may go before the newcomer.
    assert worker.run_until_started(last, lambda: None, limit=50) <= 1 + 3


def test_project_without_tenants_starts_by_priority_then_in_order() -> None:
    worker = Simulation(only(Lane.STANDARD, size=1))
    first, second = (worker.add(Lane.STANDARD, tenant=None) for _ in range(2))
    urgent = worker.add(Lane.STANDARD, tenant=None, priority=1)
    for _ in range(3):
        worker.fill(seconds=1)
        worker.tick()
    assert worker.started == [urgent, first, second]


def test_held_large_job_does_not_starve_small_jobs_of_waiting_tenants() -> None:
    """One tenant always has a large job on hold. The others still get their turns."""
    policy = SchedulingPolicy(hold_after_seconds=5)
    worker = Simulation(only(Lane.STANDARD), policy)
    for _ in range(100):
        worker.add(Lane.STANDARD, tenant="large", demand=units(6))
    for _ in range(20):
        worker.fill(seconds=3)
        worker.tick()
    small = worker.add(Lane.STANDARD, tenant="small", demand=units(5))
    assert worker.run_until_started(small, lambda: None, limit=60) <= 5 + 3 + 3


@pytest.mark.parametrize("other", [LaneRoom(), LaneRoom(most=units(5))])
def test_job_that_waits_for_its_lane_keeps_no_room_from_other_lanes(other: LaneRoom) -> None:
    """Only a report that ends can let the next one start, so a free core would stay idle."""
    lanes: dict[str, LaneRoom] = {Lane.STANDARD: other, Lane.HEAVY: LaneRoom(most=units(5))}
    capacity = Capacity(mode=Mode.WEIGHTED, total=units(10), lanes=lanes)
    worker = Simulation(capacity, SchedulingPolicy(hold_after_seconds=5))
    for _ in range(2):
        report = worker.add(Lane.HEAVY, demand=EXPORT)
        worker.fill(seconds=100)
    for _ in range(40):  # Now the second one has waited for longer than any hold time.
        worker.tick()
    exports = [worker.add(Lane.STANDARD) for _ in range(5)]
    decision = worker.fill(seconds=10)
    assert decision.waits[report.job_id].reason is WaitReason.LANE_LIMIT
    assert decision.starts == exports


def test_calculation_that_waits_for_its_limit_keeps_no_room_from_other_work() -> None:
    lanes: dict[str, LaneRoom] = {Lane.STANDARD: LaneRoom()}
    capacity = Capacity(mode=Mode.WEIGHTED, total=units(10), lanes=lanes, compute_most=units(5))
    worker = Simulation(capacity, SchedulingPolicy(hold_after_seconds=5))
    calculation = replace(EXPORT, processes=1)
    for _ in range(2):
        second = worker.add(Lane.STANDARD, demand=calculation)
        worker.fill(seconds=100)
    for _ in range(40):
        worker.tick()
    others = [worker.add(Lane.STANDARD) for _ in range(5)]
    decision = worker.fill(seconds=10)
    assert decision.waits[second.job_id].reason is WaitReason.COMPUTE_LIMIT
    assert decision.starts == others


def test_small_jobs_cannot_keep_a_large_one_of_their_lane_below_its_limit_forever() -> None:
    lanes: dict[str, LaneRoom] = {Lane.STANDARD: LaneRoom(), Lane.HEAVY: LaneRoom(most=units(6))}
    capacity = Capacity(mode=Mode.WEIGHTED, total=units(20), lanes=lanes)
    worker = Simulation(capacity, SchedulingPolicy(hold_after_seconds=10))
    flood = repeat(3, lambda: worker.add(Lane.HEAVY, tenant="small", priority=100))
    for _ in range(3):
        flood()
        worker.fill(seconds=3)
        worker.tick()
    export = worker.add(Lane.HEAVY, tenant="large", demand=EXPORT)
    assert worker.run_until_started(export, flood, limit=60) <= 10 + 3


def test_small_jobs_cannot_keep_a_large_one_of_their_tenant_below_its_limit_forever() -> None:
    limit = TenantRule(cpu_millicores=600, memory_mib=600)
    policy = SchedulingPolicy(hold_after_seconds=10, tenant_rule=limit)
    worker = Simulation(only(Lane.STANDARD, size=20), policy)
    flood = repeat(3, lambda: worker.add(Lane.STANDARD))
    for _ in range(3):
        flood()
        worker.fill(seconds=3)
        worker.tick()
    export = worker.add(Lane.STANDARD, demand=EXPORT)
    others: list[Candidate] = []

    def arrive() -> None:
        flood()
        others.append(worker.add(Lane.STANDARD, tenant="globex"))

    assert worker.run_until_started(export, arrive, limit=60) <= 10 + 3
    assert set(others) <= set(worker.started)


def test_small_calculations_cannot_keep_a_large_one_below_their_limit_forever() -> None:
    lanes: dict[str, LaneRoom] = {Lane.STANDARD: LaneRoom()}
    capacity = Capacity(mode=Mode.WEIGHTED, total=units(20), lanes=lanes, compute_most=units(6))
    worker = Simulation(capacity, SchedulingPolicy(hold_after_seconds=10))
    small, large = replace(TINY, processes=1), replace(EXPORT, processes=1)
    flood = repeat(3, lambda: worker.add(Lane.STANDARD, tenant="small", demand=small))
    for _ in range(3):
        flood()
        worker.fill(seconds=3)
        worker.tick()
    calculation = worker.add(Lane.STANDARD, tenant="large", demand=large)
    assert worker.run_until_started(calculation, flood, limit=60) <= 10 + 3


def test_tenant_limit_counts_running_jobs_and_frees_the_lane_for_others() -> None:
    worker = Simulation(SHARED, SchedulingPolicy(tenant_rule=TenantRule(jobs=1)))
    worker.add(Lane.STANDARD, tenant="a")
    second = worker.add(Lane.STANDARD, tenant="a")
    other = worker.add(Lane.STANDARD, tenant="b")
    decision = worker.fill(seconds=10)
    assert other in worker.started
    assert decision.waits[second.job_id].reason is WaitReason.TENANT_LIMIT


def test_wait_reasons_tell_protection_and_impossibility_apart() -> None:
    worker = Simulation(SHARED)
    for _ in range(20):
        last = worker.add(Lane.STANDARD)
    oversized = worker.add(Lane.HEAVY, demand=units(7))
    decision = worker.fill(seconds=10)
    assert decision.waits[last.job_id].reason is WaitReason.PROTECTED
    assert decision.waits[oversized.job_id].reason is WaitReason.UNSCHEDULABLE
    dedicated = Simulation(only(Lane.INTERACTIVE))
    unserved = dedicated.add(Lane.HEAVY)
    assert dedicated.decide().waits[unserved.job_id].reason is WaitReason.UNSERVED_LANE


def tenants(jobs: Iterable[Candidate]) -> list[str | None]:
    return [job.tenant for job in jobs]


def test_priority_orders_one_tenant_without_lifting_it_over_another() -> None:
    worker = Simulation(only(Lane.STANDARD, size=1))
    worker.add(Lane.STANDARD, tenant="calm")
    worker.add(Lane.STANDARD, tenant="loud", priority=1)
    urgent = worker.add(Lane.STANDARD, tenant="loud", priority=100)
    for _ in range(2):
        worker.fill(seconds=1)
        worker.tick()
    assert tenants(worker.started) == ["calm", "loud"]
    assert worker.started[1] is urgent


@pytest.mark.parametrize("seed", range(20))
@pytest.mark.parametrize("capacity", [SHARED, fifo(6, heavy=LaneRoom(most=Resources(tasks=2)))])
def test_jobs_chosen_together_are_those_chosen_one_by_one(capacity: Capacity, seed: int) -> None:
    """Each choice has to see the turns, limits, keys and capacity that the ones before it left."""
    choose = random.Random(seed)
    policy = SchedulingPolicy(
        hold_after_seconds=4,
        tenant_rule=lambda tenant: TenantRule(
            weight=2 if tenant == "a" else 1, jobs=4, lanes={Lane.STANDARD: 3, Lane.HEAVY: 2}
        ),
    )
    together, one_by_one = Simulation(capacity, policy), Simulation(capacity, policy)
    for _ in range(30):
        for _ in range(choose.randrange(6)):
            lane, tenant = choose.choice(list(Lane)), choose.choice(["a", "b", None])
            demand = units(choose.choice([1, 1, 1, 2, 5]))
            priority, key = choose.randrange(3), choose.choice([None, None, "x", "y"])
            for worker in (together, one_by_one):
                worker.add(lane, tenant=tenant, demand=demand, priority=priority, key=key)
        seconds = choose.randrange(1, 4)
        together.fill(seconds=seconds)
        while starts := one_by_one.decide().starts:
            one_by_one.start(starts[0], seconds=seconds)
        assert together.started == one_by_one.started
        together.tick()
        one_by_one.tick()
    assert len(together.started) > 20


def test_fifo_starts_in_the_order_submitted_over_lanes_and_tenants() -> None:
    worker = Simulation(fifo(1))
    submitted = [
        worker.add(lane, tenant=tenant, demand=units(500))
        for lane, tenant in ((Lane.HEAVY, "a"), (Lane.STANDARD, "a"), (Lane.INTERACTIVE, "b"))
    ]
    urgent = worker.add(Lane.HEAVY, tenant="a", priority=1)
    for _ in range(4):
        worker.fill(seconds=1)
        worker.tick()
    assert worker.started == [urgent, *submitted]


@pytest.mark.parametrize("capacity", [fifo(1), only(Lane.STANDARD, size=1)])
def test_last_job_starts_while_urgent_ones_keep_coming(capacity: Capacity) -> None:
    worker = Simulation(capacity, SchedulingPolicy(aging_seconds=0.1))
    last = worker.add(Lane.STANDARD)
    flood = repeat(3, lambda: worker.add(Lane.STANDARD, priority=100))
    assert worker.run_until_started(last, flood, limit=120) < 120


def test_busy_first_lane_leaves_turns_to_the_later_ones() -> None:
    lanes = {lane.value: LaneRoom() for lane in Lane}
    capacity = Capacity(mode=Mode.WEIGHTED, total=units(1), lanes=lanes)
    worker = Simulation(capacity, SchedulingPolicy(hold_after_seconds=10))
    last = worker.add(Lane.HEAVY)
    flood = repeat(2, lambda: worker.add(Lane.INTERACTIVE))
    assert worker.run_until_started(last, flood, limit=60) <= 10 + 3


def test_lane_keeps_to_its_most_and_others_use_the_rest() -> None:
    capacity = fifo(60, reports=LaneRoom(most=Resources(tasks=20)))
    worker = Simulation(capacity)
    for _ in range(100):
        last = worker.add("reports")
    for _ in range(50):
        worker.add(Lane.STANDARD)
    decision = worker.fill(seconds=10)
    assert Counter(job.lane for job, _ in worker.running.values()) == {
        "reports": 20,
        "standard": 40,
    }
    assert decision.waits[last.job_id].reason is WaitReason.LANE_LIMIT


@pytest.mark.parametrize(("most", "running"), [(2, 2), (None, 60)])
def test_calculation_jobs_keep_to_their_maximum_when_there_is_one(
    most: int | None, running: int
) -> None:
    worker = Simulation(fifo(60, compute=most))
    for _ in range(60):
        last = worker.add(Lane.STANDARD, demand=Resources(processes=1))
    plain = [worker.add(Lane.STANDARD) for _ in range(58)]
    decision = worker.fill(seconds=10)
    assert sum(job.demand.processes for job, _ in worker.running.values()) == running
    assert len(worker.running) == 60
    if most is not None:
        assert set(plain) <= set(worker.started)
        assert decision.waits[last.job_id].reason is WaitReason.COMPUTE_LIMIT
