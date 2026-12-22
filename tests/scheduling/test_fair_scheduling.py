"""Lane guarantees, tenant turns and progress for large jobs, on deterministic arrival traces."""

import random
from collections import Counter
from collections.abc import Callable, Iterable
from datetime import UTC, datetime, timedelta
from itertools import count

import pytest

from fairlane.domain.jobs.entities import Lane
from fairlane.domain.scheduling.budget import ResourceLedger, WorkerBudget
from fairlane.domain.scheduling.ports import (
    Candidate,
    Decision,
    SchedulingPolicy,
    WaitReason,
    WorkerLoad,
)
from fairlane.domain.scheduling.resources import Resources
from fairlane.domain.scheduling.roles import WorkerRole
from fairlane.domain.scheduling.weighted_picker import WeightedPicker
from fairlane.errors import ConfigurationError

START = datetime(2026, 1, 1, tzinfo=UTC)
TINY = Resources(cpu_millicores=100, memory_mib=100, tasks=1)
EXPORT = Resources(cpu_millicores=500, memory_mib=500, tasks=1)


def budget(*, units: int = 10) -> WorkerBudget:
    """A worker that holds exactly ``units`` tiny jobs."""
    return WorkerBudget(
        limit=Resources(cpu_millicores=100 * units, memory_mib=100 * units, tasks=units),
        overhead=Resources(),
        headroom_percent=0,
    )


def units(number: int) -> Resources:
    return Resources(cpu_millicores=100 * number, memory_mib=100 * number, tasks=number)


SHARED = WorkerRole(
    name="shared",
    budget=budget(),
    guarantees={Lane.INTERACTIVE: units(2), Lane.STANDARD: units(2), Lane.HEAVY: units(2)},
)


class Simulation:
    """One worker and its queue, advanced one second at a time."""

    def __init__(self, role: WorkerRole, policy: SchedulingPolicy | None = None) -> None:
        self.role = role
        self.picker = WeightedPicker(role, policy or SchedulingPolicy())
        self.ledger = ResourceLedger(role.budget.usable)
        self.now = START
        self.queue: list[Candidate] = []
        self.running: dict[str, tuple[Candidate, datetime]] = {}
        self.started: list[Candidate] = []
        self.last_started: dict[tuple[str | None, Lane], datetime] = {}
        self._sequence = count(1)

    def add(
        self,
        lane: Lane,
        *,
        tenant: str | None = "acme",
        demand: Resources = TINY,
        priority: int = 0,
        key: str | None = None,
    ) -> Candidate:
        sequence = next(self._sequence)
        job = Candidate(
            job_id=f"job-{sequence}",
            sequence=sequence,
            tenant=tenant,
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
        load = WorkerLoad(
            now=self.now,
            free=self.ledger.free,
            used=self.ledger.used_by_lane,
            running=Counter((job.tenant, job.lane) for job in active),
            last_started=self.last_started,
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
        assert self.ledger.used.fits(self.role.budget.usable)
        self.queue.remove(job)
        self.running[job.job_id] = (job, self.now + timedelta(seconds=seconds))
        self.last_started[job.tenant, job.lane] = self.now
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


def test_same_tenant_urgent_work_cannot_pass_a_large_job_forever() -> None:
    policy = SchedulingPolicy(aging_seconds=0.1, hold_after_seconds=10)
    worker = Simulation(WorkerRole.dedicated(Lane.HEAVY, budget()), policy)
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
    worker = Simulation(WorkerRole.dedicated(Lane.STANDARD, budget(units=2)))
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
        worker = Simulation(WorkerRole.dedicated(Lane.STANDARD, budget(units=4)), policy)
        for tenant in ("a", "b"):
            for _ in range(200):
                worker.add(Lane.STANDARD, tenant=tenant)
        for _ in range(20):
            worker.fill(seconds=1)
            worker.tick()
        return Counter(job.tenant for job in worker.started)

    assert starts(SchedulingPolicy()) == {"a": 40, "b": 40}
    assert starts(SchedulingPolicy(tenant_weights={"a": 3})) == {"a": 60, "b": 20}


@pytest.mark.parametrize("pair", [("a", None), (None, "a")])
def test_jobs_without_a_tenant_take_turns_like_one_tenant(
    pair: tuple[str | None, str | None],
) -> None:
    flooding, waiting = pair
    worker = Simulation(WorkerRole.dedicated(Lane.STANDARD, budget(units=1)))
    for _ in range(50):
        worker.add(Lane.STANDARD, tenant=flooding)
    worker.fill(seconds=1)
    last = worker.add(Lane.STANDARD, tenant=waiting)
    # The first job lasts one second, and one more of three seconds may go before the newcomer.
    assert worker.run_until_started(last, lambda: None, limit=50) <= 1 + 3
    weights: dict[str | None, int] = {None: 3}
    policy = SchedulingPolicy(tenant_weights=weights)
    assert (policy.weight(None), policy.weight("a")) == (3, 1)


def test_project_without_tenants_starts_by_priority_then_in_order() -> None:
    worker = Simulation(WorkerRole.dedicated(Lane.STANDARD, budget(units=1)))
    first, second = (worker.add(Lane.STANDARD, tenant=None) for _ in range(2))
    urgent = worker.add(Lane.STANDARD, tenant=None, priority=1)
    for _ in range(3):
        worker.fill(seconds=1)
        worker.tick()
    assert worker.started == [urgent, first, second]


def test_held_large_job_does_not_starve_small_jobs_of_waiting_tenants() -> None:
    """One tenant always has a large job on hold. The others still get their turns."""
    policy = SchedulingPolicy(hold_after_seconds=5)
    worker = Simulation(WorkerRole.dedicated(Lane.STANDARD, budget()), policy)
    for _ in range(100):
        worker.add(Lane.STANDARD, tenant="large", demand=units(6))
    for _ in range(20):
        worker.fill(seconds=3)
        worker.tick()
    small = worker.add(Lane.STANDARD, tenant="small", demand=units(5))
    assert worker.run_until_started(small, lambda: None, limit=60) <= 5 + 3 + 3


def test_tenant_limit_counts_running_jobs_and_frees_the_lane_for_others() -> None:
    worker = Simulation(SHARED, SchedulingPolicy(tenant_limits={Lane.STANDARD: 1}))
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
    dedicated = Simulation(WorkerRole.dedicated(Lane.INTERACTIVE, budget()))
    unserved = dedicated.add(Lane.HEAVY)
    assert dedicated.decide().waits[unserved.job_id].reason is WaitReason.UNSERVED_LANE


@pytest.mark.parametrize(
    "guarantees",
    [
        {},
        {Lane.INTERACTIVE: units(6), Lane.STANDARD: units(5)},
        {Lane.INTERACTIVE: Resources(cpu_millicores=100)},
    ],
)
def test_impossible_guarantees_are_refused(guarantees: dict[Lane, Resources]) -> None:
    with pytest.raises(ConfigurationError, match="shared"):
        WorkerRole(name="shared", budget=budget(), guarantees=guarantees)


def test_default_shared_role_leaves_room_to_borrow() -> None:
    role = WorkerRole.shared(budget(units=4))
    assert all(guarantee.tasks == 1 for guarantee in role.guarantees.values())
    assert role.obtainable(Lane.HEAVY) == units(2)


def tenants(jobs: Iterable[Candidate]) -> list[str | None]:
    return [job.tenant for job in jobs]


def test_priority_orders_one_tenant_without_lifting_it_over_another() -> None:
    worker = Simulation(WorkerRole.dedicated(Lane.STANDARD, budget(units=1)))
    worker.add(Lane.STANDARD, tenant="calm")
    worker.add(Lane.STANDARD, tenant="loud", priority=1)
    urgent = worker.add(Lane.STANDARD, tenant="loud", priority=100)
    for _ in range(2):
        worker.fill(seconds=1)
        worker.tick()
    assert tenants(worker.started) == ["calm", "loud"]
    assert worker.started[1] is urgent


@pytest.mark.parametrize("seed", range(20))
def test_jobs_chosen_together_are_those_chosen_one_by_one(seed: int) -> None:
    """Each choice has to see the turns, limits, keys and capacity that the ones before it left."""
    choose = random.Random(seed)
    policy = SchedulingPolicy(
        hold_after_seconds=4,
        tenant_limits={Lane.STANDARD: 3, Lane.HEAVY: 2},
        tenant_weights={"a": 2},
    )
    together, one_by_one = Simulation(SHARED, policy), Simulation(SHARED, policy)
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
