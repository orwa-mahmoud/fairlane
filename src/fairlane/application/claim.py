"""Takes on as many jobs as a worker has room for."""

import asyncio
import time
from collections import Counter
from collections.abc import Callable, Collection, Container, Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass, replace
from datetime import datetime, timedelta
from itertools import islice, product
from typing import Final

from fairlane import _jitter
from fairlane._finish import finish
from fairlane.application.memory import MemoryWatch
from fairlane.application.tenants import RuleBook
from fairlane.domain.jobs.entities import Job
from fairlane.domain.jobs.ports import LARGEST_GROUP, JobStore, ReadyWork, WorkFilter
from fairlane.domain.scheduling.budget import ResourceLedger
from fairlane.domain.scheduling.limits import TenantLimits
from fairlane.domain.scheduling.outlook import Outlook
from fairlane.domain.scheduling.ports import (
    Candidate,
    Decision,
    Scheduler,
    WaitReason,
    WorkerLoad,
)
from fairlane.domain.scheduling.resources import Resources
from fairlane.domain.scheduling.room import Room
from fairlane.domain.scheduling.tenants import Scope, TenantRule, counted

FIRST_PAUSE_SECONDS: Final = 0.002
"""The wait after another worker took every chosen job. It doubles while that goes on."""
READS_PER_LOOK: Final = 10
"""How often one look reads the queue again to get past tenants that may start nothing more."""
MOST_HELD: Final = 500
"""The most tenants that one read passes over."""


class JobClaimer:
    """Matches ready jobs with free capacity.

    The queue is read, and read on while places remain and jobs that cannot start would hide
    others. The decision is made without a connection. The chosen jobs are claimed together, in
    a separate short transaction that checks each choice again.

    A worker without a free slot may also claim jobs ahead. They are kept here and start without
    another look at the queue.
    """

    def __init__(
        self,
        *,
        store: JobStore,
        scheduler: Scheduler,
        ledger: ResourceLedger,
        rules: RuleBook,
        work: WorkFilter,
        demand_of: Callable[[str, int], Resources],
        owner: str,
        lease_seconds: float,
        unfinished: Container[str],
        leaving: Mapping[str, Job],
        jobs_ahead: int = 0,
        memory: MemoryWatch | None = None,
    ) -> None:
        self._store = store
        self._scheduler = scheduler
        self._ledger = ledger
        self._rules = rules
        self._work = work
        self._demand_of = demand_of
        """What a kind and payload version needs, as the handler of this worker states it."""
        self._kinds_by_size: dict[Resources, set[tuple[str, int]]] = {}
        for kind in (kind for kinds in work.kinds for kind in kinds):
            self._kinds_by_size.setdefault(demand_of(*kind), set()).add(kind)
        self._sizes: dict[str, Resources] = {}
        """What the handlers state for jobs in view that were stored with other numbers."""
        self._owner = owner
        self._lease_seconds = lease_seconds
        self._unfinished = unfinished
        """Ids of the jobs whose last attempt this worker has not put away yet."""
        self._leaving = leaving
        """Those of them whose work has ended. Their outcome is being stored."""
        self._most_ahead = jobs_ahead
        self._memory = memory
        self._ahead: dict[str, _Taken] = {}
        self._viewed: _Moment | None = None
        self._last_started: dict[Scope, datetime] = {}
        self._lane_started: dict[str, datetime] = {}
        self._refusals = 0
        self._likely_room = 0
        """How many jobs the last look started, and the places it could not fill."""
        self.waiting: Counter[tuple[str, WaitReason]] = Counter()
        self.oldest_wait_seconds: dict[str, float] = {}

    @property
    def ahead(self) -> Collection[str]:
        """Ids of the jobs that were claimed ahead and have not started."""
        return self._ahead.keys()

    @property
    def wanted_ahead(self) -> int:
        """How many jobs to claim ahead: none until half of them are used up, then all of those."""
        room = self._most_ahead - len(self._ahead)
        return room if 2 * room >= self._most_ahead else 0

    def drop_ahead(self, job_id: str) -> Job | None:
        """Forget a job that was claimed ahead, and return it."""
        taken = self._ahead.pop(job_id, None)
        return None if taken is None else taken.job

    def start_ahead(self) -> Iterator[tuple[Job, float]]:
        """Reserve capacity for the jobs claimed ahead that fit now, in the usual order.

        Yields each with the seconds that it was kept.
        """
        if not self._ahead or self._viewed is None:
            return
        candidates = [taken.candidate for taken in self._ahead.values()]
        now = self._viewed.now + timedelta(seconds=time.monotonic() - self._viewed.at)
        # Their tenants' limits counted them when they were claimed. Only the shares matter now.
        rules = self._rules.of({candidate.tenant for candidate in candidates})
        shares = {t: TenantRule(weight=rule.weight) for t, rule in rules.items() if rule}
        load = self._load(now, shares, {}, self._last_started, set())
        for candidate in self._scheduler.pick(candidates, load).starts:
            taken = self._ahead.pop(candidate.job_id)
            self._ledger.reserve(candidate.job_id, candidate.lane, candidate.demand)
            self._last_started[candidate.tenant, candidate.lane] = now
            self._lane_started[candidate.lane] = now
            yield taken.job, time.monotonic() - taken.claimed_at

    async def fill(
        self, start: Callable[[Job, float], None], keep: Callable[[Job, float], None]
    ) -> float | None:
        """Read the queue and start every job that may start.

        ``start`` receives each job with the monotonic time just before its claim, from which
        its lease is safe to count, and ``keep`` those that were claimed ahead. Returns the
        seconds until another look is worthwhile: the time until the next delayed job when no
        place is free; ``0`` when another look could start more; a short pause after another
        worker took every chosen job; otherwise the time until the next delayed job, or None
        when none waits.
        """
        # Short jobs end during the look. A worker that just started some may start as many again.
        room = max(self._ledger.places, self._likely_room) + self.wanted_ahead
        view = await self._read(room)
        self._viewed = _Moment(now=view.now, at=time.monotonic())
        look = _Look(view, self._unfinished, self._ended)
        decision = await self._start_from(look, start, keep)
        self._last_started = look.last_started
        self._likely_room = look.begun if look.waiting else look.begun + self._ledger.places
        self._remember(look.waiting, decision, view.now)
        due_in = None
        if view.next_due_at is not None:
            due_in = (view.next_due_at - view.now).total_seconds()
        return self._next_look(
            again=look.begun > 0 and (view.cut or not look.only_limits_hold(decision)),
            refused=look.refused and not look.begun,
            due_in=due_in,
        )

    async def _start_from(
        self, look: "_Look", start: Callable[[Job, float], None], keep: Callable[[Job, float], None]
    ) -> Decision:
        """Choose and claim until nothing else in view may start, and return the last decision.

        Another worker may take some of the chosen jobs first, which leaves room for others.
        """
        rules = self._rules.of({candidate.tenant for candidate in look.waiting.values()})
        while True:
            load = self._load(look.now, rules, look.running, look.last_started, look.taken_keys)
            decision = self._scheduler.pick(list(look.waiting.values()), load)
            chosen = decision.starts[:LARGEST_GROUP]
            ahead = self._choose_ahead(look.waiting, chosen, load)
            if not (chosen or ahead):
                return decision
            claimed_at = time.monotonic()
            jobs = await self._claim(chosen, ahead, look.ended, rules)
            for _, job in look.settle(chosen, jobs):
                look.begun += 1
                self._lane_started[job.submission.lane] = look.now
                start(job, claimed_at)
            for candidate, job in look.settle(ahead, jobs):
                self._ahead[job.id] = _Taken(candidate, job, claimed_at)
                keep(job, claimed_at)
            if len(jobs) == len(decision.starts) + len(ahead):
                return decision  # Everything went as decided, so nothing else can start.

    @property
    def _ended(self) -> Sequence[Job]:
        """Jobs whose work has ended while the database still has them as running."""
        return tuple(islice(self._leaving.values(), LARGEST_GROUP))

    async def _read(self, room: int) -> ReadyWork:
        """Read the queue, and read on when fewer jobs may start than were found.

        A long line of jobs that a limit of their tenant holds back, or that have no room, would
        otherwise hide the jobs behind it. The answer is ``cut`` only when even this left places
        that others might fill.
        """
        self._rules.forget()
        self._sizes = {}
        view = await self._store.ready(self._work, room=room)
        found = {candidate.job_id: candidate for candidate in self._sized(view.candidates)}
        last_started = dict(view.last_started)
        work, cut = self._work, False
        read_out: set[Scope] = set()
        for _ in range(READS_PER_LOOK):
            read_out.update(view.read_out)
            further = self._further(found.values(), view, room, read_out)
            if further is None or further.work == work:
                break
            work = further.work
            view = await self._store.ready(work, room=further.room)
            found |= {candidate.job_id: candidate for candidate in self._sized(view.candidates)}
            last_started |= view.last_started
        else:
            cut = True
        return ReadyWork(
            now=view.now,
            candidates=tuple(found.values()),
            running=view.running,
            last_started=last_started,
            next_due_at=view.next_due_at,
            cut=cut,
        )

    def _further(
        self,
        found: Collection[Candidate],
        view: ReadyWork,
        room: int,
        read_out: Collection[Scope],
    ) -> "_Further | None":
        """Say what else to look for, once as many of the jobs found as may start have a place.

        That is None when they fill every place or when nothing else waits that could start.
        ``read_out`` names the tenants and lanes in which no other job is left to find.
        """
        if not self._another_read_may_help(found, view, read_out):
            return None
        running = _in_progress(view.running, self._ended)
        tenants = {scope[0] for scope in running} | self._rules.failing
        rules = self._rules.of({candidate.tenant for candidate in found} | tenants)
        outlook = Outlook(
            TenantLimits(rules, running),
            self._free_room(view.now),
            beyond=max(0, room - self._ledger.places),
        )
        stuck = dict.fromkeys(job.tenant for job in found if not outlook.take(job))
        lanes = [
            lane
            for lane in self._work.lanes
            if any(outlook.has_place(lane, size) for size in self._kinds_by_size)
        ]
        places_left = outlook.usable < room
        # Tenants in the view that others could take the place of.
        blocked = bool(stuck or read_out)
        if not (places_left and blocked and lanes):
            return None
        # A missing rule is a tenant whose limits could not be read. None of its jobs start.
        limited = [tenant for tenant, rule in rules.items() if rule is None or rule.has_limits]
        held_back = dict.fromkeys([*stuck, *limited, *(tenant for tenant, _ in read_out)])
        held = self._held(islice(held_back, MOST_HELD), lanes, outlook, read_out)
        work = replace(self._work, lanes=lanes, held=held)
        others_may_wait = view.cut or any(work.kinds_of(*scope) for scope in held)
        return _Further(work, room - outlook.usable) if others_may_wait else None

    def _another_read_may_help(
        self,
        found: Collection[Candidate],
        view: ReadyWork,
        read_out: Collection[Scope],
    ) -> bool:
        """Whether jobs that cannot start may be hiding others that could."""
        seen = {(job.tenant, job.lane) for job in found}
        by_tenant = self._work.by_tenant
        more = view.cut or (by_tenant and not seen <= set(read_out))
        return bool(more and (self._rules.may_limit or by_tenant))

    def _held(
        self,
        tenants: Iterable[str | None],
        lanes: Sequence[str],
        outlook: Outlook,
        read_out: Collection[Scope],
    ) -> dict[Scope, frozenset[tuple[str, int]]]:
        """Name the kinds that a further read may leave out, because none of them could start."""
        held = {}
        for tenant, lane in product(tenants, lanes):
            waiting = [
                kinds
                for size, kinds in self._kinds_by_size.items()
                if (tenant, lane) in read_out or not outlook.may_start(tenant, lane, size)
            ]
            if waiting:
                held[tenant, lane] = frozenset().union(*waiting)
        return held

    def _free_room(self, now: datetime) -> Room | None:
        """Return what is free here. Every job fits every place of a worker that counts jobs."""
        if not self._work.by_tenant:
            return None
        return Room(self._ledger.capacity, self._load(now, {}, {}, {}, set()))

    def _sized(self, candidates: Sequence[Candidate]) -> Iterator[Candidate]:
        """Give each job what its handler states now.

        The job may have been saved before the handler changed, or by a process without it.
        """
        for candidate in candidates:
            demand = self._demand_of(candidate.kind, candidate.payload_version)
            stated = demand.cpu_millicores > 0
            if stated and counted(demand) != counted(candidate.demand):
                self._sizes[candidate.job_id] = demand
            yield replace(candidate, demand=demand)

    def _choose_ahead(
        self, waiting: Mapping[str, Candidate], chosen: Sequence[Candidate], load: WorkerLoad
    ) -> Sequence[Candidate]:
        """Choose what comes next once every slot is taken, as if the running jobs had ended.

        A job that would fail with its worker is left alone, because it may not have run at all.
        """
        wanted = min(self.wanted_ahead, LARGEST_GROUP - len(chosen))
        if wanted <= 0 or self._ledger.places_beside(chosen):
            return ()
        starting = {candidate.job_id for candidate in chosen}
        others = [
            candidate
            for candidate in waiting.values()
            if candidate.job_id not in starting and not candidate.last_attempt
        ]
        running = dict(load.running)
        for candidate in chosen:
            _count(running, candidate)
        total = self._ledger.capacity.total
        free = replace(total, tasks=max(total.tasks, wanted))
        later = replace(load, free=free, used={}, used_by_compute=Resources(), running=running)
        return self._scheduler.pick(others, later).starts[:wanted]

    def _next_look(self, *, again: bool, refused: bool, due_in: float | None) -> float | None:
        """Say when to look next. ``again`` is whether a look right away could start more jobs."""
        self._refusals = self._refusals + 1 if refused else 0
        if not self._ledger.places:
            return due_in
        if again:
            return 0.0
        if self._refusals:
            # Another worker was quicker. Its jobs leave the queue once its claim is stored.
            pause = _jitter.between(0.5, 1) * FIRST_PAUSE_SECONDS * 2.0 ** min(self._refusals, 8)
            return pause if due_in is None else min(pause, due_in)
        return due_in

    def _load(
        self,
        now: datetime,
        rules: Mapping[str | None, TenantRule | None],
        running: Mapping[Scope, Resources],
        last_started: Mapping[Scope, datetime],
        taken_keys: set[tuple[str | None, str]],
    ) -> WorkerLoad:
        return WorkerLoad(
            now=now,
            free=self._ledger.free,
            used=self._ledger.used_by_lane,
            used_by_compute=self._ledger.used_by_compute,
            rules=rules,
            running=running,
            last_started=last_started,
            lane_started=self._lane_started,
            memory_paused=self._memory is not None and self._memory.look().paused,
            active_keys=frozenset(taken_keys),
        )

    def _remember(
        self, candidates: dict[str, Candidate], decision: Decision, now: datetime
    ) -> None:
        """Keep a summary of the jobs passed over, for the next report."""
        self.waiting = Counter(
            (candidates[job_id].lane, wait.reason)
            for job_id, wait in decision.waits.items()
            if job_id in candidates  # The others have been claimed ahead.
        )
        self.oldest_wait_seconds = {}
        for candidate in candidates.values():
            waited = max(0.0, (now - candidate.ready_at).total_seconds())
            longest = self.oldest_wait_seconds.get(candidate.lane, 0.0)
            self.oldest_wait_seconds[candidate.lane] = max(longest, waited)

    def forget_waits(self) -> None:
        """Say nothing more about jobs passed over, once this worker looks at the queue no more."""
        self.waiting = Counter()
        self.oldest_wait_seconds = {}

    async def _claim(
        self,
        chosen: Sequence[Candidate],
        ahead: Sequence[Candidate],
        ended: Sequence[Job],
        rules: Mapping[str | None, TenantRule | None],
    ) -> Mapping[str, Job]:
        """Hold the capacity first, so that a job claimed to start always has room to run.

        A claim that has begun is always waited for. When the worker is cancelled meanwhile, the
        jobs it got count as claimed ahead, and those are returned to the queue as it stops.
        """
        jobs: Mapping[str, Job] = {}
        wanted = [*chosen, *ahead]
        asked = {candidate.tenant: rules.get(candidate.tenant) for candidate in wanted}
        limited = {tenant: rule for tenant, rule in asked.items() if rule and rule.has_limits}
        for candidate in chosen:
            self._ledger.reserve(candidate.job_id, candidate.lane, candidate.demand)
        claimed_at = time.monotonic()
        claim = asyncio.ensure_future(
            self._store.claim(
                [candidate.job_id for candidate in wanted],
                owner=self._owner,
                lease_seconds=self._lease_seconds,
                rules=limited,
                sizes={c.job_id: self._sizes[c.job_id] for c in wanted if c.job_id in self._sizes},
                ended=[job.id for job in ended] if limited else (),
            )
        )
        try:
            jobs = await finish(claim)
        except asyncio.CancelledError:
            if not claim.cancelled() and claim.exception() is None:
                self._keep_ahead(claim.result(), wanted, claimed_at)
            raise
        finally:
            for candidate in chosen:
                if candidate.job_id not in jobs:
                    self._ledger.release(candidate.job_id)
        return jobs

    def _keep_ahead(
        self, jobs: Mapping[str, Job], wanted: Sequence[Candidate], claimed_at: float
    ) -> None:
        for candidate in wanted:
            if job := jobs.get(candidate.job_id):
                self._ahead[job.id] = _Taken(candidate, job, claimed_at)


class _Look:
    """One look at the queue: the jobs that still wait, and what the claims since then changed."""

    def __init__(
        self,
        view: ReadyWork,
        unfinished: Container[str],
        ended: Sequence[Job],
    ) -> None:
        self.waiting = {c.job_id: c for c in view.candidates if c.job_id not in unfinished}
        self.running = _in_progress(view.running, ended)
        self.last_started = dict(view.last_started)
        self.taken_keys: set[tuple[str | None, str]] = set()
        self.begun = 0
        """How many jobs were started, without those claimed ahead."""
        self.refused = False
        """Whether another worker was quicker for one of them."""
        self.now = view.now
        self.ended = ended
        """The jobs whose work had ended by then. They count as running no more."""
        self._seen = {(candidate.tenant, candidate.lane) for candidate in self.waiting.values()}

    def settle(
        self, candidates: Sequence[Candidate], jobs: Mapping[str, Job]
    ) -> Iterator[tuple[Candidate, Job]]:
        """Put candidates of a claim away, and yield those that it got."""
        for candidate in candidates:
            del self.waiting[candidate.job_id]
            if candidate.ordering_key is not None:
                self.taken_keys.add((candidate.tenant, candidate.ordering_key))
            job = jobs.get(candidate.job_id)
            if job is None:
                self.refused = True
                continue
            _count(self.running, candidate)
            self.last_started[candidate.tenant, candidate.lane] = self.now
            yield candidate, job

    def only_limits_hold(self, decision: Decision) -> bool:
        """Whether every tenant in view is at its limit.

        Nothing more starts then until one of their jobs ends, which wakes a worker.
        """
        limited = {
            (self.waiting[job_id].tenant, self.waiting[job_id].lane)
            for job_id, wait in decision.waits.items()
            if job_id in self.waiting and wait.reason is WaitReason.TENANT_LIMIT
        }
        return limited == self._seen


def _count(running: dict[Scope, Resources], candidate: Candidate) -> None:
    """Count a job as running."""
    scope = candidate.tenant, candidate.lane
    running[scope] = running.get(scope, Resources()) + counted(candidate.demand)


def _in_progress(
    running: Mapping[Scope, Resources], ended: Sequence[Job]
) -> dict[Scope, Resources]:
    """Count the running jobs without those whose work has ended in this worker.

    The database has them as running until their outcome is stored, but their places are free.
    """
    left = dict(running)
    for job in ended:
        scope = job.submission.tenant, job.submission.lane
        if scope in left:
            left[scope] -= counted(job.submission.demand)
    return left


@dataclass(frozen=True, slots=True)
class _Further:
    """What to look for in another read of the queue."""

    work: WorkFilter
    room: int
    """How many more jobs could start."""


@dataclass(frozen=True, slots=True)
class _Moment:
    """When the queue was last read. The clocks of a worker and its database may differ."""

    now: datetime
    """The database's time."""
    at: float
    """The monotonic time of the worker."""


@dataclass(frozen=True, slots=True)
class _Taken:
    """A job that was claimed ahead."""

    candidate: Candidate
    job: Job
    claimed_at: float
