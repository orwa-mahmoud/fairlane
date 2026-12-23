"""Takes on as many jobs as a worker has room for."""

import time
from collections import Counter
from collections.abc import Callable, Collection, Container, Iterator, Mapping, Sequence
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from itertools import islice
from typing import Final

from fairlane import _jitter
from fairlane.domain.jobs.entities import Job, Lane
from fairlane.domain.jobs.ports import LARGEST_GROUP, JobStore, ReadyWork, WorkFilter
from fairlane.domain.scheduling.budget import ResourceLedger
from fairlane.domain.scheduling.ports import (
    Candidate,
    Decision,
    Scheduler,
    SchedulingPolicy,
    WaitReason,
    WorkerLoad,
)

FIRST_PAUSE_SECONDS: Final = 0.002
"""The wait after another worker took every chosen job. It doubles while that goes on."""


class Intake:
    """Matches ready jobs with free capacity.

    The queue is read once per round and the decision is made without a connection. The chosen
    jobs are claimed together, in a separate short transaction that checks each choice again.

    A worker without a free slot may also claim jobs ahead. They are kept here and start without
    another look at the queue.
    """

    def __init__(
        self,
        *,
        store: JobStore,
        scheduler: Scheduler,
        ledger: ResourceLedger,
        policy: SchedulingPolicy,
        work: WorkFilter,
        owner: str,
        lease_seconds: float,
        unfinished: Container[str],
        leaving: Mapping[str, Job],
        jobs_ahead: int = 0,
    ) -> None:
        self._store = store
        self._scheduler = scheduler
        self._ledger = ledger
        self._policy = policy
        self._work = work
        self._owner = owner
        self._lease_seconds = lease_seconds
        self._unfinished = unfinished
        """Ids of the jobs whose last attempt this worker has not put away yet."""
        self._leaving = leaving
        """Those of them whose work has ended. Their outcome is being stored."""
        self._most_ahead = jobs_ahead
        self._ahead: dict[str, _Taken] = {}
        self._last_started: dict[tuple[str | None, Lane], datetime] = {}
        self._refusals = 0
        self._likely_room = 0
        """How many jobs the last round started, and the places it could not fill."""
        self.waiting: Counter[tuple[Lane, WaitReason]] = Counter()
        self.oldest_wait_seconds: dict[Lane, float] = {}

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

        Yields each with the seconds that it was kept. Tenant limits counted it when it was claimed.
        """
        if not self._ahead:
            return
        candidates = [taken.candidate for taken in self._ahead.values()]
        now = datetime.now(UTC)
        load = self._load(now, Counter(), self._last_started, set())
        for candidate in self._scheduler.pick(candidates, load).starts:
            taken = self._ahead.pop(candidate.job_id)
            self._ledger.reserve(candidate.job_id, candidate.lane, candidate.demand)
            self._last_started[candidate.tenant, candidate.lane] = now
            yield taken.job, time.monotonic() - taken.claimed_at

    async def fill(
        self, start: Callable[[Job, float], None], keep: Callable[[Job, float], None]
    ) -> float | None:
        """Read the queue once and start every job that may start.

        ``start`` receives each job with the monotonic time just before its claim, from which
        its lease is safe to count, and ``keep`` those that were claimed ahead. Returns the
        seconds until another look is worthwhile: none when jobs were started, because more may
        be ready, and None when no delayed job waits.
        """
        # Short jobs end during the look. A worker that just started some may start as many again.
        room = max(self._ledger.free.tasks, self._likely_room) + self.wanted_ahead
        view = await self._store.ready(self._work, room=room)
        ended = tuple(islice(self._leaving.values(), LARGEST_GROUP))
        look = _Look(view, self._unfinished, ended)
        while True:
            load = self._load(view.now, look.running, look.last_started, look.taken_keys)
            decision = self._scheduler.pick(list(look.waiting.values()), load)
            chosen = decision.starts[:LARGEST_GROUP]
            early = self._choose_ahead(look.waiting, chosen, load)
            if not (chosen or early):
                break
            claimed_at = time.monotonic()
            jobs = await self._claim(chosen, early, ended)
            for _, job in look.settle(chosen, jobs):
                look.begun += 1
                start(job, claimed_at)
            for candidate, job in look.settle(early, jobs):
                self._ahead[job.id] = _Taken(candidate, job, claimed_at)
                keep(job, claimed_at)
            if len(jobs) == len(decision.starts) + len(early):
                break  # Everything went as decided, so nothing else can start.
        self._last_started = look.last_started
        self._likely_room = look.begun if look.waiting else look.begun + self._ledger.free.tasks
        self._remember(look.waiting, decision, view.now)
        due_in = None
        if view.next_due_at is not None:
            due_in = (view.next_due_at - view.now).total_seconds()
        return self._next_look(
            again=look.begun > 0 and not look.only_limits_hold(decision),
            refused=look.refused and not look.begun,
            due_in=due_in,
        )

    def _choose_ahead(
        self, waiting: Mapping[str, Candidate], chosen: Sequence[Candidate], load: WorkerLoad
    ) -> Sequence[Candidate]:
        """Choose what comes next once every slot is taken, as if the running jobs had ended.

        A job that would fail with its worker is left alone, because it may not have run at all.
        """
        wanted = min(self.wanted_ahead, LARGEST_GROUP - len(chosen))
        if wanted <= 0 or load.free.tasks > len(chosen):
            return ()
        starting = {candidate.job_id for candidate in chosen}
        others = [
            candidate
            for candidate in waiting.values()
            if candidate.job_id not in starting and not candidate.last_attempt
        ]
        running = Counter(load.running)
        running.update((candidate.tenant, candidate.lane) for candidate in chosen)
        free = replace(self._ledger.usable, tasks=wanted)
        later = replace(load, free=free, used={}, running=running)
        return self._scheduler.pick(others, later).starts

    def _next_look(self, *, again: bool, refused: bool, due_in: float | None) -> float | None:
        """Say when to look next. ``again`` is whether a look right away could start more jobs."""
        self._refusals = self._refusals + 1 if refused else 0
        if not self._ledger.free.tasks:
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
        running: Counter[tuple[str | None, Lane]],
        last_started: dict[tuple[str | None, Lane], datetime],
        taken_keys: set[tuple[str | None, str]],
    ) -> WorkerLoad:
        return WorkerLoad(
            now=now,
            free=self._ledger.free,
            used=self._ledger.used_by_lane,
            running=running,
            last_started=last_started,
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

    async def _claim(
        self, chosen: Sequence[Candidate], early: Sequence[Candidate], ended: Sequence[Job]
    ) -> Mapping[str, Job]:
        """Hold the capacity first, so that a job claimed to start always has room to run."""
        jobs: Mapping[str, Job] = {}
        for candidate in chosen:
            self._ledger.reserve(candidate.job_id, candidate.lane, candidate.demand)
        try:
            jobs = await self._store.claim(
                [candidate.job_id for candidate in (*chosen, *early)],
                owner=self._owner,
                lease_seconds=self._lease_seconds,
                tenant_limits=self._policy.tenant_limits,
                ended=[job.id for job in ended] if self._policy.tenant_limits else (),
            )
        finally:
            for candidate in chosen:
                if candidate.job_id not in jobs:
                    self._ledger.release(candidate.job_id)
        return jobs


class _Look:
    """One look at the queue: the jobs that still wait, and what the claims since then changed."""

    def __init__(self, view: ReadyWork, unfinished: Container[str], ended: Sequence[Job]) -> None:
        self.waiting = {c.job_id: c for c in view.candidates if c.job_id not in unfinished}
        self.running = _in_progress(view.running, ended)
        self.last_started = dict(view.last_started)
        self.taken_keys: set[tuple[str | None, str]] = set()
        self.begun = 0
        """How many jobs were started, without those claimed ahead."""
        self.refused = False
        """Whether another worker was quicker for one of them."""
        self._now = view.now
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
            scope = candidate.tenant, candidate.lane
            self.running[scope] += 1
            self.last_started[scope] = self._now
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


def _in_progress(
    running: Mapping[tuple[str | None, Lane], int], ended: Sequence[Job]
) -> Counter[tuple[str | None, Lane]]:
    """Count the running jobs without those whose work has ended in this worker.

    The database has them as running until their outcome is stored, but their places are free.
    """
    counted = Counter(running)
    for job in ended:
        scope = job.submission.tenant, job.submission.lane
        if counted[scope] > 0:
            counted[scope] -= 1
    return counted


@dataclass(frozen=True, slots=True)
class _Taken:
    """A job that was claimed ahead."""

    candidate: Candidate
    job: Job
    claimed_at: float
