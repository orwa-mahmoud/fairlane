"""Takes on as many jobs as a worker has room for."""

import time
from collections import Counter
from collections.abc import Callable, Container, Mapping, Sequence
from datetime import datetime
from typing import Final

from fairlane import _jitter
from fairlane.domain.jobs.entities import Job, Lane
from fairlane.domain.jobs.ports import LARGEST_GROUP, JobStore, WorkFilter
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
        self._refusals = 0
        self.waiting: Counter[tuple[Lane, WaitReason]] = Counter()
        self.oldest_wait_seconds: dict[Lane, float] = {}

    async def fill(self, start: Callable[[Job, float], None]) -> float | None:
        """Read the queue once and start every job that may start.

        ``start`` receives each job with the monotonic time just before its claim, from which
        its lease is safe to count. Returns the seconds until another look is worthwhile: none
        when jobs were started, because more may be ready, and None when no delayed job waits.
        """
        view = await self._store.ready(self._work, room=self._ledger.free.tasks)
        waiting = {c.job_id: c for c in view.candidates if c.job_id not in self._unfinished}
        running = Counter(view.running)
        last_started = dict(view.last_started)
        taken_keys: set[tuple[str | None, str]] = set()
        started = refused = False
        while True:
            load = self._load(view.now, running, last_started, taken_keys)
            decision = self._scheduler.pick(list(waiting.values()), load)
            chosen = decision.starts[:LARGEST_GROUP]
            if not chosen:
                break
            claimed_at = time.monotonic()
            jobs = await self._claim(chosen)
            for candidate in chosen:
                del waiting[candidate.job_id]
                if candidate.ordering_key is not None:
                    taken_keys.add((candidate.tenant, candidate.ordering_key))
                if job := jobs.get(candidate.job_id):
                    running[candidate.tenant, candidate.lane] += 1
                    last_started[candidate.tenant, candidate.lane] = view.now
                    started = True
                    start(job, claimed_at)
                else:
                    refused = True
            if len(jobs) == len(decision.starts):
                break  # Everything went as decided, so nothing else can start.
        self._remember(waiting, decision, view.now)
        due_in = None
        if view.next_due_at is not None:
            due_in = (view.next_due_at - view.now).total_seconds()
        return self._next_look(started=started, refused=refused, due_in=due_in)

    def _next_look(self, *, started: bool, refused: bool, due_in: float | None) -> float | None:
        self._refusals = self._refusals + 1 if refused and not started else 0
        if not self._ledger.free.tasks:
            return due_in
        if started:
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
            (candidates[job_id].lane, wait.reason) for job_id, wait in decision.waits.items()
        )
        self.oldest_wait_seconds = {}
        for candidate in candidates.values():
            waited = max(0.0, (now - candidate.ready_at).total_seconds())
            longest = self.oldest_wait_seconds.get(candidate.lane, 0.0)
            self.oldest_wait_seconds[candidate.lane] = max(longest, waited)

    async def _claim(self, chosen: Sequence[Candidate]) -> Mapping[str, Job]:
        """Hold the capacity first, so a claimed job always has room to run."""
        jobs: Mapping[str, Job] = {}
        for candidate in chosen:
            self._ledger.reserve(candidate.job_id, candidate.lane, candidate.demand)
        try:
            jobs = await self._store.claim(
                [candidate.job_id for candidate in chosen],
                owner=self._owner,
                lease_seconds=self._lease_seconds,
                tenant_limits=self._policy.tenant_limits,
            )
        finally:
            for candidate in chosen:
                if candidate.job_id not in jobs:
                    self._ledger.release(candidate.job_id)
        return jobs
