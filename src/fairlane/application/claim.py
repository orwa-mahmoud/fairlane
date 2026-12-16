"""Takes on as many jobs as a worker has room for."""

import time
from collections import Counter
from collections.abc import Callable
from datetime import datetime

from fairlane.domain.jobs.entities import Job, Lane
from fairlane.domain.jobs.ports import JobStore, WorkFilter
from fairlane.domain.scheduling.budget import ResourceLedger
from fairlane.domain.scheduling.ports import (
    Candidate,
    Decision,
    Scheduler,
    SchedulingPolicy,
    WaitReason,
    WorkerLoad,
)


class Intake:
    """Matches ready jobs with free capacity.

    The queue is read once per round and the decision is made without a connection. Claiming is
    a separate short transaction that checks the choice again.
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
    ) -> None:
        self._store = store
        self._scheduler = scheduler
        self._ledger = ledger
        self._policy = policy
        self._work = work
        self._owner = owner
        self._lease_seconds = lease_seconds
        self.waiting: Counter[tuple[Lane, WaitReason]] = Counter()
        self.oldest_wait_seconds: dict[Lane, float] = {}

    async def fill(self, start: Callable[[Job, float], None]) -> float | None:
        """Start jobs until none may start. Return the seconds until a delayed one is due.

        ``start`` receives each job with the monotonic time just before its claim, from which
        its lease is safe to count.
        """
        while True:
            view = await self._store.ready(self._work)
            candidates = {candidate.job_id: candidate for candidate in view.candidates}
            running = Counter(view.running)
            last_started = dict(view.last_started)
            taken_keys: set[tuple[str, str]] = set()
            started = 0
            while True:
                load = self._load(view.now, running, last_started, taken_keys)
                decision = self._scheduler.pick(list(candidates.values()), load)
                chosen = decision.start
                if chosen is None:
                    self._remember(candidates, decision, view.now)
                    break
                del candidates[chosen.job_id]
                claimed_at = time.monotonic()
                job = await self._claim(chosen)
                if chosen.ordering_key is not None:
                    taken_keys.add((chosen.tenant, chosen.ordering_key))
                if job is not None:
                    running[chosen.tenant, chosen.lane] += 1
                    last_started[chosen.tenant, chosen.lane] = view.now
                    started += 1
                    start(job, claimed_at)
            if not started or not self._ledger.free.tasks:
                break
        if view.next_due_at is None:
            return None
        return (view.next_due_at - view.now).total_seconds()

    def _load(
        self,
        now: datetime,
        running: Counter[tuple[str, Lane]],
        last_started: dict[tuple[str, Lane], datetime],
        taken_keys: set[tuple[str, str]],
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

    async def _claim(self, chosen: Candidate) -> Job | None:
        """Hold the capacity first, so a claimed job always has room to run."""
        self._ledger.reserve(chosen.job_id, chosen.lane, chosen.demand)
        job = None
        try:
            job = await self._store.claim(
                chosen.job_id,
                owner=self._owner,
                lease_seconds=self._lease_seconds,
                tenant_limit=self._policy.tenant_limits.get(chosen.lane),
            )
        finally:
            if job is None:
                self._ledger.release(chosen.job_id)
        return job
