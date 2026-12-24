"""Whether a job may run now, whatever room there is and whoever goes first."""

from collections.abc import Mapping, Sequence

from fairlane.domain.scheduling.capacity import Capacity
from fairlane.domain.scheduling.ports import Candidate, Wait, WaitReason, WorkerLoad
from fairlane.domain.scheduling.resources import Dimension, Resources
from fairlane.domain.scheduling.tenants import NO_LIMITS, Scope, TenantRule, counted


class TenantLimits:
    """Counts what each tenant runs, on all workers and over all lanes, against its rule."""

    def __init__(
        self, rules: Mapping[str | None, TenantRule | None], running: Mapping[Scope, Resources]
    ) -> None:
        self._rules = rules
        self._in_lane = dict(running)
        self._held: dict[str | None, Resources] = {}
        for (tenant, _), held in running.items():
            self._held[tenant] = self._held.get(tenant, Resources()) + held

    def never(self, tenant: str | None, demand: Resources) -> Wait | None:
        """Return why a job may not start even when its tenant runs nothing else."""
        rule = self._rules.get(tenant, NO_LIMITS)
        if rule is None:
            return Wait(reason=WaitReason.TENANT_RULE_FAILED)
        if short := rule.shortage(counted(demand), Resources()):
            return Wait(reason=WaitReason.OVER_TENANT_LIMIT, short_of=short)
        return None

    def wait(self, tenant: str | None, lane: str, demand: Resources) -> Wait | None:
        """Return why a job of the tenant may not start now."""
        if never := self.never(tenant, demand):
            return never
        rule = self._rules.get(tenant, NO_LIMITS) or NO_LIMITS
        short = rule.shortage(counted(demand), self._held.get(tenant, Resources()))
        most = rule.lanes.get(lane)
        if most is not None and self._in_lane.get((tenant, lane), Resources()).tasks >= most:
            short = short or (Dimension.TASKS,)
        return Wait(reason=WaitReason.TENANT_LIMIT, short_of=short) if short else None

    def take(self, tenant: str | None, lane: str, demand: Resources) -> None:
        """Count one more running job."""
        cost = counted(demand)
        self._held[tenant] = self._held.get(tenant, Resources()) + cost
        self._in_lane[tenant, lane] = self._in_lane.get((tenant, lane), Resources()) + cost


class Limits:
    """Applies what the application set for lanes, tenants and ordering keys."""

    def __init__(self, capacity: Capacity, load: WorkerLoad) -> None:
        self._capacity = capacity
        self._tenants = TenantLimits(load.rules, load.running)
        self._active_keys = load.active_keys
        self._collecting: dict[str | None, Wait] = {}
        """Tenants with a job that collects what it needs under their limit."""

    def sort_out(self, candidates: Sequence[Candidate]) -> tuple[list[Candidate], dict[str, Wait]]:
        """Split candidates into those that may start in this round and the others.

        The first job of an ordering key stands in front of the others whether it may start or
        not, so starting it changes nothing for them.
        """
        open_to_start = []
        waits = {}
        taken_keys = set(self._active_keys)
        for candidate in sorted(candidates, key=lambda c: c.sequence):
            wait = self._never(candidate)
            if candidate.ordering_key is not None:
                key = candidate.tenant, candidate.ordering_key
                if wait is None and key in taken_keys:
                    wait = Wait(reason=WaitReason.ORDERING)
                taken_keys.add(key)
            if wait is None:
                open_to_start.append(candidate)
            else:
                waits[candidate.job_id] = wait
        return open_to_start, waits

    def wait(self, candidate: Candidate) -> Wait | None:
        """Return why a job may not start now. That stays so until a running job ends."""
        if collecting := self._collecting.get(candidate.tenant):
            return collecting
        return self._tenants.wait(candidate.tenant, candidate.lane, candidate.demand)

    def collect_for(self, candidate: Candidate) -> None:
        """Start nothing else of the tenant while the job needs more CPU or memory than it has left.

        Its smaller jobs would otherwise take what each one that ends gives back, for ever.
        """
        wait = self._tenants.wait(candidate.tenant, candidate.lane, candidate.demand)
        if wait is not None and {Dimension.CPU, Dimension.MEMORY} & set(wait.short_of):
            self._collecting.setdefault(candidate.tenant, wait)

    def take(self, candidate: Candidate) -> None:
        self._tenants.take(candidate.tenant, candidate.lane, candidate.demand)

    def _never(self, candidate: Candidate) -> Wait | None:
        if candidate.lane not in self._capacity.served:
            return Wait(reason=WaitReason.UNSERVED_LANE)
        if short := self._capacity.never(candidate.lane, candidate.demand):
            return Wait(reason=WaitReason.UNSCHEDULABLE, short_of=short)
        return self._tenants.never(candidate.tenant, candidate.demand)
