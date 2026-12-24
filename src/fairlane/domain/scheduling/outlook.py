"""What could still start beside the jobs that were found so far."""

from fairlane.domain.scheduling.limits import TenantLimits
from fairlane.domain.scheduling.ports import Candidate
from fairlane.domain.scheduling.resources import Resources
from fairlane.domain.scheduling.room import Room


class Outlook:
    """Fills a worker with the jobs found, to tell what else is worth looking for.

    It does not decide what starts. A long line of jobs that must wait would otherwise hide the
    ones behind it, which a worker could start at once.
    """

    def __init__(self, limits: TenantLimits, room: Room | None, *, beyond: int) -> None:
        self._limits = limits
        self._room = room
        """What is free on the worker, or None when every job fits every place."""
        self._beyond = beyond
        """How many jobs are wanted beside those that have room now."""
        self.usable = 0
        """How many of the jobs found may start."""

    def take(self, candidate: Candidate) -> bool:
        """Count a job as started, or return False when it has to wait."""
        lane, demand = candidate.lane, candidate.demand
        if not self.may_start(candidate.tenant, lane, demand):
            return False
        if self._room is not None and self._room.fits(lane, demand):
            self._room.take(candidate)
        else:
            self._beyond -= 1
        self._limits.take(candidate.tenant, lane, demand)
        self.usable += 1
        return True

    def may_start(self, tenant: str | None, lane: str, demand: Resources) -> bool:
        """Tell whether one more job of this size could start."""
        return self.has_place(lane, demand) and self._limits.wait(tenant, lane, demand) is None

    def has_place(self, lane: str, demand: Resources) -> bool:
        """Tell whether the worker has a place for it, whoever it belongs to."""
        return self._room is None or self._beyond > 0 or self._room.fits(lane, demand)
