"""The scheduling policy, in plain Python with no clock and no I/O."""

from collections.abc import Sequence

from fairlane.domain.scheduling.ports import Candidate, Decision, Wait, WaitReason
from fairlane.domain.scheduling.resources import Resources


class WeightedPicker:
    """Starts the first candidate that fits, letting small jobs use the room large ones leave."""

    def __init__(self, usable: Resources) -> None:
        self._usable = usable

    def pick(self, candidates: Sequence[Candidate], free: Resources) -> Decision:
        waits: dict[str, Wait] = {}
        for candidate in sorted(candidates, key=lambda c: c.sequence):
            wait = self._admit(candidate, free)
            if wait is None:
                return Decision(start=candidate, waits=waits)
            waits[candidate.job_id] = wait
        return Decision(waits=waits)

    def _admit(self, candidate: Candidate, free: Resources) -> Wait | None:
        """Return None when the candidate may start now."""
        if never := candidate.demand.shortage(self._usable):
            return Wait(reason=WaitReason.UNSCHEDULABLE, short_of=never)
        if short := candidate.demand.shortage(free):
            return Wait(reason=WaitReason.BUSY, short_of=short)
        return None
