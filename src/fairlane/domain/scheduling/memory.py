"""The memory that is really in use, whatever the jobs said they need."""

from dataclasses import dataclass


@dataclass(frozen=True, slots=True, kw_only=True)
class MemoryInUse:
    """One look at the memory of a worker's server: its container, or else the whole computer."""

    used_mib: int | None
    """What is in use, without what the system frees by itself. None when it could not be read."""
    total_mib: int
    """What there is."""
    pause_above: int
    """The percent in use above which the worker starts nothing new."""

    @property
    def paused(self) -> bool:
        """Whether the worker starts nothing new. It does not guess when it cannot read."""
        return self.used_mib is None or self.used_mib * 100 > self.total_mib * self.pause_above
