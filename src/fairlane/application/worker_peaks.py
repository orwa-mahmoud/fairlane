"""What a worker remembers for its report: the most its jobs held, and child CPU and memory."""

from fairlane.domain.scheduling.resources import Resources
from fairlane.domain.scheduling.seen import KINDS_SHOWN, OTHER
from fairlane.domain.workers import ComputeUse


class WorkerPeaks:
    """The peak held since the worker started, and the child use of each kind."""

    def __init__(self) -> None:
        self.held = Resources()
        self.compute: dict[str, ComputeUse] = {}

    def note_held(self, used: Resources) -> None:
        """Keep the most the jobs have held at once."""
        self.held = self.held.most(used)

    def note_child(self, kind: str, *, cpu_seconds: float, memory_peak_mib: int) -> None:
        """Add one calculation attempt. After 100 kinds, later kinds count as ``other``."""
        name = kind
        if name not in self.compute and len(self.compute) >= KINDS_SHOWN:
            name = OTHER
        previous = self.compute.get(name)
        if previous is None:
            self.compute[name] = ComputeUse.of_attempt(
                cpu_seconds=cpu_seconds, memory_peak_mib=memory_peak_mib
            )
            return
        self.compute[name] = previous.with_attempt(
            cpu_seconds=cpu_seconds, memory_peak_mib=memory_peak_mib
        )
