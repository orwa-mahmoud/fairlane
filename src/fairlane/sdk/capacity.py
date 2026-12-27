"""Reads a capacity record without opening the database."""

from pathlib import Path

from fairlane.application.capacity import replay_capacity as replay_observed
from fairlane.domain.scheduling.sizing import AskedSize, CapacityReport


def replay_capacity(
    path: Path,
    *,
    jobs_at_once: int | None = None,
    cpu_millicores: int | None = None,
    memory_mib: int | None = None,
) -> CapacityReport:
    """Advise from a record file written by ``fairlane capacity --record``."""
    return replay_observed(
        path,
        asked=AskedSize(
            jobs_at_once=jobs_at_once,
            cpu_millicores=cpu_millicores,
            memory_mib=memory_mib,
        ),
    )
