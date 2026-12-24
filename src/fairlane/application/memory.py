"""Looks at the memory in use before jobs are started."""

import logging
import time
from collections.abc import Callable
from typing import Final

from fairlane.domain.scheduling.memory import MemoryInUse

logger = logging.getLogger("fairlane.worker")

LOG_PAUSE_SECONDS: Final = 60.0
"""The shortest time between two records, because memory can go above the limit and back often."""


class MemoryWatch:
    """Reads the memory in use, and tells the log when it stops new jobs."""

    def __init__(
        self, read: Callable[[], int], *, total_mib: int, pause_above: int, worker: str
    ) -> None:
        self._read = read
        """Returns the MiB in use."""
        self._total_mib = total_mib
        self._pause_above = pause_above
        self._worker = worker
        self._logged_at: float | None = None

    def look(self) -> MemoryInUse:
        """Read the memory in use now."""
        used, error = None, None
        try:
            used = self._read()
        except (OSError, ValueError) as exc:
            error = exc
        found = MemoryInUse(used_mib=used, total_mib=self._total_mib, pause_above=self._pause_above)
        if found.paused:
            self._tell(found, error)
        return found

    def _tell(self, found: MemoryInUse, error: Exception | None) -> None:
        now = time.monotonic()
        if self._logged_at is not None and now - self._logged_at < LOG_PAUSE_SECONDS:
            return
        self._logged_at = now
        if error is not None:
            logger.error(
                "Worker %s cannot read the memory in use and starts no new jobs until it can.",
                self._worker,
                exc_info=error,
            )
            return
        logger.warning(
            "Worker %s starts no new jobs while more than %d%% of the memory is in use."
            " Now it is %s of %d MiB. This is logged at most once a minute.",
            self._worker,
            found.pause_above,
            found.used_mib,
            found.total_mib,
        )
