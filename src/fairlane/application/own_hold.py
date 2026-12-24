"""The application's own rule for how long a job waits before room is collected for it."""

import logging
from datetime import datetime, timedelta
from typing import Final

from fairlane.domain.scheduling.ports import DEFAULT_HOLD_SECONDS, Candidate, SchedulingPolicy

logger = logging.getLogger("fairlane.worker")

LOG_PAUSE: Final = timedelta(minutes=1)
"""The shortest time between two records, because a worker asks many times a second."""


class OwnHold:
    """Asks the policy for the hold time of a job, and uses the default when that fails."""

    def __init__(self, policy: SchedulingPolicy, *, worker: str) -> None:
        self._policy = policy
        self._worker = worker
        self._logged_at: datetime | None = None

    def __call__(self, candidate: Candidate, now: datetime) -> float:
        try:
            return self._policy.hold_seconds(candidate, now)
        except Exception:
            # It may fail for some jobs only, so a success does not end the pause.
            if self._logged_at is None or now - self._logged_at >= LOG_PAUSE:
                self._logged_at = now
                logger.exception(
                    "The hold_after_seconds function of worker %s failed for job %s (%s, lane %s)."
                    " Such jobs use %g seconds. This is logged at most once a minute.",
                    self._worker,
                    candidate.job_id,
                    candidate.kind,
                    candidate.lane,
                    DEFAULT_HOLD_SECONDS,
                )
            return DEFAULT_HOLD_SECONDS
