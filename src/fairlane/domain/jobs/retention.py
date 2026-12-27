"""How long finished work is kept."""

from dataclasses import dataclass, fields
from typing import Final, Protocol

from fairlane._numbers import is_zero_or_more
from fairlane.domain.jobs.entities import All
from fairlane.errors import ConfigurationError

LONGEST_DAYS: Final = 1_000_000
"""The largest age in days, which leaves every date that a database works out in its range."""


@dataclass(frozen=True, slots=True, kw_only=True)
class Retention:
    """Ages in days after which stored rows may be deleted. None keeps them for ever.

    Work that is unfinished or uncertain is never deleted, and neither is its history or its
    idempotency key, whatever their age. An event that no broker has yet stays too.
    """

    succeeded_days: float | None = 7
    """Succeeded jobs with their results, counted from when they finished."""
    failed_days: float | None = 30
    """Failed and cancelled jobs, counted from when they ended. They cannot be retried after."""
    history_days: float | None = 30
    """Ended attempts and operator actions. They may outlive their job."""
    key_days: float | None = 30
    """Idempotency keys, counted from the submission. They may outlive their job, and the key of a
    failed job lasts at least as long as the job, which can still be retried."""
    event_days: float | None = 7
    """Events that a broker has, counted from when it confirmed them."""
    refused_days: float | None = 30
    """Messages that became no job, and events that a broker did not take."""

    def __post_init__(self) -> None:
        for field in fields(self):
            value = getattr(self, field.name)
            if value is not None and not (is_zero_or_more(value) and value <= LONGEST_DAYS):
                raise ConfigurationError(
                    f"{field.name} must be a number of days from 0 to {LONGEST_DAYS}."
                )


@dataclass(frozen=True, slots=True, kw_only=True)
class Cleanup:
    """How many rows a cleanup deleted, or would delete."""

    succeeded: int = 0
    """Succeeded jobs."""
    failed: int = 0
    """Failed and cancelled jobs."""
    history: int = 0
    """History entries."""
    keys: int = 0
    """Idempotency keys."""
    events: int = 0
    """Events that a broker has."""
    refused: int = 0
    """Messages that became no job, and events that a broker did not take."""


@dataclass(frozen=True, slots=True, kw_only=True)
class TenantDeletion:
    """How many rows of a tenant a deletion removed, or would remove now."""

    jobs: int = 0
    """Jobs in every state, with their payloads and results."""
    steps: int = 0
    """Stored steps of those jobs."""
    history: int = 0
    """History entries."""
    keys: int = 0
    """Idempotency keys."""
    schedules: int = 0
    """Schedules."""
    events: int = 0
    """Events about its jobs, also those that no broker has yet."""
    refused: int = 0
    """Messages for it that became no job."""
    left: int = 0
    """Jobs that stay for now, because a worker runs them. They are not in the other numbers. A
    deletion asks them to stop. Repeat it until this is 0."""


class RetentionStore(Protocol):
    """Deletes what a retention policy no longer needs."""

    async def preview_cleanup(self, retention: Retention, *, tenant: str | All | None) -> Cleanup:
        """Count what ``clean_up`` would delete now for a tenant, for no tenant or for ALL."""
        ...

    async def clean_up(self, retention: Retention, *, tenant: str | All | None) -> Cleanup:
        """Delete expired rows in small transactions. Stopping half way loses nothing.

        Each deletion checks again that the row is still expired, so a job that was retried
        since it was found stays.
        """
        ...
