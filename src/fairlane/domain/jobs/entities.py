"""What a job is: the immutable submission and the state of its attempts."""

from dataclasses import dataclass, field
from datetime import UTC, datetime
from enum import StrEnum
from typing import Final

from fairlane.domain.scheduling.resources import Resources
from fairlane.errors import InvalidJobError

MAX_NAME_LENGTH: Final = 100
MAX_KEY_LENGTH: Final = 200
MAX_PRIORITY: Final = 100


class Lane(StrEnum):
    """The service class a job runs in. Priority never moves a job to another lane."""

    INTERACTIVE = "interactive"
    STANDARD = "standard"
    HEAVY = "heavy"


class JobState(StrEnum):
    """Where a job is in its life."""

    SCHEDULED = "scheduled"
    """Submitted with a due time that has not arrived. Never attempted."""
    WAITING = "waiting"
    """Due. A worker may start it when ordering and capacity allow."""
    RUNNING = "running"
    """Leased to one worker for one attempt."""
    RETRYING = "retrying"
    """An attempt failed and the next one waits for its backoff to pass."""
    SUCCEEDED = "succeeded"
    """Finished. The result is stored."""
    FAILED = "failed"
    """Out of attempts, or failed in a way that a retry cannot fix."""
    CANCELLED = "cancelled"
    """Stopped on request, and confirmed to have stopped."""
    UNCERTAIN = "uncertain"
    """An external effect may or may not have happened. An operator decides what follows."""


class JobEvent(StrEnum):
    """What an entry in a job's history records."""

    SUCCEEDED = "succeeded"
    RETRYING = "retrying"
    FAILED = "failed"
    UNCERTAIN = "uncertain"
    CANCELLED = "cancelled"
    RELEASED = "released"
    """A stopping worker gave the job back. The attempt does not count."""
    LEASE_LOST = "lease_lost"
    """The worker vanished and its lease ran out."""
    CANCEL_REQUESTED = "cancel_requested"
    RETRIED = "retried"
    """An operator allowed new attempts after a failure."""
    RESOLVED = "resolved"
    """An operator decided what an uncertain outcome was."""


class Resolution(StrEnum):
    """What an operator found out about an uncertain job."""

    SUCCEEDED = "succeeded"
    """The work is complete."""
    FAILED = "failed"
    """The work will not be completed."""
    REPEAT = "repeat"
    """The unconfirmed effect did not happen. Run the job again, including that step."""
    CONTINUE = "continue"
    """The unconfirmed effect did happen. Run the job again, skipping that step."""


class Profile(StrEnum):
    """How a handler spends its time, which decides where it runs."""

    IO = "io"
    """An async handler on the worker's event loop."""
    COMPUTE = "compute"
    """A plain function in a child process."""


DEFAULT_DEMAND: Final = {
    Profile.IO: Resources(cpu_millicores=50, memory_mib=32, tasks=1),
    Profile.COMPUTE: Resources(cpu_millicores=1000, memory_mib=256, tasks=1, processes=1),
}


@dataclass(frozen=True, slots=True, kw_only=True)
class JobSubmission:
    """Everything a caller decides about a job. It never changes after submission."""

    tenant: str
    kind: str
    payload: str = field(repr=False)
    payload_version: int = 1
    lane: Lane = Lane.STANDARD
    priority: int = 0
    demand: Resources = DEFAULT_DEMAND[Profile.IO]
    max_attempts: int = 3
    due_at: datetime | None = None
    ordering_key: str | None = None
    idempotency_key: str | None = None
    correlation_id: str | None = None
    """Ties the job to the request or trace it came from. It has no effect on the job."""

    def __post_init__(self) -> None:
        validate_name("tenant", self.tenant)
        validate_name("kind", self.kind)
        for name in ("ordering_key", "idempotency_key", "correlation_id"):
            value = getattr(self, name)
            if value is not None:
                validate_name(name, value, limit=MAX_KEY_LENGTH)
        _validate_count("payload_version", self.payload_version, minimum=1)
        _validate_count("max_attempts", self.max_attempts, minimum=1)
        _validate_count("priority", self.priority, minimum=-MAX_PRIORITY, maximum=MAX_PRIORITY)
        if self.demand.tasks != 1 or self.demand.processes > 1:
            raise InvalidJobError("A job uses exactly one task slot and at most one process slot.")
        if self.due_at is not None:
            object.__setattr__(self, "due_at", as_utc("due_at", self.due_at))


@dataclass(frozen=True, slots=True, kw_only=True)
class Lease:
    """One worker's exclusive claim on one attempt.

    The generation grows with every claim, so a worker that lost its lease cannot pass for the
    current holder even when both use the same worker name.
    """

    owner: str
    generation: int
    expires_at: datetime


@dataclass(frozen=True, slots=True, kw_only=True)
class Outcome:
    """How a job ended, or why its latest attempt did not finish."""

    result: str | None = field(default=None, repr=False)
    error: str | None = None


@dataclass(frozen=True, slots=True, kw_only=True)
class Job:
    """A stored job: its submission and the current state of its attempts."""

    id: str
    sequence: int
    submission: JobSubmission
    state: JobState
    created_at: datetime
    due_at: datetime
    attempts: int = 0
    attempt_limit: int = 1
    """Attempts allowed so far. An operator's retry raises it."""
    generation: int = 0
    lease: Lease | None = None
    cancel_requested: bool = False
    started_at: datetime | None = None
    """When the latest attempt started."""
    finished_at: datetime | None = None
    outcome: Outcome = Outcome()


@dataclass(frozen=True, slots=True, kw_only=True)
class HistoryEntry:
    """One ended attempt, or one action an operator took."""

    at: datetime
    event: JobEvent
    generation: int
    attempt: int
    actor: str
    """The worker that ran the attempt, or whoever took the action."""
    note: str | None = None
    started_at: datetime | None = None


def as_utc(name: str, value: datetime) -> datetime:
    """Convert to UTC, refusing times that do not name exactly one instant."""
    if value.tzinfo is None or value.utcoffset() is None:
        raise InvalidJobError(f"{name} must carry a time zone, for example datetime.now(UTC).")
    instant = value.astimezone(UTC)
    if instant.astimezone(value.tzinfo).replace(tzinfo=None) != value.replace(tzinfo=None):
        raise InvalidJobError(
            f"{name} falls in an hour that {value.tzinfo} skips when its clocks change."
        )
    return instant


def validate_name(name: str, value: object, *, limit: int = MAX_NAME_LENGTH) -> None:
    """Accept only text that every supported database stores and compares exactly."""
    if not isinstance(value, str) or not value:
        raise InvalidJobError(f"{name} must be text that is not empty.")
    # Some databases measure text in UTF-16 units, where an emoji counts as two.
    length = len(value.encode("utf-16-le", "surrogatepass")) // 2
    if length > limit:
        raise InvalidJobError(f"{name} is {length} characters long. The limit is {limit}.")
    if value != value.strip() or not value.isprintable():
        raise InvalidJobError(
            f"{name} must not start or end with spaces or contain control characters."
        )


def _validate_count(name: str, value: int, *, minimum: int, maximum: int = 2**31 - 1) -> None:
    if type(value) is not int or not minimum <= value <= maximum:
        raise InvalidJobError(f"{name} must be a whole number from {minimum} to {maximum}.")
