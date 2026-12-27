"""What a job is: the immutable submission and the state of its attempts."""

import re
from dataclasses import dataclass, field
from datetime import UTC, datetime
from enum import Enum, StrEnum
from numbers import Real
from typing import Any, Final, Self
from uuid import UUID

from fairlane.domain.scheduling.resources import Resources
from fairlane.errors import InvalidJobError

MAX_NAME_LENGTH: Final = 100
MAX_KEY_LENGTH: Final = 200
MAX_PRIORITY: Final = 100
MAX_PERCENT: Final = 100
MAX_PROGRESS_LENGTH: Final = 200
MAX_COUNT: Final = 2**31 - 1
"""The largest number that every database keeps in the column of a count."""
DEFAULT_MAX_ATTEMPTS: Final = 3
"""How often a job may be tried when nothing else is said."""

_LANE_NAME: Final = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,63}")
LANE_NAME_RULE: Final = (
    "A lane's name has up to 64 letters, digits, '-', '_' and '.', "
    "and starts with a letter or digit."
)


class All(Enum):
    """The type of ``ALL``."""

    ALL = "all"
    """Every tenant, and the jobs without one."""


ALL: Final = All.ALL
"""Asks for every tenant, and for the jobs without one."""


class Lane(StrEnum):
    """The lanes that every worker knows. Others can be added by name in ``Settings.lanes``."""

    INTERACTIVE = "interactive"
    """Somebody waits for the result."""
    STANDARD = "standard"
    """Ordinary work, and the default."""
    HEAVY = "heavy"
    """Large or long work that must not hold up the rest."""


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
    """An attempt finished the job."""
    RETRYING = "retrying"
    """An attempt failed and another one follows."""
    FAILED = "failed"
    """An attempt failed and no other follows."""
    UNCERTAIN = "uncertain"
    """An attempt ended without saying whether its effect happened."""
    CANCELLED = "cancelled"
    """The job stopped on request."""
    RELEASED = "released"
    """A stopping worker gave the job back. The attempt does not count."""
    LEASE_LOST = "lease_lost"
    """The worker vanished and its lease ran out."""
    CANCEL_REQUESTED = "cancel_requested"
    """Someone asked a running job to stop."""
    RETRIED = "retried"
    """An operator allowed new attempts after a failure."""
    RESOLVED = "resolved"
    """An operator decided what an uncertain outcome was."""
    RUN_BY_HAND = "run_by_hand"
    """An operator ran a schedule's job outside its times."""
    RUN_NOW = "run_now"
    """An operator moved the time of a delayed job to now."""


class ErrorCode(StrEnum):
    """The codes of the errors that Fairlane itself gives a job."""

    TIMED_OUT = "TIMED_OUT"
    """The attempt ran longer than its time limit."""
    WORKER_LOST = "WORKER_LOST"
    """The worker stopped responding during the attempt."""
    PROCESS_LOST = "PROCESS_LOST"
    """The child process of a calculation job ended without an answer."""
    UNKNOWN_OUTCOME = "UNKNOWN_OUTCOME"
    """The attempt was interrupted in a step that must not repeat, or its handler said that the
    outcome is unknown. Every uncertain job has this code, whatever interrupted it."""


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


class Publish(StrEnum):
    """What others are told through a broker when a job has ended."""

    OUTCOME = "outcome"
    """How it ended, with its id, kind, tenant and error code."""
    RESULT = "result"
    """The same with its result and the note of its error, which can hold private data."""


class Profile(StrEnum):
    """How a handler spends its time, which decides where it runs."""

    IO = "io"
    """An async handler on the worker's event loop."""
    COMPUTE = "compute"
    """A plain function in a child process."""


@dataclass(frozen=True, slots=True, kw_only=True)
class JobSubmission:
    """Everything a caller decides about a job. It never changes after submission."""

    tenant: str | None = None
    """Who the job belongs to, such as a company or workspace. It has its own turns and keys.
    Jobs without a tenant share one turn and one set of keys."""
    owner: str | None = None
    """The user the job was started for, by an id of yours. It finds jobs and decides nothing."""
    kind: str
    """The name the job is registered under."""
    payload: str = field(repr=False)
    """The input as JSON."""
    payload_version: int = 1
    """The version of the payload's shape, which selects the handler."""
    lane: str = Lane.STANDARD.value
    """The lane the job runs in: a built-in one or one of your own."""
    priority: int = 0
    """From -100 to 100. Higher goes first among the jobs of one tenant in a lane."""
    demand: Resources = field(default_factory=Resources)
    """The CPU and memory the job states. Zero means that it states none."""
    max_attempts: int = DEFAULT_MAX_ATTEMPTS
    """How often the job may be tried before it counts as failed."""
    due_at: datetime | None = None
    """The earliest start. It must carry a time zone. None means now."""
    ordering_key: str | None = None
    """Jobs of one tenant with the same key run one after another, in the order submitted."""
    idempotency_key: str | None = None
    """Submitting the same tenant, kind and key again returns the first job."""
    correlation_id: str | None = None
    """Ties the job to the request or trace it came from. It has no effect on the job."""
    publish: Publish | None = None
    """What a broker is told when the job has ended. None tells nothing."""

    def __post_init__(self) -> None:
        validate_tenant(self.tenant)
        validate_owner(self.owner)
        validate_name("kind", self.kind)
        for name in ("ordering_key", "idempotency_key", "correlation_id"):
            value = getattr(self, name)
            if value is not None:
                validate_name(name, value, limit=MAX_KEY_LENGTH)
        _validate_count("payload_version", self.payload_version, minimum=1)
        _validate_count("max_attempts", self.max_attempts, minimum=1)
        _validate_count("priority", self.priority, minimum=-MAX_PRIORITY, maximum=MAX_PRIORITY)
        object.__setattr__(self, "lane", validate_lane(self.lane))
        if self.due_at is not None:
            object.__setattr__(self, "due_at", as_utc("due_at", self.due_at))


@dataclass(frozen=True, slots=True, kw_only=True)
class Lease:
    """One worker's exclusive claim on one attempt.

    The generation grows with every claim, so a worker that lost its lease cannot pass for the
    current holder even when both use the same worker name.
    """

    owner: str
    """The name of the worker."""
    generation: int
    """The claim's number."""
    expires_at: datetime
    """When another worker may take the job over, unless the lease is renewed."""
    expired: bool = False
    """Whether that time had passed when the job was read, by the database's clock."""


@dataclass(frozen=True, slots=True, kw_only=True)
class Progress:
    """How far a running job says it has come."""

    percent: int | None = None
    """From 0 to 100, rounded down. None when the size of the work is not known."""
    text: str | None = None
    """What the job is doing now, for everyone who may see the job."""

    @classmethod
    def reported(cls, percent: float | None, text: str | None) -> Self:
        """Check what a handler reported."""
        if percent is None and text is None:
            raise InvalidJobError("Progress needs a percent, a text or both.")
        if percent is not None and not _is_percent(percent):
            raise InvalidJobError(
                f"The percent of progress must be a number from 0 to {MAX_PERCENT}."
            )
        if text is not None and not isinstance(text, str):
            raise InvalidJobError("The text of progress must be text.")
        if text is not None and len(text) > MAX_PROGRESS_LENGTH:
            raise InvalidJobError(
                f"The text of progress is {len(text)} characters long. "
                f"The limit is {MAX_PROGRESS_LENGTH}."
            )
        return cls(percent=None if percent is None else int(percent), text=text)


@dataclass(frozen=True, slots=True, kw_only=True)
class Outcome:
    """How a job ended, or why its latest attempt did not finish."""

    result: str | None = field(default=None, repr=False)
    """What the handler returned, as JSON."""
    error: str | None = None
    """The type of the latest error, with its message when that is safe to store."""
    error_code: str | None = None
    """The code of the latest error: the one its ``JobFailedError`` was given, an ``ErrorCode`` of
    Fairlane, or the name of the error's class. None for errors stored by a release before 0.2.0."""


@dataclass(frozen=True, slots=True, kw_only=True)
class Job:
    """A stored job: its submission and the current state of its attempts."""

    id: str
    """Identifies the job."""
    sequence: int
    """Its place in the order of submission. Pass it as ``before`` to read the next page."""
    submission: JobSubmission
    """What the caller asked for."""
    state: JobState
    """Where the job is in its life."""
    created_at: datetime
    """When it was submitted."""
    due_at: datetime
    """The earliest start of its next attempt."""
    attempts: int = 0
    """Attempts that count so far."""
    attempt_limit: int = 1
    """Attempts allowed so far. An operator's retry raises it."""
    generation: int = 0
    """Grows with every claim. ``retry`` and ``resolve`` use it to refuse a job that has changed,
    and so does ``cancel`` when you pass it."""
    lease: Lease | None = None
    """The claim of the worker that runs it, or None."""
    cancel_requested: bool = False
    """Whether a running job was asked to stop."""
    started_at: datetime | None = None
    """When the latest attempt started."""
    finished_at: datetime | None = None
    """When the job ended, or None."""
    progress: Progress | None = None
    """The newest progress its handler reported in the latest attempt."""
    outcome: Outcome = Outcome()
    """The result or the latest error."""

    @property
    def worker_lost_at(self) -> datetime | None:
        """When its worker lost the job by falling silent, or None.

        The job stays ``running`` until a worker takes it over.
        """
        return self.lease.expires_at if self.lease and self.lease.expired else None


@dataclass(frozen=True, slots=True, kw_only=True)
class HistoryEntry:
    """One ended attempt, or one action an operator took."""

    at: datetime
    """When it happened."""
    event: JobEvent
    """What happened."""
    generation: int
    """The claim it belongs to."""
    attempt: int
    """The attempt it belongs to, counted from 1."""
    actor: str
    """The worker that ran the attempt, or whoever took the action."""
    note: str | None = None
    """The error or the reason that was given."""
    message: str | None = field(default=None, repr=False)
    """The text of the error, which may hold private data. Workers store it only with
    ``Settings.keep_error_messages``, and it is None when ``note`` already has the text."""
    started_at: datetime | None = None
    """When the attempt started. None for an operator's action."""


def as_utc(name: str, value: datetime) -> datetime:
    """Convert to UTC, refusing times that do not name exactly one instant."""
    require_zone(name, value)
    try:
        instant = value.astimezone(UTC)
    except OverflowError as exc:
        raise InvalidJobError(f"{name} is not within the years 1 to 9999 in UTC.") from exc
    if instant.astimezone(value.tzinfo).replace(tzinfo=None) != value.replace(tzinfo=None):
        raise InvalidJobError(
            f"{name} falls in an hour that {value.tzinfo} skips when its clocks change."
        )
    return instant


def require_zone(name: str, value: Any) -> None:
    """Refuse what is no time, and a time that does not say which time zone it is in.

    Libraries such as Arrow have times of their own, with the methods of a datetime.
    """
    if not hasattr(value, "astimezone") or value.utcoffset() is None:
        raise InvalidJobError(
            f"{name} must be a datetime with a time zone, for example datetime.now(UTC)."
        )


def chosen[ChoiceT: StrEnum](name: str, value: object, choices: type[ChoiceT]) -> ChoiceT:
    """Return the member that ``value`` is or names, or say what there is to choose from."""
    if isinstance(value, str) and value in choices:
        return choices(value)
    raise InvalidJobError(f"{name} must be one of: {', '.join(choices)}. It is {value!r}.")


def job_id_text(job_id: object) -> str:
    """Return an id as it is stored. A database driver would report another type as a failure."""
    if not isinstance(job_id, (str, UUID)):
        raise InvalidJobError(f"job_id must be text, not {type(job_id).__name__}.")
    return str(job_id)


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


def is_lane_name(name: object) -> bool:
    """Tell whether a lane can have this name."""
    return isinstance(name, str) and _LANE_NAME.fullmatch(name) is not None


def validate_lane(lane: str) -> str:
    """Return the lane as plain text, or refuse a name that no worker could be told to serve."""
    if not is_lane_name(lane):
        raise InvalidJobError(f"The lane is {lane!r}. {LANE_NAME_RULE}")
    return str(lane)


def validate_tenant(tenant: str | None) -> None:
    """Accept None for no tenant. Empty text is refused, because it is a value that got lost."""
    if tenant is not None:
        validate_name("tenant", tenant)


def validate_owner(owner: str | None) -> None:
    """Accept None for no owner, and refuse empty text for the same reason as in a tenant."""
    if owner is not None:
        validate_name("owner", owner)


def _is_percent(value: object) -> bool:
    """Tell whether a number is a percent once it is rounded down.

    Shares that are added up may end a little above 100, and libraries bring numbers of their own.
    """
    if isinstance(value, bool) or not isinstance(value, Real) or value < 0:
        return False
    return bool(value < MAX_PERCENT + 1)


def _validate_count(name: str, value: int, *, minimum: int, maximum: int = MAX_COUNT) -> None:
    if type(value) is not int or not minimum <= value <= maximum:
        raise InvalidJobError(f"{name} must be a whole number from {minimum} to {maximum}.")
