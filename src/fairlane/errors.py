"""Errors raised to callers and operators."""

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from fairlane.domain.jobs.failures import Failure


class FairlaneError(Exception):
    """Base class of every error Fairlane raises on purpose."""


class ConfigurationError(FairlaneError):
    """A setting is missing, malformed or contradicts another setting."""


class UnknownBackendError(ConfigurationError):
    """The selected backend name is not one Fairlane supports."""

    def __init__(self, name: str, supported: tuple[str, ...]) -> None:
        text = f"Unknown backend {name!r}. Choose one of: {', '.join(supported)}."
        _, plus, driver = name.partition("+")
        if driver:
            text += f" Write the URL without {plus}{driver}, because Fairlane chooses the driver."
        super().__init__(text)
        self.name = name
        self.supported = supported


class MissingDriverError(ConfigurationError):
    """The selected feature needs a driver that is not installed."""

    def __init__(self, feature: str, extra: str) -> None:
        super().__init__(
            f"{feature} needs a driver that is not installed. "
            f"Install it with: pip install 'fairlane[{extra}]'"
        )
        self.feature = feature
        self.extra = extra


class InvalidJobError(FairlaneError):
    """A job was described in a way that cannot be stored or run."""


class InvalidResourcesError(InvalidJobError):
    """A resource amount is negative, fractional or impossible."""


class CapacityExceededError(FairlaneError):
    """A reservation would exceed a worker's budget or repeat an existing one."""

    def __init__(self, job_id: str, short_of: tuple[str, ...]) -> None:
        reason = f"not enough {', '.join(short_of)}" if short_of else "it already holds capacity"
        super().__init__(f"Cannot reserve capacity for job {job_id}: {reason}.")
        self.job_id = job_id
        self.short_of = short_of


class InvalidPayloadError(InvalidJobError):
    """A payload or result does not match its registered type."""


class PayloadTooLargeError(InvalidPayloadError):
    """A payload or result is larger than the configured limit."""

    def __init__(self, size: int, limit: int) -> None:
        super().__init__(
            f"The encoded value is {size} bytes and the limit is {limit}. "
            "Store large data elsewhere and pass a reference to it."
        )
        self.size = size
        self.limit = limit


class UnknownJobError(FairlaneError):
    """No handler is registered for a job's kind and payload version."""

    def __init__(self, kind: str, version: int, known_versions: tuple[int, ...]) -> None:
        detail = (
            f"This process knows version {', '.join(map(str, known_versions))} of it."
            if known_versions
            else "No version of it is registered in this process."
        )
        super().__init__(f"No handler for job {kind!r} with payload version {version}. {detail}")
        self.kind = kind
        self.version = version


class InvalidTransitionError(FairlaneError):
    """A job cannot move from its current state to the requested one."""

    def __init__(self, current: str, target: str) -> None:
        super().__init__(f"A job that is {current} cannot become {target}.")
        self.current = current
        self.target = target


class JobNotFoundError(FairlaneError):
    """The tenant has no job with this id, or no job without a tenant has it."""

    def __init__(self, job_id: str, *, tenant: str | None) -> None:
        super().__init__(_nothing_named(f"job {job_id}", tenant))
        self.job_id = job_id


class ScheduleNotFoundError(FairlaneError):
    """The tenant has no schedule of this name, or no schedule without a tenant has it."""

    def __init__(self, name: str, *, tenant: str | None) -> None:
        super().__init__(_nothing_named(f"schedule {name!r}", tenant))
        self.name = name


class EventNotFoundError(FairlaneError):
    """No event for this tenant has this id, or it is on its way already."""

    def __init__(self, event_id: str) -> None:
        super().__init__(
            f"There is no event {event_id} for this tenant that was sent or set aside. "
            "An event that waits is sent by itself."
        )
        self.event_id = event_id


class MessageNotFoundError(FairlaneError):
    """No refused message for this tenant has this id."""

    def __init__(self, message_id: str) -> None:
        super().__init__(
            f"There is no refused message {message_id} for this tenant that can be used again. "
            "One that was too large to keep has to be sent again by its sender."
        )
        self.message_id = message_id


class ScheduleConflictError(FairlaneError):
    """The tenant has a schedule of this name, or the same job at the same times, already."""


class IdempotencyConflictError(FairlaneError):
    """An idempotency key was reused for different work."""

    def __init__(self, key: str, job_id: str) -> None:
        super().__init__(
            f"The idempotency key already belongs to job {job_id} with different input. "
            "Use a new key for new work."
        )
        self.key = key
        self.job_id = job_id


class OperationError(FairlaneError):
    """A registered database operation failed and its transaction was rolled back."""

    def __init__(self, name: str) -> None:
        super().__init__(f"Database operation {name!r} failed. Its changes were rolled back.")
        self.name = name


class OperationResultError(FairlaneError):
    """A database operation returned something tied to its connection.

    In a compute job it also says that an operation took or returned a value that cannot pass
    between two processes.
    """

    def __init__(self, name: str, type_name: str, *, explanation: str | None = None) -> None:
        super().__init__(
            explanation
            or f"Database operation {name!r} returned a {type_name}. Return plain values, "
            "dataclasses, lists, tuples, sets or dictionaries, because the connection is gone "
            "once the operation ends."
        )
        self.name = name


class JobFailedError(FairlaneError):
    """Raise this in a handler to fail an attempt with a message that is safe to store.

    Any other exception is stored by its type name only, because its text may hold private data.
    Pass ``retry=False`` when another attempt cannot help, or ``retry_after_seconds`` when the
    other side said how long to wait. ``code`` is a short name for the reason, such as
    ``CARD_EXPIRED``, by which such jobs can be found. Without it the code is the name of the
    error's class.
    """

    # A class of the application may leave out the call of this one's __init__.
    code: str | None = None
    retry: bool = True
    retry_after_seconds: float | None = None

    def __init__(
        self,
        message: str,
        *,
        code: str | None = None,
        retry: bool = True,
        retry_after_seconds: float | None = None,
    ) -> None:
        super().__init__(message)
        self.code = code
        self.retry = retry
        self.retry_after_seconds = retry_after_seconds


class EffectNotAppliedError(JobFailedError):
    """Raise this inside an unrepeatable step when its effect certainly did not happen."""


class UncertainOutcomeError(FairlaneError):
    """An external effect may or may not have happened, so the job needs an operator.

    A handler may raise it, and an unrepeatable step raises it when an earlier attempt stopped
    in the middle of it.
    """


class HandlerFailedError(FairlaneError):
    """A handler failed in a child process, which described the error before it was lost."""

    def __init__(self, failure: "Failure") -> None:
        super().__init__(failure.note)
        self.failure = failure


class HandlerProcessLostError(FairlaneError):
    """A child process ended without reporting how its job went."""

    def __init__(self, job_id: str) -> None:
        super().__init__(
            f"The process running job {job_id} ended unexpectedly. "
            "It may have crashed or used more memory than the host allows."
        )
        self.job_id = job_id


class AttemptTimeoutError(FairlaneError):
    """An attempt ran longer than its job allows."""

    def __init__(self, seconds: float) -> None:
        super().__init__(f"The attempt was stopped after {seconds:g} seconds.")


class StaleJobError(FairlaneError):
    """The job changed since it was read, so the requested action was not taken."""

    def __init__(self, job_id: str) -> None:
        super().__init__(
            f"Job {job_id} changed since it was read. Read it again before acting on it."
        )
        self.job_id = job_id


class JobRunningError(FairlaneError):
    """A running job cannot be cancelled inside the caller's own transaction."""

    def __init__(self, job_id: str) -> None:
        super().__init__(
            f"Job {job_id} is running, and an open transaction that changes it would keep its "
            "worker from renewing its jobs. Cancel it after the commit, without connection."
        )
        self.job_id = job_id


class BrokerError(FairlaneError):
    """A message broker could not be reached or did not answer in time."""


class StoreError(FairlaneError):
    """The database could not complete an operation."""


class StoreBusyError(StoreError):
    """The database was busy for longer than the configured wait. Trying again is safe."""


class IdempotencyKeyBusyError(StoreBusyError):
    """The key is being saved elsewhere, and the submission was asked not to wait for that.

    Try again once the other transaction has ended. If it committed you get its job, and if it
    rolled back yours is saved. Your own transaction stays usable.
    """

    def __init__(self, reason: str = "Another transaction is saving this idempotency key") -> None:
        super().__init__(f"{reason}. This call saved nothing, so trying again is safe.")


class StoreConflictError(StoreBusyError):
    """The database undid a transaction that collided with another one."""


class DuplicateRowError(StoreError):
    """A write would break a uniqueness rule."""


class LeaseLostError(FairlaneError):
    """An attempt no longer owns its job, so its outcome was not recorded."""

    def __init__(self, job_id: str) -> None:
        super().__init__(
            f"This worker no longer holds the lease of job {job_id}. Its outcome was not recorded."
        )
        self.job_id = job_id


class SchemaError(StoreError):
    """The stored tables do not match what this release understands."""

    def __init__(self, found: int, supported: int, *, oldest: int | None = None) -> None:
        super().__init__(
            f"The database has Fairlane schema version {found} and this release uses {supported}. "
            + (
                "Run 'fairlane migrate' first."
                if found < supported
                else f"These tables need a release that knows version {oldest or found} or later. "
                "Upgrade Fairlane before using this database."
            )
        )
        self.found = found
        self.supported = supported


def _nothing_named(what: str, tenant: str | None) -> str:
    if tenant is None:
        return f"No {what} exists without a tenant. If it belongs to a tenant, give the tenant."
    return f"No {what} exists for this tenant."
