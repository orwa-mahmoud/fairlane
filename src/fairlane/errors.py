"""Errors raised to callers and operators."""


class FairlaneError(Exception):
    """Base class of every error Fairlane raises on purpose."""


class ConfigurationError(FairlaneError):
    """A setting is missing, malformed or contradicts another setting."""


class UnknownBackendError(ConfigurationError):
    """The selected backend name is not one Fairlane supports."""

    def __init__(self, name: str, supported: tuple[str, ...]) -> None:
        super().__init__(f"Unknown backend {name!r}. Choose one of: {', '.join(supported)}.")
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
            f"This process handles version {', '.join(map(str, known_versions))} of it."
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
    """The tenant has no job with this id."""

    def __init__(self, job_id: str) -> None:
        super().__init__(f"No job {job_id} exists for this tenant.")
        self.job_id = job_id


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
    """A database operation returned something tied to its connection."""

    def __init__(self, name: str, type_name: str) -> None:
        super().__init__(
            f"Database operation {name!r} returned a {type_name}. Return plain values, "
            "dataclasses, lists, tuples, sets or dictionaries, because the connection is gone "
            "once the operation ends."
        )
        self.name = name


class JobFailedError(FairlaneError):
    """Raise this in a handler to fail an attempt with a message that is safe to store.

    Any other exception is stored by its type name only, because its text may hold private data.
    """


class StoreError(FairlaneError):
    """The database could not complete an operation."""


class StoreBusyError(StoreError):
    """The database was busy for longer than the configured wait. Trying again is safe."""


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

    def __init__(self, found: int, supported: int) -> None:
        super().__init__(
            f"The database has Fairlane schema version {found} and this release uses {supported}. "
            + (
                "Upgrade Fairlane before using this database."
                if found > supported
                else "Run 'fairlane migrate' first."
            )
        )
        self.found = found
        self.supported = supported
