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
