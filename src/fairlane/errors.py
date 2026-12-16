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
