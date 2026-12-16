"""Fair, resource-aware background jobs for asyncio."""

from fairlane._interpreter import require_supported_interpreter

require_supported_interpreter()

from fairlane.errors import (  # noqa: E402 - the interpreter check runs before newer syntax loads.
    ConfigurationError,
    FairlaneError,
    MissingDriverError,
    UnknownBackendError,
)

__all__ = [
    "ConfigurationError",
    "FairlaneError",
    "MissingDriverError",
    "UnknownBackendError",
]
