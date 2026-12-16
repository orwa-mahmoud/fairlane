"""Settings shared by producers, workers and the command line.

A value passed in code wins over its environment variable, which wins over the default. Each
variable is the field name in capitals after ``FAIRLANE_``.
"""

import os
from dataclasses import dataclass, fields
from typing import TYPE_CHECKING, Any, Self

from fairlane.errors import ConfigurationError

if TYPE_CHECKING:
    from collections.abc import Mapping

ENVIRONMENT_PREFIX = "FAIRLANE_"


@dataclass(frozen=True, slots=True, kw_only=True)
class Settings:
    """Limits and intervals. Names end in their unit."""

    max_payload_bytes: int = 64 * 1024
    pool_size: int = 5
    """Connections one process opens for short reads and writes."""
    database_wait_seconds: float = 10.0
    """How long to wait for a lock held by another writer."""

    def __post_init__(self) -> None:
        for field in fields(self):
            value = getattr(self, field.name)
            if type(value) not in (int, float) or not value > 0:
                raise ConfigurationError(f"{field.name} must be a number greater than zero.")

    @classmethod
    def load(cls, environment: "Mapping[str, str] | None" = None, **overrides: Any) -> Self:
        """Build settings from the environment and explicit overrides."""
        source = os.environ if environment is None else environment
        values: dict[str, Any] = {}
        for field in fields(cls):
            text = source.get(ENVIRONMENT_PREFIX + field.name.upper())
            if text is not None:
                values[field.name] = _number(field.name, text, whole=type(field.default) is int)
        return cls(**(values | overrides))


def _number(name: str, text: str, *, whole: bool) -> float:
    try:
        return int(text) if whole else float(text)
    except ValueError as exc:
        kind = "a whole number" if whole else "a number"
        raise ConfigurationError(f"{ENVIRONMENT_PREFIX}{name.upper()} must be {kind}.") from exc
