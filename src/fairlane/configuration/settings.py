"""Settings shared by producers, workers and the command line.

A value passed in code wins over its environment variable, which wins over the default. Each
variable is the field name in capitals after ``FAIRLANE_``.
"""

import os
from dataclasses import dataclass, fields
from typing import TYPE_CHECKING, Any, Self

from fairlane._numbers import is_positive
from fairlane.errors import ConfigurationError

if TYPE_CHECKING:
    from collections.abc import Mapping

ENVIRONMENT_PREFIX = "FAIRLANE_"


@dataclass(frozen=True, slots=True, kw_only=True)
class Settings:
    """Limits and intervals. Names end in their unit."""

    max_payload_bytes: int = 64 * 1024
    """The largest payload or result of one job."""
    pool_size: int = 5
    """The most connections one client opens. One of them only ever renews leases.

    Workers share their client's pool, so the number of running jobs never adds connections.
    """
    database_wait_seconds: float = 10.0
    """How long to wait for a lock held by another writer."""
    lease_seconds: float = 30.0
    """How long a job stays with a worker that stopped responding. Renewed three times as often."""
    poll_seconds: float = 1.0
    """How often an idle worker looks at the queue when nothing wakes it."""
    report_seconds: float = 10.0
    """How often a worker reports its load. It counts as lost after missing three reports."""
    drain_seconds: float = 30.0
    """How long a stopping worker lets running jobs finish."""
    jobs_ahead: int = 0
    """How many jobs a worker with no free slot takes in advance.

    They start the moment a slot is free, which helps with many short jobs. Until then no other
    worker can run them, and more urgent work submitted meanwhile starts after them.
    """

    def __post_init__(self) -> None:
        for field in fields(self):
            value = getattr(self, field.name)
            if field.default == 0 and type(value) is int and value == 0:
                continue
            if type(value) not in (int, float) or not is_positive(value):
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
