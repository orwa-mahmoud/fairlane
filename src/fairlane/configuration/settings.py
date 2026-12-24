"""Settings shared by producers, workers and the command line.

A value passed in code wins over its environment variable, which wins over the default. Each
variable is the field name in capitals after ``FAIRLANE_``.
"""

import os
from dataclasses import Field, dataclass, field, fields
from typing import TYPE_CHECKING, Any, Self

from fairlane._numbers import is_positive
from fairlane.configuration.lanes import read_capacity
from fairlane.errors import ConfigurationError

if TYPE_CHECKING:
    from collections.abc import Mapping

    from fairlane.domain.scheduling.capacity import Capacity

ENVIRONMENT_PREFIX = "FAIRLANE_"

_TEXT = {"text": True}
"""Marks a setting whose variable is not a plain number."""
_SWITCH = {"switch": True}
"""Marks a setting that is on or off."""
_SWITCH_WORDS = {"true": True, "false": False}


@dataclass(frozen=True, slots=True, kw_only=True)
class Settings:
    """Limits and intervals. Names end in their unit.

    A worker uses one of two modes. FIFO is the default: ``jobs_at_once`` jobs run, first in,
    first out. With ``cpu_millicores`` and ``memory_mib`` it runs as many jobs as fit both.
    """

    jobs_at_once: int | None = None
    """How many jobs a worker runs at once, first in, first out. 50 when nothing is set."""
    cpu_millicores: int | None = None
    """The CPU for a worker's jobs, in thousandths of a core. Set it together with
    ``memory_mib`` and without ``jobs_at_once``. Every job must then state its own."""
    memory_mib: int | None = None
    """The memory for a worker's jobs in MiB. Set it together with ``cpu_millicores``."""
    lanes: str = field(default="", metadata=_TEXT)
    """Lanes of your own, and what lanes get: ``replies:10-60,emails,reports:0-20``.

    The first number is always kept free for the lane and the second is the most it may use.
    Without numbers it shares what is free. With CPU and memory these are percents, such as
    ``replies:20%-100%``, and lanes named first go first. ``interactive``, ``standard`` and
    ``heavy`` always exist and may be named too.
    """
    compute_max: int | str | None = field(default=None, metadata=_TEXT)
    """The most calculation jobs at once, such as ``2``, or with CPU and memory a percent of them,
    such as ``50%``. They count in the total either way. No limit of their own when not set."""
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
    keep_error_messages: bool = field(default=False, metadata=_SWITCH)
    """Whether workers store the text of every error, up to 1,000 characters for each attempt.

    It may hold private data, so it is shown like payloads and results: with ``--content``, and on
    the admin page to those who may ``view_data``. Without it only the type of an error is stored,
    and the text of the errors that are meant for operators, such as ``JobFailedError``.
    """

    def __post_init__(self) -> None:
        for each in fields(self):
            value = getattr(self, each.name)
            if each.metadata == _SWITCH:
                if type(value) is not bool:
                    raise ConfigurationError(f"{each.name} must be True or False.")
                continue
            optional = value is None or (type(value) is int and value == each.default == 0)
            if each.metadata == _TEXT or optional:
                continue
            allowed = (int,) if _is_whole(each) else (int, float)
            if type(value) not in allowed or not is_positive(value):
                raise ConfigurationError(f"{each.name} must be {_kind(each)} greater than zero.")
        _ = self.capacity  # Refuses amounts and lanes that do not fit together.

    @property
    def capacity(self) -> "Capacity":
        """What a worker with these settings may run at once."""
        return read_capacity(
            jobs_at_once=self.jobs_at_once,
            cpu_millicores=self.cpu_millicores,
            memory_mib=self.memory_mib,
            lanes=self.lanes,
            compute_max=self.compute_max,
        )

    @classmethod
    def load(cls, environment: "Mapping[str, str] | None" = None, **overrides: Any) -> Self:
        """Build settings from the environment and explicit overrides."""
        source = os.environ if environment is None else environment
        values: dict[str, Any] = {}
        for each in fields(cls):
            text = source.get(_variable(each))
            if text is not None:
                values[each.name] = _read(each, text)
        return cls(**(values | overrides))


def _read(setting: Field[Any], text: str) -> str | float | bool:
    """Turn the text of a variable into the value of its setting."""
    if setting.metadata == _TEXT:
        return text
    if setting.metadata == _SWITCH:
        if text.lower() not in _SWITCH_WORDS:
            raise ConfigurationError(f"{_variable(setting)} must be true or false.")
        return _SWITCH_WORDS[text.lower()]
    return _number(setting, text)


def _variable(setting: Field[Any]) -> str:
    return ENVIRONMENT_PREFIX + setting.name.upper()


def _is_whole(setting: Field[Any]) -> bool:
    return not isinstance(setting.default, float)


def _kind(setting: Field[Any]) -> str:
    return "a whole number" if _is_whole(setting) else "a number"


def _number(setting: Field[Any], text: str) -> float:
    try:
        return int(text) if _is_whole(setting) else float(text)
    except ValueError as exc:
        raise ConfigurationError(f"{_variable(setting)} must be {_kind(setting)}.") from exc
