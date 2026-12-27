"""Settings shared by producers, workers and the command line.

A value passed in code wins over its environment variable, which wins over the default. Each
variable is the field name in capitals after ``FAIRLANE_``. An empty variable is not set.
The command line and the admin page read their own ``FAIRLANE_`` names from this module too.
"""

import difflib
import os
from collections.abc import Mapping
from dataclasses import Field, dataclass, field, fields, replace
from typing import TYPE_CHECKING, Any, Final, Literal, Self

from fairlane._numbers import is_positive
from fairlane.configuration.lanes import read_capacity, read_memory_limit
from fairlane.domain.scheduling.resources import Resources
from fairlane.errors import ConfigurationError

if TYPE_CHECKING:
    from fairlane.domain.scheduling.capacity import Capacity

ENVIRONMENT_PREFIX = "FAIRLANE_"

DATABASE_VARIABLE: Final = "FAIRLANE_DATABASE_URL"
"""The database URL of the command line."""
REDIS_VARIABLE: Final = "FAIRLANE_REDIS_URL"
"""The Redis URL of the command line, for wake-ups."""
REDIS_NAMESPACE_VARIABLE: Final = "FAIRLANE_REDIS_NAMESPACE"
"""The Redis namespace of the command line."""
DEFAULT_REDIS_NAMESPACE: Final = "default"
"""The namespace of processes that name none."""
ADMIN_VARIABLES: Final = ("FAIRLANE_UI_USER", "FAIRLANE_UI_PASSWORD")
"""The name and the password of the admin page."""
DISABLED_VARIABLE: Final = "FAIRLANE_UI_DISABLED"
"""What nobody may do on the admin page, with commas between the names."""
COMMAND_VARIABLES: Final = (
    DATABASE_VARIABLE,
    REDIS_VARIABLE,
    REDIS_NAMESPACE_VARIABLE,
    *ADMIN_VARIABLES,
    DISABLED_VARIABLE,
)
"""``FAIRLANE_`` names that the command line and the admin page read, beside the settings."""

AUTO: Final = "auto"
"""Stands for the size of the server that a worker runs on."""

_ANY_SERVER: Final = Resources(cpu_millicores=1000, memory_mib=1024)
"""Shows whether settings fit together before the size of the server is known."""

_SIZE = {"size": True}
"""Marks a setting that is a number or ``auto``."""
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
    cpu_millicores: int | Literal["auto"] | None = field(default=None, metadata=_SIZE)
    """The CPU for a worker's jobs, in thousandths of a core. Set it together with
    ``memory_mib`` and without ``jobs_at_once``. Every job must then state its own.

    ``auto`` takes all the CPU of the container, or of the computer when there is no limit. A
    worker reads it once, when it is made."""
    memory_mib: int | Literal["auto"] | None = field(default=None, metadata=_SIZE)
    """The memory for a worker's jobs in MiB. Set it together with ``cpu_millicores``. ``auto``
    takes all the memory of the container, or of the computer."""
    pause_above_memory: str | None = field(default=None, metadata=_TEXT)
    """Start nothing new while more than this percent of the container's or the computer's memory is
    really in use, such as ``85%``. Running jobs go on. Only with ``cpu_millicores`` and
    ``memory_mib``. When not set, the memory in use is never read."""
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
    and the text of the errors that are meant for operators, such as ``JobFailedError``. Those
    texts are hidden on the admin page together with the other data of a job.
    """

    def __post_init__(self) -> None:
        for each in fields(self):
            _require_usable(each, getattr(self, each.name))
        # Refuses amounts and lanes that do not fit together.
        capacity = self.for_server(_ANY_SERVER).capacity
        if self.pause_above_memory is not None:
            read_memory_limit(self.pause_above_memory, capacity.mode)

    @property
    def takes_server(self) -> bool:
        """Whether a worker takes all the CPU or all the memory of its server."""
        return AUTO in (self.cpu_millicores, self.memory_mib)

    def for_server(self, size: Resources) -> Self:
        """Return the same settings with the numbers of a server in place of ``auto``.

        A worker does this itself. Use it to check workers for a server that you know, for example
        in a ``Deployment``.
        """
        if not self.takes_server:
            return self
        cpu, memory = self.cpu_millicores, self.memory_mib
        return replace(
            self,
            cpu_millicores=size.cpu_millicores if cpu == AUTO else cpu,
            memory_mib=size.memory_mib if memory == AUTO else memory,
        )

    @property
    def capacity(self) -> "Capacity":
        """What a worker with these settings may run at once.

        With ``auto`` that depends on the server, so ask ``for_server`` first.
        """
        cpu, memory = self.cpu_millicores, self.memory_mib
        if isinstance(cpu, str) or isinstance(memory, str):
            raise ConfigurationError(
                "With auto, what a worker may run depends on its server. "
                "Name the size with settings.for_server(Resources(...)) first."
            )
        return read_capacity(
            jobs_at_once=self.jobs_at_once,
            cpu_millicores=cpu,
            memory_mib=memory,
            lanes=self.lanes,
            compute_max=self.compute_max,
        )

    @property
    def pause_above_percent(self) -> int | None:
        """``pause_above_memory`` as a number."""
        if self.pause_above_memory is None:
            return None
        return read_memory_limit(
            self.pause_above_memory, self.for_server(_ANY_SERVER).capacity.mode
        )

    @classmethod
    def load(cls, environment: "Mapping[str, str] | None" = None, **overrides: Any) -> Self:
        """Build settings from the environment and explicit overrides."""
        source = os.environ if environment is None else environment
        values: dict[str, Any] = {}
        for each in fields(cls):
            text = source.get(_variable(each))
            if text and not text.isspace():  # Empty is how a container passes on no value.
                values[each.name] = _read(each, text)
        return cls(**(values | overrides))


def _require_usable(setting: Field[Any], value: Any) -> None:
    """Refuse a value of the wrong type, and a number that is not greater than zero."""
    if setting.metadata == _SWITCH:
        if type(value) is not bool:
            raise ConfigurationError(f"{setting.name} must be True or False.")
        return
    optional = value is None or (type(value) is int and value == setting.default == 0)
    if setting.metadata == _TEXT or optional or _is_auto(setting, value):
        return
    allowed = (int,) if _is_whole(setting) else (int, float)
    if type(value) not in allowed or not is_positive(value):
        raise ConfigurationError(
            f"{setting.name} must be {_kind(setting)} greater than zero{_or_auto(setting)}."
        )


def _read(setting: Field[Any], text: str) -> str | float | bool:
    """Turn the text of a variable into the value of its setting."""
    if setting.metadata == _TEXT:
        return text
    word = text.strip().lower()
    if setting.metadata == _SWITCH:
        if word not in _SWITCH_WORDS:
            raise ConfigurationError(f"{_variable(setting)} must be true or false, got {text!r}.")
        return _SWITCH_WORDS[word]
    if _is_auto(setting, word):
        return AUTO
    return _number(setting, text)


def _variable(setting: Field[Any]) -> str:
    return ENVIRONMENT_PREFIX + setting.name.upper()


def known_variables() -> frozenset[str]:
    """Every ``FAIRLANE_`` name that a setting, the command line or the admin page reads."""
    return frozenset(_variable(each) for each in fields(Settings)) | frozenset(COMMAND_VARIABLES)


def unknown_variables(environment: Mapping[str, str] | None = None) -> tuple[str, ...]:
    """``FAIRLANE_`` names in the environment that nothing reads. Case does not count."""
    source = os.environ if environment is None else environment
    known = {name.upper() for name in known_variables()}
    found = [
        name
        for name in source
        if name.upper().startswith(ENVIRONMENT_PREFIX) and name.upper() not in known
    ]
    return tuple(sorted(found, key=str.upper))


def unknown_variables_warning(environment: Mapping[str, str] | None = None) -> str | None:
    """One warning that names unknown ``FAIRLANE_`` variables, without their values."""
    unknown = unknown_variables(environment)
    if not unknown:
        return None
    known = tuple(sorted(known_variables()))
    named = ", ".join(_unknown_name(name, known) for name in unknown)
    return f"These FAIRLANE_ variables have no effect: {named}."


def _unknown_name(name: str, known: tuple[str, ...]) -> str:
    close = difflib.get_close_matches(name.upper(), known, n=1)
    if close:
        return f"{name} (did you mean {close[0]}?)"
    return name


def _is_auto(setting: Field[Any], value: object) -> bool:
    return setting.metadata == _SIZE and value == AUTO


def _is_whole(setting: Field[Any]) -> bool:
    return not isinstance(setting.default, float)


def _kind(setting: Field[Any]) -> str:
    return "a whole number" if _is_whole(setting) else "a number"


def _or_auto(setting: Field[Any]) -> str:
    return f", or {AUTO}" if setting.metadata == _SIZE else ""


def _number(setting: Field[Any], text: str) -> float:
    try:
        return int(text) if _is_whole(setting) else float(text)
    except ValueError as exc:
        raise ConfigurationError(
            f"{_variable(setting)} must be {_kind(setting)}{_or_auto(setting)}, got {text!r}."
        ) from exc
