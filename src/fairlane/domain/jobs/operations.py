"""Named database operations that handlers may call.

An operation receives a connection for the length of one short transaction and returns plain
data. A handler never holds the connection itself, so waiting on the network cannot keep one.
"""

from collections.abc import Awaitable, Callable
from dataclasses import dataclass, fields, is_dataclass
from datetime import date, datetime, time, timedelta
from decimal import Decimal
from enum import Enum, StrEnum
from types import NoneType
from typing import Any, Concatenate, Final
from uuid import UUID

from fairlane.errors import ConfigurationError, OperationResultError


class Access(StrEnum):
    READ = "read"
    WRITE = "write"


type OperationFunction[**P, ResultT] = (
    Callable[Concatenate[Any, P], Awaitable[ResultT]] | Callable[Concatenate[Any, P], ResultT]
)


@dataclass(frozen=True, slots=True, kw_only=True)
class Operation[**P, ResultT]:
    """A registered function that reads or writes through a borrowed connection."""

    name: str
    access: Access
    function: OperationFunction[P, ResultT]


_PLAIN: Final = (
    NoneType,
    bool,
    int,
    float,
    str,
    bytes,
    datetime,
    date,
    time,
    timedelta,
    Decimal,
    UUID,
    Enum,
)


def require_registered(operation: object) -> None:
    """Refuse a plain function, whose decorator was forgotten."""
    if not isinstance(operation, Operation):
        name = getattr(operation, "__name__", repr(operation))
        raise ConfigurationError(
            f"{name} is not a registered operation. Put @jobs.reads(...) or @jobs.writes(...) "
            "above the function."
        )


def require_plain(name: str, value: object) -> None:
    """Refuse results that still depend on the connection, such as cursors and lazy rows."""
    members: tuple[object, ...]
    if isinstance(value, _PLAIN):
        return
    if is_dataclass(value) and not isinstance(value, type):
        members = tuple(getattr(value, field.name) for field in fields(value))
    elif isinstance(value, dict):
        members = (*value.keys(), *value.values())
    elif isinstance(value, (list, tuple, set, frozenset)):
        members = tuple(value)
    else:
        raise OperationResultError(name, type(value).__qualname__)
    for member in members:
        require_plain(name, member)
