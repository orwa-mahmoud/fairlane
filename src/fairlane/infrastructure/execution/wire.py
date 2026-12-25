"""Plain values as bounded JSON, so nothing received from a child process can run code."""

import base64
import json
from collections.abc import Callable
from datetime import date, datetime, time, timedelta
from decimal import Decimal
from typing import Any, Final
from uuid import UUID

from fairlane.errors import OperationResultError, PayloadTooLargeError

_TAG: Final = "$"
_SCALARS: Final[dict[type, tuple[Callable[[Any], object], Callable[[Any], object]]]] = {
    datetime: (datetime.isoformat, datetime.fromisoformat),
    date: (date.isoformat, date.fromisoformat),
    time: (time.isoformat, time.fromisoformat),
    timedelta: (
        lambda value: [value.days, value.seconds, value.microseconds],
        lambda parts: timedelta(*parts),
    ),
    Decimal: (str, Decimal),
    UUID: (UUID.__str__, UUID),
    bytes: (lambda value: base64.b64encode(value).decode(), base64.b64decode),
}
_SCALARS_BY_NAME: Final = {kind.__name__: read for kind, (_, read) in _SCALARS.items()}
_COLLECTIONS: Final[dict[str, type]] = {
    kind.__name__: kind for kind in (tuple, set, frozenset, dict)
}


def dumps(value: object, *, max_bytes: int) -> bytes:
    text = json.dumps(_encode(value), separators=(",", ":"), ensure_ascii=False)
    data = text.encode(errors="surrogatepass")  # As json.loads reads it.
    if len(data) > max_bytes:
        raise PayloadTooLargeError(len(data), max_bytes)
    return data


def loads(data: bytes) -> Any:
    return _decode(json.loads(data))


def _encode(value: object) -> object:
    # Database drivers return ids as their own subclass of UUID, as asyncpg does.
    kind = UUID if isinstance(value, UUID) else type(value)
    if value is None or kind in (bool, int, float, str):
        return value
    if isinstance(value, list):
        return [_encode(member) for member in value]
    if kind in _SCALARS:
        return {_TAG: kind.__name__, "value": _SCALARS[kind][0](value)}
    if isinstance(value, dict):
        return {_TAG: "dict", "value": [_encode(list(pair)) for pair in value.items()]}
    if isinstance(value, (tuple, set, frozenset)) and kind.__name__ in _COLLECTIONS:
        return {_TAG: kind.__name__, "value": [_encode(member) for member in value]}
    raise OperationResultError(
        "between a compute job and its worker",
        kind.__qualname__,
        explanation=(
            f"{kind.__qualname__!r} cannot pass between a compute job and its worker. Its "
            "operations take and return plain values, lists, tuples, sets and dictionaries. "
            "Pass the fields of a dataclass and the value of an enum."
        ),
    )


def _decode(value: Any) -> Any:
    if isinstance(value, list):
        return [_decode(member) for member in value]
    if not isinstance(value, dict):
        return value
    name, content = value[_TAG], value["value"]
    if name in _SCALARS_BY_NAME:
        return _SCALARS_BY_NAME[name](content)
    return _COLLECTIONS[name](_decode(member) for member in content)
