"""JSON encoding for dataclass payloads and results.

A codec is compiled from type hints when a job is registered, so an unsupported type fails at
start-up. Decoding builds only the registered types. It never imports or calls anything named in
the data. Error messages give the path of a bad field and leave its value out.
"""

import json
import math
from collections.abc import Callable, Mapping, Sequence
from dataclasses import MISSING, dataclass, fields, is_dataclass
from datetime import date, datetime
from decimal import Decimal, InvalidOperation
from enum import Enum, Flag
from inspect import Parameter, getattr_static, signature
from types import NoneType, UnionType
from typing import Any, Literal, Union, get_args, get_origin, get_type_hints
from uuid import UUID

from fairlane.errors import ConfigurationError, InvalidPayloadError, PayloadTooLargeError

type JsonValue = bool | int | float | str | list[JsonValue] | dict[str, JsonValue] | None
type JsonInput = bool | int | float | str | Sequence[JsonInput] | Mapping[str, JsonInput] | None


@dataclass(frozen=True, slots=True)
class _Shape:
    """How one type turns into JSON values and back."""

    encode: Callable[[Any, str], JsonValue]
    decode: Callable[[Any, str], Any]


class Codec[T]:
    """Converts values of one type to canonical JSON text and back."""

    def __init__(self, value_type: type[T] | None) -> None:
        self._shape = _compile(value_type, ())

    def encode(self, value: T, *, max_bytes: int) -> str:
        """Return canonical JSON: equal values always give identical text."""
        encoded = self._shape.encode(value, "value")
        try:
            text = json.dumps(
                encoded,
                sort_keys=True,
                separators=(",", ":"),
                ensure_ascii=False,
                allow_nan=False,
            )
        except ValueError as exc:  # Python limits the digits of a number that becomes text.
            raise InvalidPayloadError(f"value cannot be written as JSON: {exc}") from exc
        try:
            size = len(text.encode())
        except UnicodeEncodeError as exc:
            raise InvalidPayloadError("value contains text that is not valid Unicode.") from exc
        if size > max_bytes:
            raise PayloadTooLargeError(size, max_bytes)
        return text

    def decode(self, text: str) -> T:
        try:
            data = json.loads(text)
        except (ValueError, RecursionError) as exc:
            raise InvalidPayloadError("value is not valid JSON.") from exc
        return self.from_json_value(data)

    def from_json_value(self, data: object) -> T:
        """Build the value from JSON that was read already."""
        decoded: T = self._shape.decode(data, "value")
        return decoded


def type_hints(owner: Any) -> dict[str, Any]:
    """Read the type hints of a function or class, which must have a meaning when it runs."""
    try:
        return get_type_hints(owner)
    except NameError as exc:
        raise ConfigurationError(
            f"{owner.__module__}.{owner.__qualname__} has a type hint with {exc.name!r}, which is "
            "not defined when the program runs. Import it outside of any 'if TYPE_CHECKING:'."
        ) from exc


def _compile(hint: Any, parents: tuple[type, ...]) -> _Shape:
    """Build the shape of a type hint, or reject a type that JSON cannot carry exactly."""
    if hint in _SCALARS:
        return _SCALARS[hint]
    shape = _generic(get_origin(hint), get_args(hint), parents)
    if shape is None and isinstance(hint, type) and issubclass(hint, Enum):
        shape = _enumeration(hint)
    elif shape is None and isinstance(hint, type) and is_dataclass(hint):
        shape = _record(hint, parents)
    if shape is not None:
        return shape
    raise ConfigurationError(
        f"{hint!r} cannot be stored. Use text, numbers, booleans, dates, UUIDs, decimals, enums, "
        "lists of one type, tuples such as tuple[int, ...], dictionaries such as dict[str, int], "
        "one of these or None, or a dataclass with such fields."
    )


def _generic(origin: Any, arguments: tuple[Any, ...], parents: tuple[type, ...]) -> _Shape | None:
    match origin, arguments:
        case (_, _) if origin in (Union, UnionType):
            return _optional(arguments, parents)
        case (_, _) if origin is Literal:
            return _literal(arguments)
        case (_, (item,)) if origin is list:
            return _sequence(list, _compile(item, parents))
        case (_, (item, end)) if origin is tuple and end is Ellipsis:
            return _sequence(tuple, _compile(item, parents))
        case (_, (key, item)) if origin is dict and key is str:
            return _mapping(_compile(item, parents))
    return None


def _wrong(path: str, expected: str) -> InvalidPayloadError:
    return InvalidPayloadError(f"{path} must be {expected}.")


def _wrong_type(path: str, expected: str, value: object) -> InvalidPayloadError:
    """Name the type too, because a subclass of the right one is refused as well."""
    return InvalidPayloadError(f"{path} must be {expected}, not {type(value).__name__}.")


def _exact(kind: type, expected: str) -> _Shape:
    def check(value: Any, path: str) -> Any:
        if type(value) is not kind:
            raise _wrong_type(path, expected, value)
        return value

    return _Shape(check, check)


def _finite(value: Any, path: str) -> float:
    if type(value) not in (int, float) or not math.isfinite(value):
        raise _wrong(path, "a finite number")
    return float(value)


def _is_uuid(value: object) -> bool:
    """Database drivers return ids as their own subclass of UUID, as asyncpg does."""
    return isinstance(value, UUID)


def _parsed(
    kind: type,
    write: Callable[[Any, str], str],
    read: Callable[[str], Any],
    name: str,
    *,
    accepts: Callable[[object], bool] | None = None,
) -> _Shape:
    def encode(value: Any, path: str) -> str:
        if not (accepts(value) if accepts else type(value) is kind):
            raise _wrong_type(path, name, value)
        return write(value, path)

    def decode(value: Any, path: str) -> Any:
        if type(value) is not str:
            raise _wrong(path, name)
        try:
            return read(value)
        except (ValueError, InvalidOperation) as exc:
            raise _wrong(path, name) from exc

    return _Shape(encode, decode)


def _plain(value: object, _path: str) -> str:
    return str(value)


def _write_instant(value: datetime, path: str) -> str:
    if value.utcoffset() is None:
        raise _wrong(path, "a time with a time zone")
    return value.isoformat()


def _instant() -> _Shape:
    def encode(value: Any, path: str) -> str:
        if type(value) is not datetime:
            raise _wrong_type(path, "a time", value)
        return _write_instant(value, path)

    def decode(value: Any, path: str) -> datetime:
        if type(value) is not str:
            raise _wrong(path, "a time")
        try:
            parsed = datetime.fromisoformat(value)
        except ValueError as exc:
            raise _wrong(path, "a time") from exc
        if parsed.utcoffset() is None:
            raise _wrong(path, "a time with a time zone")
        return parsed

    return _Shape(encode, decode)


_SCALARS: dict[Any, _Shape] = {
    None: _exact(NoneType, "null"),
    NoneType: _exact(NoneType, "null"),
    str: _exact(str, "text"),
    int: _exact(int, "a whole number"),
    bool: _exact(bool, "true or false"),
    float: _Shape(_finite, _finite),
    datetime: _instant(),
    date: _parsed(date, _plain, date.fromisoformat, "a date"),
    UUID: _parsed(UUID, lambda value, _: UUID.__str__(value), UUID, "a UUID", accepts=_is_uuid),
    Decimal: _parsed(Decimal, _plain, Decimal, "a decimal number"),
}


def _optional(arguments: tuple[Any, ...], parents: tuple[type, ...]) -> _Shape:
    present = [argument for argument in arguments if argument is not NoneType]
    if len(present) != 1 or NoneType not in arguments:
        raise ConfigurationError(
            "A value may be of one type, or of one type or None. Other unions are ambiguous."
        )
    inner = _compile(present[0], parents)
    return _Shape(
        lambda value, path: None if value is None else inner.encode(value, path),
        lambda value, path: None if value is None else inner.decode(value, path),
    )


def _literal(choices: tuple[Any, ...]) -> _Shape:
    plain = [choice.value if isinstance(choice, Enum) else choice for choice in choices]
    if any(type(value) not in (str, int, bool, NoneType) for value in plain):
        raise ConfigurationError(f"One of the allowed values {choices!r} cannot be stored.")

    def convert(given: Sequence[Any], wanted: Sequence[Any]) -> Callable[[Any, str], Any]:
        def run(value: Any, path: str) -> Any:
            for one, other in zip(given, wanted, strict=True):
                if type(value) is type(one) and value == one:
                    return other
            raise _wrong(path, "one of the allowed values")

        return run

    return _Shape(convert(choices, plain), convert(plain, choices))


def _sequence(kind: type[list[Any]] | type[tuple[Any, ...]], item: _Shape) -> _Shape:
    def encode(value: Any, path: str) -> JsonValue:
        if type(value) is not kind:
            raise _wrong_type(path, f"a {kind.__name__}", value)
        return [item.encode(entry, f"{path}[{index}]") for index, entry in enumerate(value)]

    def decode(value: Any, path: str) -> Any:
        if type(value) is not list:
            raise _wrong(path, "a list")
        return kind(item.decode(entry, f"{path}[{index}]") for index, entry in enumerate(value))

    return _Shape(encode, decode)


def _mapping(item: _Shape) -> _Shape:
    def convert(step: Callable[[Any, str], Any]) -> Callable[[Any, str], Any]:
        def run(value: Any, path: str) -> Any:
            if type(value) is not dict or any(type(key) is not str for key in value):
                raise _wrong(path, "a dictionary with text keys")
            return {key: step(entry, f"{path}[...]") for key, entry in value.items()}

        return run

    return _Shape(convert(item.encode), convert(item.decode))


def _enumeration(kind: type[Enum]) -> _Shape:
    if any(type(member.value) not in (str, int) for member in kind.__members__.values()):
        raise ConfigurationError(f"{kind.__name__} needs text or whole number values.")

    def encode(value: Any, path: str) -> JsonValue:
        if type(value) is not kind:
            raise _wrong_type(path, f"a {kind.__name__}", value)
        raw: JsonValue = value.value
        return raw

    def decode(value: Any, path: str) -> Enum:
        if issubclass(kind, Flag) and type(value) is int:
            try:
                return kind(value)  # Combined flags are no member of their own.
            except ValueError as exc:
                raise _wrong(path, f"a {kind.__name__}") from exc
        for member in kind.__members__.values():
            if type(member.value) is type(value) and member.value == value:
                return member
        raise _wrong(path, f"a {kind.__name__}")

    return _Shape(encode, decode)


def _shapes_of(kind: type, names: Sequence[str], parents: tuple[type, ...]) -> dict[str, _Shape]:
    """Compile the fields of a dataclass, which have to be enough to create it again."""
    hints = type_hints(kind)
    shapes: dict[str, _Shape] = {}
    for name in names:
        try:
            shapes[name] = _compile(hints[name], parents)
        except ConfigurationError as exc:
            raise ConfigurationError(f"{kind.__name__}.{name}: {exc}") from exc
    for name in _needed_to_create(kind):
        if name not in shapes:
            raise ConfigurationError(
                f"{kind.__name__} needs {name!r} to be created, which is no field of it. "
                "Only the fields are stored, so a worker could not create it again."
            )
    return shapes


def _needed_to_create(kind: type) -> list[str]:
    """Name what the constructor cannot do without.

    It is asked itself. A validation library may advertise other names for the class, and a
    decorator may fill in what the constructor below it needs.
    """
    constructor = signature(getattr_static(kind, "__init__"), follow_wrapped=False)
    _, *parameters = constructor.parameters.values()
    several = (Parameter.VAR_POSITIONAL, Parameter.VAR_KEYWORD)
    return [
        each.name
        for each in parameters
        if each.default is Parameter.empty and each.kind not in several
    ]


def _record(kind: type, parents: tuple[type, ...]) -> _Shape:
    if kind in parents:
        raise ConfigurationError(f"{kind.__name__} contains itself, so its size has no bound.")
    members = [field for field in fields(kind) if field.init]
    shapes = _shapes_of(kind, [field.name for field in members], (*parents, kind))
    required = {
        field.name
        for field in members
        if field.default is MISSING and field.default_factory is MISSING
    }

    def encode(value: Any, path: str) -> JsonValue:
        if type(value) is not kind:
            raise _wrong_type(path, f"a {kind.__name__}", value)
        return {
            name: shape.encode(getattr(value, name), f"{path}.{name}")
            for name, shape in shapes.items()
        }

    def decode(value: Any, path: str) -> Any:
        if type(value) is not dict:
            raise _wrong(path, f"a {kind.__name__}")
        if missing := sorted(required - value.keys()):
            raise InvalidPayloadError(f"{path} is missing {', '.join(missing)}.")
        if value.keys() - shapes.keys():
            raise InvalidPayloadError(f"{path} has fields that {kind.__name__} does not define.")
        arguments = {
            name: shapes[name].decode(entry, f"{path}.{name}") for name, entry in value.items()
        }
        try:
            return kind(**arguments)
        except (TypeError, ValueError) as exc:
            raise InvalidPayloadError(f"{path} was rejected by {kind.__name__}.") from exc

    return _Shape(encode, decode)
