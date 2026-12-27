"""What a message carries besides its data, the same for every broker."""

import json
from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Any, Final, Self

from fairlane.domain.jobs.codec import JsonValue
from fairlane.domain.jobs.entities import MAX_KEY_LENGTH, validate_name, validate_tenant
from fairlane.errors import InvalidJobError

FORMAT: Final = 1
"""The version of the envelope itself. Its field ``fairlane`` holds it."""


def validate_source(source: object) -> None:
    """Accept a name that cannot run into the ids of another source."""
    validate_name("source", source)
    if "/" in str(source):
        raise InvalidJobError("source must not contain a slash.")


@dataclass(frozen=True, slots=True, kw_only=True)
class Envelope:
    """One event as it travels through a broker."""

    source: str
    """The application or service the event comes from, such as ``shop``. It has no slash."""
    id: str
    """Names the event within its source. A repeated message has the same one."""
    event: str
    """What happened, such as ``order.paid``."""
    schema: int = 1
    """The version of the shape of ``data``."""
    tenant: str | None = None
    """The company or workspace it is about, or None."""
    ordering_key: str | None = None
    """Events of one tenant with the same key belong in their order."""
    correlation_id: str | None = None
    """Ties the event to the request or trace it came from."""
    data: Mapping[str, JsonValue] = field(default_factory=dict, repr=False)
    """The content, which a route turns into the payload of a job."""

    def __post_init__(self) -> None:
        validate_source(self.source)
        validate_name("event", self.event)
        validate_name("id", self.id, limit=MAX_KEY_LENGTH - len(self.source) - 1)
        validate_tenant(self.tenant)
        for name in ("ordering_key", "correlation_id"):
            if (value := getattr(self, name)) is not None:
                validate_name(name, value, limit=MAX_KEY_LENGTH)
        if type(self.schema) is not int or self.schema < 1:
            raise InvalidJobError("schema must be a whole number of at least 1.")
        if not isinstance(self.data, dict):
            raise InvalidJobError("data must be a JSON object.")

    @property
    def key(self) -> str:
        """Names the event among those of all sources. It becomes the job's idempotency key."""
        return f"{self.source}/{self.id}"

    def to_json(self) -> bytes:
        """Write the envelope as other programs read it. Fields without a value are left out."""
        fields = {name: getattr(self, name) for name in _FIELDS}
        given = {name: value for name, value in fields.items() if value is not None}
        text = json.dumps(
            {"fairlane": FORMAT, **given},
            ensure_ascii=False,
            allow_nan=False,
            separators=(",", ":"),
        )
        return text.encode()

    @classmethod
    def from_json(cls, body: bytes) -> Self:
        """Read an envelope, and say what is wrong with one that cannot be read.

        Fields it does not know are passed over, so that a sender may add some.
        """
        try:
            found: Any = json.loads(body)
        except (ValueError, RecursionError) as exc:
            raise InvalidJobError("The message is not valid JSON.") from exc
        if not isinstance(found, dict) or "fairlane" not in found:
            raise InvalidJobError("The message is not an envelope of Fairlane.")
        if type(found["fairlane"]) is not int or found["fairlane"] != FORMAT:
            raise InvalidJobError(
                f"The envelope has another format than {FORMAT}, the one this release reads."
            )
        if missing := [name for name in ("source", "id", "event") if name not in found]:
            raise InvalidJobError(f"The envelope is missing {', '.join(missing)}.")
        return cls(**{name: found[name] for name in _FIELDS if name in found})


_FIELDS: Final = (
    "source",
    "id",
    "event",
    "schema",
    "tenant",
    "ordering_key",
    "correlation_id",
    "data",
)
