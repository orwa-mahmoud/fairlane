"""Names and values shared by every adapter's schema."""

from datetime import UTC, datetime, timedelta
from typing import Final

SCHEMA_VERSION: Final = 1
"""The newest schema this release reads and writes."""

_EPOCH: Final = datetime(1970, 1, 1, tzinfo=UTC)
_MICROSECOND: Final = timedelta(microseconds=1)


def to_micros(instant: datetime) -> int:
    """Count microseconds since 1970 in UTC, which every database stores exactly."""
    return (instant - _EPOCH) // _MICROSECOND


def from_micros(value: int) -> datetime:
    return _EPOCH + timedelta(microseconds=value)
