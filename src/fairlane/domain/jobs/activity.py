"""How many jobs ended in the last hour."""

from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Final

PERIOD: Final = timedelta(minutes=2)
PERIODS: Final = 30
"""Together they cover an hour."""


@dataclass(frozen=True, slots=True, kw_only=True)
class Activity:
    """How many jobs ended in two minutes of the last hour."""

    starts_at: datetime
    """When the two minutes began."""
    succeeded: int
    """Jobs that succeeded in them."""
    failed: int
    """Jobs that failed for good in them."""
