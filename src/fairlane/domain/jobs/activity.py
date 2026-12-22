"""How many jobs ended in the last hour."""

from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Final

PERIOD: Final = timedelta(minutes=2)
PERIODS: Final = 30
"""Together they cover an hour."""


@dataclass(frozen=True, slots=True, kw_only=True)
class Activity:
    """The jobs that ended in one period of ``PERIOD``."""

    starts_at: datetime
    succeeded: int
    failed: int
