"""Checks for numbers that come from settings."""

import math
from typing import Final

LARGEST_NUMBER: Final = 2**63 - 1
"""The largest whole number that every database can compare with."""


def is_positive(value: float) -> bool:
    """Tell whether a value is above zero and finite. NaN is not."""
    return math.isfinite(value) and value > 0


def is_zero_or_more(value: float) -> bool:
    """Tell whether a value is finite and not negative. NaN is not."""
    return math.isfinite(value) and value >= 0
