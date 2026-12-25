"""Cron rules evaluated in a named time zone.

A rule has five fields: minute, hour, day of month, month and day of week. A field is ``*``, a
number, a range ``1-5``, a step ``*/15`` or ``10-40/10``, or a list of those. Months and weekdays
may be named ``JAN`` or ``MON``, and Sunday is 0 or 7. When both day fields are restricted, a day
matches if either does.

When clocks change, a rule with a fixed hour still runs once for each of its times: a time that
is skipped runs at the moment the clocks jump, and a time that comes twice runs the first time. A
rule whose hour is ``*`` or ``*/1`` follows elapsed time instead: skipped times do not run and
repeated ones run twice.
"""

from calendar import monthrange
from collections.abc import Iterator
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, time, timedelta, tzinfo
from itertools import islice
from typing import Final, Self
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from fairlane.errors import ConfigurationError

_MONTHS: Final = (
    "JAN",
    "FEB",
    "MAR",
    "APR",
    "MAY",
    "JUN",
    "JUL",
    "AUG",
    "SEP",
    "OCT",
    "NOV",
    "DEC",
)
_WEEKDAYS: Final = ("SUN", "MON", "TUE", "WED", "THU", "FRI", "SAT")
_SUNDAY: Final = 7
_SEARCH_DAYS: Final = 366 * 41
"""Long enough to meet 29 February on one weekday across a century that is not a leap year."""
_LARGEST_SHIFT: Final = timedelta(hours=3)
"""More than clocks go back at once, so no repeated time is overlooked."""
_DAY: Final = timedelta(days=1)


@dataclass(frozen=True, slots=True)
class Recurrence:
    """A cron rule and the time zone its times are in."""

    rule: str
    """Five cron fields: minute, hour, day of the month, month and day of the week."""
    zone: str
    """The name of the time zone, for example ``Europe/London``."""
    _minutes: tuple[int, ...] = field(repr=False, compare=False)
    _hours: tuple[int, ...] = field(repr=False, compare=False)
    _days: frozenset[int] = field(repr=False, compare=False)
    _months: frozenset[int] = field(repr=False, compare=False)
    _weekdays: frozenset[int] = field(repr=False, compare=False)
    _either_day: bool = field(repr=False, compare=False)
    _every_hour: bool = field(repr=False, compare=False)

    @classmethod
    def parse(cls, rule: str, zone: str) -> Self:
        """Check a rule and its zone, including that the rule can ever match."""
        fields = rule.split()
        if len(fields) != len(("minute", "hour", "day", "month", "weekday")):
            raise ConfigurationError(
                f"{rule!r} needs five fields: minute, hour, day of month, month, day of week."
            )
        minute, hour, day, month, weekday = fields
        try:
            _zone(zone)
        except (ZoneInfoNotFoundError, ValueError, OSError) as exc:
            raise ConfigurationError(
                f"Unknown time zone {zone!r}. Use a name such as Europe/London. If the name is "
                "right, the system has no time zone data: install the tzdata package."
            ) from exc
        recurrence = cls(
            rule=" ".join(fields),
            zone=zone,
            _minutes=tuple(sorted(_MINUTE.members(minute))),
            _hours=tuple(sorted(_HOUR.members(hour))),
            _days=_DAY_OF_MONTH.members(day),
            _months=_MONTH.members(month),
            _weekdays=frozenset(number % _SUNDAY for number in _DAY_OF_WEEK.members(weekday)),
            _either_day=not day.startswith("*") and not weekday.startswith("*"),
            _every_hour=hour in ("*", "*/1"),
        )
        if not recurrence._can_match():
            raise ConfigurationError(f"{rule!r} names a day that no month has.")
        return recurrence

    def same_times(self, other: Self) -> bool:
        """Tell whether both run at the same times, however their rules are written."""
        return self._times == other._times

    @property
    def _times(self) -> tuple[object, ...]:
        days = (self._days, self._months, self._weekdays, self._either_day)
        return (self.zone, self._minutes, self._hours, self._every_hour, *days)

    def after(self, instant: datetime) -> Iterator[datetime]:
        """Yield every run later than ``instant``, in order and in UTC."""
        zone = _zone(self.zone)
        earliest = instant.astimezone(zone).replace(tzinfo=None) - _LARGEST_SHIFT
        day, last, searched = earliest.date(), instant, 0
        while searched < _SEARCH_DAYS:
            searched += 1
            for run in self._runs_on(day, zone, earliest):
                if run > last:
                    last, searched = run, 0
                    yield run
            day += _DAY

    def before(self, instant: datetime) -> Iterator[datetime]:
        """Yield every run at or before ``instant``, latest first and in UTC."""
        zone = _zone(self.zone)
        day, searched = instant.astimezone(zone).date() + _DAY, 0
        last = instant + timedelta(microseconds=1)
        while searched < _SEARCH_DAYS:
            searched += 1
            for run in reversed(self._runs_on(day, zone)):
                if run < last:
                    last, searched = run, 0
                    yield run
            day -= _DAY

    def _can_match(self) -> bool:
        if self._either_day:
            return True
        leap_year = 2028
        return any(min(self._days) <= monthrange(leap_year, month)[1] for month in self._months)

    def _matches(self, day: date) -> bool:
        if day.month not in self._months:
            return False
        by_date = day.day in self._days
        by_weekday = day.isoweekday() % _SUNDAY in self._weekdays
        return by_date or by_weekday if self._either_day else by_date and by_weekday

    def _runs_on(self, day: date, zone: tzinfo, earliest: datetime | None = None) -> list[datetime]:
        """Return the instants of one local day's runs, skipping times before ``earliest``."""
        if not self._matches(day):
            return []
        runs: set[datetime] = set()
        for hour in self._hours:
            for minute in self._minutes:
                local = datetime.combine(day, time(hour, minute))
                if earliest is None or local >= earliest:
                    runs.update(self._instants(local, zone))
        return sorted(runs)

    def _instants(self, local: datetime, zone: tzinfo) -> tuple[datetime, ...]:
        first = local.replace(tzinfo=zone).astimezone(UTC)
        second = local.replace(tzinfo=zone, fold=1).astimezone(UTC)
        if first == second:
            return (first,)
        if first < second:  # The clocks go back and this time comes twice.
            return (first, second) if self._every_hour else (first,)
        # The clocks jump over this time.
        return () if self._every_hour else (_clock_change(second, first, zone),)


def preview(recurrence: Recurrence, after: datetime, count: int) -> list[datetime]:
    """Return the next ``count`` runs, computed exactly as the runtime does."""
    return list(islice(recurrence.after(after), count))


def _zone(name: str) -> tzinfo:
    """Look up a zone. UTC works without time zone data, which small containers often lack."""
    return UTC if name == "UTC" else ZoneInfo(name)


def _clock_change(low: datetime, high: datetime, zone: tzinfo) -> datetime:
    """Find the instant between two others at which the zone's offset changes."""
    before = low.astimezone(zone).utcoffset()
    while high - low > timedelta(seconds=1):
        middle = low + (high - low) // 2
        if middle.astimezone(zone).utcoffset() == before:
            low = middle
        else:
            high = middle
    return high.replace(microsecond=0)


@dataclass(frozen=True, slots=True)
class _Field:
    """The numbers one field may hold and the names that stand for them."""

    name: str
    low: int
    high: int
    names: tuple[str, ...] = ()
    """Names in order, starting at ``low``."""

    def members(self, text: str) -> frozenset[int]:
        """Expand a field into the numbers it allows."""
        return frozenset(number for item in text.split(",") for number in self._item(item))

    def _item(self, item: str) -> range:
        """Expand one entry of a list: a star, a number or a range, with an optional step."""
        span, slash, step = item.partition("/")
        if slash and (not _is_number(step) or int(step) == 0):
            raise ConfigurationError(
                f"The {self.name} step {step!r} is not a whole number above zero."
            )
        first, last = self._span(span)
        if slash and "-" not in span:
            last = self.high  # "5/15" starts at 5 and goes on to the end.
        if first > last:
            raise ConfigurationError(f"The {self.name} range {span!r} runs backwards.")
        return range(first, last + 1, int(step) if slash else 1)

    def _span(self, span: str) -> tuple[int, int]:
        if span == "*":
            return self.low, self.high
        start, dash, end = span.partition("-")
        first = self._number(start)
        return first, self._number(end) if dash else first

    def _number(self, text: str) -> int:
        if text.upper() in self.names:
            return self.low + self.names.index(text.upper())
        if not _is_number(text) or not self.low <= int(text) <= self.high:
            named = f" or a name such as {self.names[1]}" if self.names else ""
            raise ConfigurationError(
                f"The {self.name} {text!r} is not a number from {self.low} to {self.high}{named}."
            )
        return int(text)


def _is_number(text: str) -> bool:
    return text.isascii() and text.isdigit()


_MINUTE: Final = _Field("minute", 0, 59)
_HOUR: Final = _Field("hour", 0, 23)
_DAY_OF_MONTH: Final = _Field("day of month", 1, 31)
_MONTH: Final = _Field("month", 1, 12, _MONTHS)
_DAY_OF_WEEK: Final = _Field("day of week", 0, _SUNDAY, _WEEKDAYS)
