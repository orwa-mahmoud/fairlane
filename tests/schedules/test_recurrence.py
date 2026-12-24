"""When recurring work runs, including across clock changes."""

import sys
import zoneinfo
from collections.abc import Iterator
from datetime import UTC, datetime
from itertools import islice
from zoneinfo import ZoneInfo

import pytest

from fairlane.domain.schedules.recurrence import Recurrence, preview
from fairlane.errors import ConfigurationError

LONDON = ZoneInfo("Europe/London")


def runs(rule: str, start: str, count: int, zone: str = "Europe/London") -> list[str]:
    """Preview a rule from a local start time, as local times with their offset."""
    place = ZoneInfo(zone)
    after = datetime.fromisoformat(start).replace(tzinfo=place)
    found = preview(Recurrence.parse(rule, zone), after, count)
    return [run.astimezone(place).strftime("%m-%d %H:%M%z") for run in found]


@pytest.mark.parametrize(
    ("rule", "expected"),
    [
        ("*/20 9-10 * * *", ["01-01 09:00+0000", "01-01 09:20+0000", "01-01 09:40+0000"]),
        ("30 8 * * MON-FRI", ["01-01 08:30+0000", "01-02 08:30+0000", "01-05 08:30+0000"]),
        ("0 0 1 JAN,JUL *", ["07-01 00:00+0100", "01-01 00:00+0000", "07-01 00:00+0100"]),
        ("0 12 13 * 5", ["01-02 12:00+0000", "01-09 12:00+0000", "01-13 12:00+0000"]),
        ("5/25 9 * * *", ["01-01 09:05+0000", "01-01 09:30+0000", "01-01 09:55+0000"]),
        ("5-5/2 9 * * *", ["01-01 09:05+0000", "01-02 09:05+0000", "01-03 09:05+0000"]),
        ("0 6 * * 7", ["01-04 06:00+0000", "01-11 06:00+0000", "01-18 06:00+0000"]),
    ],
)
def test_rules_match_the_expected_times(rule: str, expected: list[str]) -> None:
    assert runs(rule, "2026-01-01T00:00", 3) == expected


def test_leap_day_is_found_across_a_century_without_one() -> None:
    after = datetime(2096, 3, 1, tzinfo=UTC)
    (run,) = preview(Recurrence.parse("0 0 29 2 *", "UTC"), after, 1)
    assert run == datetime(2104, 2, 29, tzinfo=UTC)


def test_leap_day_on_one_weekday_is_found_forty_years_later() -> None:
    """Without a next run, the schedule could not be stored."""
    sundays = Recurrence.parse("0 0 29 2 */7", "UTC")
    last, following = datetime(2088, 2, 29, tzinfo=UTC), datetime(2128, 2, 29, tzinfo=UTC)
    assert next(sundays.after(last)) == following
    assert list(islice(sundays.before(following), 2)) == [following, last]


@pytest.fixture
def no_time_zone_data(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    for name in [name for name in sys.modules if name.partition(".")[0] == "tzdata"]:
        monkeypatch.delitem(sys.modules, name)
    monkeypatch.setitem(sys.modules, "tzdata", None)
    zoneinfo.reset_tzpath(to=())
    ZoneInfo.clear_cache()
    yield
    zoneinfo.reset_tzpath()


@pytest.mark.usefixtures("no_time_zone_data")
def test_utc_rule_runs_on_a_system_without_time_zone_data() -> None:
    with pytest.raises(ConfigurationError):
        Recurrence.parse("0 6 * * *", "Europe/London")
    after = datetime(2026, 1, 1, 12, tzinfo=UTC)
    (run,) = preview(Recurrence.parse("0 6 * * *", "UTC"), after, 1)
    assert run == datetime(2026, 1, 2, 6, tzinfo=UTC)


def test_fixed_time_that_the_clocks_skip_runs_at_the_change() -> None:
    assert runs("30 1 * * *", "2026-03-28T12:00", 2) == ["03-29 02:00+0100", "03-30 01:30+0100"]


def test_fixed_time_that_comes_twice_runs_once() -> None:
    assert runs("30 1 * * *", "2026-10-24T12:00", 2) == ["10-25 01:30+0100", "10-26 01:30+0000"]


@pytest.mark.parametrize("every_hour", ["*", "*/1"])
def test_hourly_rule_follows_elapsed_time(every_hour: str) -> None:
    assert runs(f"30 {every_hour} * * *", "2026-03-29T00:00", 2) == [
        "03-29 00:30+0000",
        "03-29 02:30+0100",
    ]
    assert runs(f"30 {every_hour} * * *", "2026-10-25T00:45", 3) == [
        "10-25 01:30+0100",
        "10-25 01:30+0000",
        "10-25 02:30+0000",
    ]


def test_change_at_midnight_neither_loses_nor_repeats_a_day() -> None:
    assert runs("0 0 * * *", "2026-04-23T12:00", 3, "Africa/Cairo") == [
        "04-24 01:00+0300",
        "04-25 00:00+0300",
        "04-26 00:00+0300",
    ]


@pytest.mark.parametrize("rule", ["*/7 * * * *", "30 1 * * *", "0 */5 * * *", "15 2 * * SUN"])
def test_looking_back_finds_the_same_runs(rule: str) -> None:
    recurrence = Recurrence.parse(rule, "Europe/London")
    start = datetime(2026, 10, 20, tzinfo=LONDON).astimezone(UTC)
    forward = list(islice(recurrence.after(start), 40))
    assert forward == sorted(set(forward))
    assert list(islice(recurrence.before(forward[-1]), 40)) == forward[::-1]


@pytest.mark.parametrize(
    "rule",
    [
        "* * * *",
        "60 * * * *",
        "* * 31 2 *",
        "*/0 * * * *",
        "5-1 * * * *",
        "a * * * *",
        "-1 * * * *",
    ],
)
def test_impossible_rule_is_refused(rule: str) -> None:
    with pytest.raises(ConfigurationError):
        Recurrence.parse(rule, "UTC")


@pytest.mark.parametrize("zone", ["Mars/Olympus", "../etc/passwd", ""])
def test_unknown_zone_is_refused(zone: str) -> None:
    with pytest.raises(ConfigurationError, match="time zone"):
        Recurrence.parse("0 0 * * *", zone)
