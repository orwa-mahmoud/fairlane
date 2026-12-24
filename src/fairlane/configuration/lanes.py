"""Reads how many jobs or how much CPU and memory a worker and its lanes get."""

import re
from collections.abc import Iterator
from typing import Final

from fairlane.domain.jobs.entities import Lane
from fairlane.domain.scheduling.capacity import Capacity, LaneRoom, Mode
from fairlane.domain.scheduling.resources import Resources
from fairlane.errors import ConfigurationError

DEFAULT_JOBS_AT_ONCE: Final = 50
"""How many jobs a worker runs at once when nothing is set."""

_PERCENT: Final = 100
_NAME: Final = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,63}")
_AMOUNT: Final = re.compile(r"(\d+)(%?)")

_LANE_FORM: Final = {
    Mode.FIFO: "two numbers of jobs, such as replies:10-60",
    Mode.WEIGHTED: "two percents of the worker, such as replies:20%-100%",
}
_COMPUTE_FORM: Final = {
    Mode.FIFO: "a number of jobs, such as 2",
    Mode.WEIGHTED: "a percent of the worker's CPU and memory, such as 50%",
}


def is_lane_name(name: str) -> bool:
    """Tell whether a lane can have this name."""
    return _NAME.fullmatch(name) is not None


def read_capacity(
    *,
    jobs_at_once: int | None,
    cpu_millicores: int | None,
    memory_mib: int | None,
    lanes: str,
    compute_max: int | str | None,
) -> Capacity:
    """Build a worker's capacity, or say which setting to change."""
    mode, total = _total(jobs_at_once, cpu_millicores, memory_mib)
    capacity = Capacity(
        mode=mode,
        total=total,
        lanes=_in_order(dict(_rooms(lanes, mode, total))),
        compute_most=None if compute_max is None else _compute(str(compute_max), mode, total),
    )
    kept = Resources()
    for room in capacity.lanes.values():
        kept += room.kept
    if not kept.fits(total):
        raise ConfigurationError(
            "lanes keeps more free than the worker has. Lower the first number of some lanes."
        )
    if not capacity.served:
        raise ConfigurationError(
            "lanes leaves no room for any lane. Give at least one of them some."
        )
    return capacity


def _total(
    jobs_at_once: int | None, cpu_millicores: int | None, memory_mib: int | None
) -> tuple[Mode, Resources]:
    if cpu_millicores is None and memory_mib is None:
        return Mode.FIFO, Resources(
            tasks=DEFAULT_JOBS_AT_ONCE if jobs_at_once is None else jobs_at_once
        )
    if jobs_at_once is not None:
        raise ConfigurationError(
            "Set jobs_at_once, or cpu_millicores and memory_mib, but not both. "
            "Remove jobs_at_once to run as many jobs as fit the CPU and memory."
        )
    if cpu_millicores is None or memory_mib is None:
        missing = "cpu_millicores" if cpu_millicores is None else "memory_mib"
        raise ConfigurationError(f"Set {missing} too. A worker needs both its CPU and its memory.")
    return Mode.WEIGHTED, Resources(cpu_millicores=cpu_millicores, memory_mib=memory_mib)


def _rooms(text: str, mode: Mode, total: Resources) -> Iterator[tuple[str, LaneRoom]]:
    """Read ``name`` or ``name:kept-most``, separated by commas."""
    seen = set()
    for part in filter(None, (entry.strip() for entry in text.split(","))):
        name, colon, numbers = part.partition(":")
        if not is_lane_name(name):
            raise ConfigurationError(
                f"lanes has {part!r}. A lane's name has up to 64 letters, digits, "
                "'-', '_' and '.', and starts with a letter or digit."
            )
        if name in seen:
            raise ConfigurationError(f"lanes names {name!r} twice.")
        seen.add(name)
        yield name, _room(part, numbers, mode, total) if colon else LaneRoom()


def _room(part: str, numbers: str, mode: Mode, total: Resources) -> LaneRoom:
    kept_text, _, most_text = numbers.partition("-")
    kept, most = _amount(kept_text, mode), _amount(most_text, mode)
    if kept is None or most is None:
        raise ConfigurationError(
            f"lanes has {part!r}. Write what is always kept free and the most it may use, as "
            f"{_LANE_FORM[mode]}, or the name alone."
        )
    if most < kept:
        raise ConfigurationError(f"lanes has {part!r}, which keeps more than its most.")
    return LaneRoom(kept=_share(kept, mode, total), most=_share(most, mode, total))


def _compute(text: str, mode: Mode, total: Resources) -> Resources:
    amount = _amount(text, mode)
    if amount is None:
        raise ConfigurationError(f"compute_max is {text!r}. Write {_COMPUTE_FORM[mode]}.")
    return _share(amount, mode, total)


def _amount(text: str, mode: Mode) -> int | None:
    """Read a number of jobs or a percent, whichever the mode uses, or None for anything else."""
    match = _AMOUNT.fullmatch(text.strip())
    if match is None or bool(match[2]) is not (mode is Mode.WEIGHTED):
        return None
    amount = int(match[1])
    return None if mode is Mode.WEIGHTED and amount > _PERCENT else amount


def _share(amount: int, mode: Mode, total: Resources) -> Resources:
    if mode is Mode.FIFO:
        return Resources(tasks=amount)
    return Resources(
        cpu_millicores=total.cpu_millicores * amount // _PERCENT,
        memory_mib=total.memory_mib * amount // _PERCENT,
    )


def _in_order(named: dict[str, LaneRoom]) -> dict[str, LaneRoom]:
    """Add the built-in lanes that were not named: interactive first, standard and heavy last."""
    first = {lane.value: LaneRoom() for lane in (Lane.INTERACTIVE,) if lane not in named}
    last = {lane.value: LaneRoom() for lane in (Lane.STANDARD, Lane.HEAVY) if lane not in named}
    return first | named | last
