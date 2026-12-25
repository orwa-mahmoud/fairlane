"""Turns documents into JSON and short text."""

import json
from collections.abc import Sequence
from typing import Final

from fairlane.domain.scheduling.capacity import Capacity, LaneRoom, Mode
from fairlane.domain.scheduling.resources import Dimension, Resources
from fairlane.domain.workers import WorkerReport
from fairlane.sdk.documents import Document

_UNITS: Final = {
    Dimension.TASKS: "jobs",
    Dimension.CPU: "millicores",
    Dimension.MEMORY: "MiB",
}


def as_json(value: object) -> str:
    return json.dumps(value, indent=2, ensure_ascii=False)


def writable(text: str, encoding: str | None) -> str:
    """Write what an encoding lacks, such as an emoji on Windows, the way JSON escapes it."""
    if encoding is None:  # A stream in memory takes every character.
        return text
    try:
        text.encode(encoding)
    except UnicodeEncodeError:
        return "".join(
            character if character.encode(encoding, "ignore") else json.dumps(character).strip('"')
            for character in text
        )
    return text


def details(document: Document) -> str:
    """One line per field that has a value."""
    shown = {name: value for name, value in document.items() if value not in (None, "", [])}
    width = max(map(len, shown), default=0)
    return "\n".join(f"{name:<{width}}  {_text(value)}" for name, value in shown.items())


def table(documents: Sequence[Document], columns: Sequence[str]) -> str:
    """Aligned columns under their names, or a plain sentence when there is nothing."""
    if not documents:
        return "Nothing found."
    rows = [list(columns), *([_cell(doc[name]) for name in columns] for doc in documents)]
    widths = [max(len(row[index]) for row in rows) for index in range(len(columns))]
    return "\n".join(
        "  ".join(cell.ljust(width) for cell, width in zip(row, widths, strict=True)).rstrip()
        for row in rows
    )


def load_text(report: WorkerReport) -> str:
    """Say how full a worker is, in what its mode counts, and whether its memory stops new jobs."""
    used, capacity = report.total_used, report.capacity
    parts = [
        f"{used.amount(d)} of {capacity.total.amount(d)} {_UNITS[d]}" for d in capacity.counted
    ]
    if (memory := report.memory) is not None and memory.paused:
        parts.append(f"paused: more than {memory.pause_above}% of the memory is in use")
        if memory.used_mib is None:
            parts[-1] = "paused: the memory in use cannot be read"
    return ", ".join(parts)


def room_text(capacity: Capacity) -> str:
    """Say what a worker may run at once."""
    amounts = " and ".join(f"{capacity.total.amount(d)} {_UNITS[d]}" for d in capacity.counted)
    return f"{amounts} at once" if capacity.mode is Mode.FIFO else amounts


def lanes_text(capacity: Capacity) -> str:
    """Name the lanes a worker serves, with their numbers as the ``lanes`` setting has them."""
    return ", ".join(_lane(lane, capacity.lanes[lane], capacity) for lane in capacity.served)


def _lane(name: str, room: LaneRoom, capacity: Capacity) -> str:
    if room == LaneRoom():
        return name
    most = capacity.total if room.most is None else room.most
    return f"{name}:{_share(room.kept, capacity)}-{_share(most, capacity)}"


def _share(amount: Resources, capacity: Capacity) -> str:
    if capacity.mode is Mode.FIFO:
        return str(amount.tasks)
    share = max(amount.amount(d) / max(1, capacity.total.amount(d)) for d in capacity.counted)
    return f"{share:.0%}"


def _cell(value: object) -> str:
    """Keep a value on the one line that its row has."""
    return " ".join(_text(value).splitlines())


def _text(value: object) -> str:
    if value is None:
        return "-"
    if isinstance(value, bool):
        return "yes" if value else "no"
    if isinstance(value, list):
        return ",".join(map(str, value))
    if isinstance(value, dict):
        return json.dumps(value, ensure_ascii=False)
    return str(value)
