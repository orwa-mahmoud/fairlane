"""Turns documents into JSON and short text."""

import json
from collections.abc import Sequence
from typing import Final

from fairlane.domain.scheduling.capacity import Capacity, LaneRoom, Mode
from fairlane.domain.scheduling.resources import Dimension, Resources
from fairlane.domain.scheduling.seen import KindSeen, TimeSeen, WorkerSeen
from fairlane.domain.scheduling.sizing import CapacityReport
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


def capacity_text(report: CapacityReport) -> str:
    """Say what was observed, what limits the queue, and a size for a worker."""
    lines = [
        (
            f"Window: {report.window_starts_at.isoformat()} to "
            f"{report.window_ends_at.isoformat()}. "
            f"{report.attempts} attempts in {report.history_rows} history rows."
        )
    ]
    if report.history_cut:
        lines.append(
            "The history was cut at the row limit. The window really seen starts at "
            f"{report.window_starts_at.isoformat()}."
        )
    if report.waiting_cut:
        lines.append("The waiting list was cut at the row limit. Later jobs are left out.")
    lines.append("")
    lines.append("Kinds and lanes. Observed times first. What a job reserves stands beside them.")
    if not report.kinds:
        lines.append("  Nothing ended in this window.")
    for kind in report.kinds:
        lines.extend(_kind_lines(kind))
    lines.append("")
    lines.append("Workers")
    if not report.workers:
        lines.append("  No worker is listed.")
    for worker in report.workers:
        lines.extend(_worker_lines(worker))
    lines.append("")
    lines.append(_queue_line(report))
    lines.append("")
    lines.append(f"What limits the queue: {report.bottleneck}")
    lines.append("")
    lines.extend(_suggestion_lines(report))
    return "\n".join(lines)


def _kind_lines(kind: KindSeen) -> list[str]:
    head = (
        f"  {kind.kind}  lane {kind.lane}  {kind.attempts} attempts, {kind.per_minute:.1f} a minute"
    )
    if kind.too_few:
        head += "  too little seen"
    lines = [head, f"          running {_time_text(kind.running)}"]
    if kind.waiting is not None:
        lines.append(f"          waiting {_time_text(kind.waiting)}")
    if kind.compute:
        cpu = "not measured" if kind.child_cpu is None else _time_text(kind.child_cpu)
        memory = "not measured" if kind.child_memory_mib is None else f"{kind.child_memory_mib} MiB"
        lines.append(
            f"          child CPU {cpu}. child process peak so far {memory} "
            "(a reused child keeps the highest it has needed, including earlier jobs)"
        )
    else:
        lines.append("          CPU of one job: not measured (the job runs on the worker)")
    reserved = kind.reserved
    lines.append(
        f"          reserved: {reserved.cpu_millicores} millicores, {reserved.memory_mib} MiB"
    )
    return lines


def _time_text(seen: TimeSeen) -> str:
    if seen.typical is None:
        return f"{seen.shortest:.2f} s to {seen.longest:.2f} s"
    return f"{seen.typical:.2f} s typical, {seen.longest:.2f} s longest"


def _worker_lines(worker: WorkerSeen) -> list[str]:
    if worker.mode is Mode.FIFO:
        load = f"{worker.used.tasks} of {worker.total.tasks} jobs, {worker.left.tasks} left"
    else:
        load = (
            f"{worker.used.cpu_millicores} of {worker.total.cpu_millicores} millicores, "
            f"{worker.used.memory_mib} of {worker.total.memory_mib} MiB, "
            f"left {worker.left.cpu_millicores} millicores, {worker.left.memory_mib} MiB"
        )
    counted = "" if worker.counted_as_asked else "  asked size counts a different resource"
    lines = [f"  {worker.name}  {worker.health}  {load}{counted}"]
    peak = worker.peak_used
    if peak is not None:
        lines.append(
            f"          peak held: {peak.tasks} jobs, {peak.cpu_millicores} millicores, "
            f"{peak.memory_mib} MiB"
        )
    cpu = (
        "not reported"
        if worker.process_cpu_seconds is None
        else f"{worker.process_cpu_seconds:.1f} s"
    )
    memory = (
        "not reported" if worker.process_memory_mib is None else f"{worker.process_memory_mib} MiB"
    )
    lines.append(f"          process CPU {cpu}, process memory peak {memory}")
    if worker.connections is None:
        lines.append("          connections: not reported")
    else:
        left = worker.connections.size - worker.connections.in_use
        lines.append(
            f"          connections {worker.connections.in_use} of {worker.connections.size} "
            f"in use, {worker.connections.waiting} waiting, {left} left"
        )
    if worker.paused:
        lines.append("          paused: too much memory is really in use")
    return lines


def _queue_line(report: CapacityReport) -> str:
    if report.waiting == 0:
        return "Queue now: no job is waiting."
    oldest = (
        ""
        if report.oldest_wait_seconds is None
        else (
            f" Oldest wait {report.oldest_wait_seconds:.1f} s, "
            f"lane {report.oldest_wait_lane}, kind {report.oldest_wait_kind}."
        )
    )
    return f"Queue now: {report.waiting} jobs waiting.{oldest}"


def _weighted_suggestion(cpu: int | None, memory: int | None) -> str:
    if cpu is None and memory is None:
        return "  CPU and memory: not suggested. Jobs reserved none, and async CPU is not measured."
    if cpu is None:
        return f"  CPU and memory: CPU not suggested. Memory {memory} MiB from observed peaks."
    return f"  CPU and memory: {cpu} millicores, {memory} MiB"


def _suggestion_lines(report: CapacityReport) -> list[str]:
    suggestion = report.suggestion
    lines = ["Suggested size for all workers of this queue together. Assumptions:"]
    lines.extend(f"  - {assumption}" for assumption in suggestion.assumptions)
    if suggestion.too_few:
        lines.append("Too little seen for a single size. The ranges above are what was observed.")
    else:
        lines.append(f"  Count jobs: jobs_at_once {suggestion.jobs_at_once}")
        lines.append(_weighted_suggestion(suggestion.cpu_millicores, suggestion.memory_mib))
        if suggestion.lower_limit:
            lines.append(
                "Jobs are waiting, so more arrives than the workers finish. This size is the least."
            )
    if suggestion.role_split:
        lines.append(f"  Role split: {suggestion.role_split}")
    lines.append("Ask what if: --jobs-at-once N, or --cpu-millicores N --memory-mib N.")
    lines.append("Nothing on any worker is changed.")
    return lines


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
