"""Summaries that can be traced to raw samples, and refuse what those do not support."""

import json
import math
from collections.abc import Mapping, Sequence
from pathlib import Path
from statistics import median
from typing import Any, Final

PERCENTILES: Final = {"p95": (0.95, 20), "p99": (0.99, 100)}
"""Each percentile and the fewest samples that can show it."""
COMPARED: Final = ("workload", "options", "seed", "warmup")
MACHINE: Final = ("processor", "processor_count", "memory_mib", "platform", "python", "engine")


class InvalidComparisonError(Exception):
    """Two results cannot be compared, for the reasons given."""


def summarise(result: Mapping[str, Any]) -> dict[str, Any]:
    """Pool the samples of complete trials. An incomplete trial contributes nothing."""
    complete = [trial for trial in result["trials"] if not trial["problems"]]
    samples: dict[str, list[float]] = {}
    for trial in complete:
        for name, values in trial["samples"].items():
            samples.setdefault(name, []).extend(values)
    jobs = sum(trial["completed_jobs"] for trial in complete)
    elapsed = sum(trial["elapsed_seconds"] for trial in complete)
    return {
        "complete_trials": len(complete),
        "excluded_trials": {
            str(trial["number"]): trial["problems"]
            for trial in result["trials"]
            if trial["problems"]
        },
        "jobs_per_second": jobs / elapsed if elapsed else None,
        "samples": {name: _spread(values) for name, values in samples.items()},
        "missed_bounds": [
            missed for trial in complete for missed in trial.get("missed_bounds", [])
        ],
        "figures": [trial.get("figures", {}) for trial in complete],
        "cost": {
            name: median(trial["cost"][name] for trial in complete)
            for name in (complete[0]["cost"] if complete else ())
        },
    }


def _spread(values: Sequence[float]) -> dict[str, float | int | None]:
    ordered = sorted(values)
    spread: dict[str, float | int | None] = {"count": len(ordered), "median": median(ordered)}
    for name, (share, fewest) in PERCENTILES.items():
        position = math.ceil(share * len(ordered)) - 1
        spread[name] = ordered[position] if len(ordered) >= fewest else None
    spread["max"] = ordered[-1]
    return spread


def as_text(result: Mapping[str, Any]) -> str:
    """Show a summary with its conditions. Times are in milliseconds."""
    summary, place = summarise(result), result["environment"]
    changes = " with uncommitted changes" if place["uncommitted_changes"] else ""
    lines = [
        f"{result['workload']} on {place['engine']}, {result['options']}, seed {result['seed']}",
        f"  revision {place['revision'][:12]}{changes}, Python {place['python']}, "
        f"{place['processor']}",
        f"  {summary['complete_trials']} of {len(result['trials'])} trials complete",
    ]
    for number, problems in summary["excluded_trials"].items():
        lines.append(f"  trial {number} excluded: {'; '.join(problems)}")
    if not summary["complete_trials"]:
        return "\n".join([*lines, "  no result: every trial is incomplete"])
    for name, spread in summary["samples"].items():
        shown = [
            f"{label} {'too few samples' if value is None else f'{value * 1000:.1f}'}"
            for label, value in spread.items()
            if label != "count"
        ]
        lines.append(f"  {name} (n={spread['count']}): {', '.join(shown)}")
    lines.append(f"  completed jobs per second: {summary['jobs_per_second']:.1f}")
    for name, limit in result["trials"][0].get("bounds", {}).items():
        lines.append(f"  bound set before the run: {name} at most {limit * 1000:.0f} ms")
    lines += [f"  bound missed: {missed}" for missed in summary["missed_bounds"]]
    for figures in summary["figures"]:
        if figures:
            lines.append("  " + ", ".join(f"{k} {v:.4g}" for k, v in figures.items()))
    cost = ", ".join(f"{name} {value:.4g}" for name, value in summary["cost"].items())
    return "\n".join([*lines, f"  cost per trial: {cost}"])


def compare(before: Mapping[str, Any], after: Mapping[str, Any]) -> str:
    """Put two medians side by side, or explain why that would mislead."""
    reasons = [
        f"{name} differs: {before[name]!r} and {after[name]!r}"
        for name in COMPARED
        if before[name] != after[name]
    ]
    reasons += [
        f"{name} differs: {before['environment'][name]!r} and {after['environment'][name]!r}"
        for name in MACHINE
        if before["environment"][name] != after["environment"][name]
    ]
    summaries = (summarise(before), summarise(after))
    reasons += [
        f"{label} has incomplete trials: {summary['excluded_trials']}"
        for label, summary in zip(("the first result", "the second result"), summaries, strict=True)
        if summary["excluded_trials"]
    ]
    if reasons:
        raise InvalidComparisonError("; ".join(reasons))
    lines = [f"{before['workload']} {before['options']}"]
    for name, spread in summaries[0]["samples"].items():
        old, new = spread["median"], summaries[1]["samples"][name]["median"]
        lines.append(f"  {name} median: {old * 1000:.1f} ms to {new * 1000:.1f} ms")
    old, new = (summary["jobs_per_second"] for summary in summaries)
    lines.append(f"  completed jobs per second: {old:.1f} to {new:.1f}")
    return "\n".join(lines)


def read(path: Path) -> dict[str, Any]:
    result: dict[str, Any] = json.loads(path.read_text())
    return result
