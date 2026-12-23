"""The benchmark command.

    python -m benchmarks run waits --engine sqlite --concurrency 16 --output results
    python -m benchmarks show results/waits-sqlite-16.json
    python -m benchmarks compare before.json after.json

A run uses a fresh database for every trial and removes it afterwards. It is never part of the
ordinary checks.
"""

import argparse
import asyncio
import json
import logging
import os
import sys
import tempfile
from collections.abc import Awaitable, Callable
from dataclasses import asdict, fields
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from benchmarks import backlog, mixed, steps, workloads
from benchmarks.measure import Trial, environment
from benchmarks.report import InvalidComparisonError, as_text, compare, read
from benchmarks.workloads import Options, Site
from support.engines import ENGINES, missing_target, open_database

REDIS_VARIABLE = "FAIRLANE_TEST_REDIS_URL"
MISSING_TARGET = 2

type Workload = Callable[[Site, Trial], Awaitable[None]]

WORKLOADS: dict[str, Workload] = {
    "steps": steps.steps,
    "idle-steps": steps.idle_steps,
    "idle-start": workloads.idle_start,
    "waits": workloads.waits,
    "sustained": workloads.sustained,
    "second-tenant": workloads.second_tenant,
    "ordering": workloads.ordering,
    "delayed": workloads.delayed,
    "renewals": workloads.renewals,
    "replacement": workloads.replacement,
    "failure": workloads.failure,
    "backlog": backlog.backlog,
    "history": backlog.history,
    "mixed-shared": mixed.mixed_shared,
    "mixed-dedicated": mixed.mixed_dedicated,
}
INCOMPLETE = 1
DEEP = ("steps", "backlog", "history", "mixed-shared", "mixed-dedicated")
"""Workloads whose main option is the queue depth."""

logger = logging.getLogger("benchmarks")


def main() -> int:
    arguments = _parser().parse_args()
    if arguments.command == "show":
        for path in arguments.results:
            print(as_text(read(path)))
        return 0
    if arguments.command == "compare":
        try:
            print(compare(read(arguments.before), read(arguments.after)))
        except InvalidComparisonError as exc:
            print(f"Not comparable: {exc}", file=sys.stderr)
            return INCOMPLETE
        return 0
    return _run(arguments)


def _run(arguments: argparse.Namespace) -> int:
    redis_url = os.environ.get(REDIS_VARIABLE) if arguments.redis else None
    problem = missing_target(arguments.engine)
    if arguments.redis and not redis_url:
        problem = f"--redis needs {REDIS_VARIABLE}. Nothing was measured."
    if problem:
        print(problem, file=sys.stderr)
        return MISSING_TARGET
    options = Options(**{f.name: getattr(arguments, f.name) for f in fields(Options)})
    result: dict[str, Any] = {
        "workload": arguments.workload,
        "options": asdict(options) | {"redis": arguments.redis},
        "seed": arguments.seed,
        "warmup": arguments.warmup,
        "taken_at": datetime.now(UTC).isoformat(),
        "environment": environment(arguments.engine),
        "trials": [],
    }
    for number in range(1, arguments.trials + 1):
        trial = asyncio.run(_trial(number, arguments, options, redis_url))
        result["trials"].append(asdict(trial))
    arguments.output.mkdir(parents=True, exist_ok=True)
    mode = "-redis" if arguments.redis else ""
    varied = options.queue_depth if arguments.workload in DEEP else options.concurrency
    name = f"{arguments.workload}-{arguments.engine}{mode}-{varied}.json"
    (arguments.output / name).write_text(json.dumps(result, indent=1))
    print(as_text(result))
    return INCOMPLETE if any(trial["problems"] for trial in result["trials"]) else 0


async def _trial(
    number: int, arguments: argparse.Namespace, options: Options, redis_url: str | None
) -> Trial:
    trial = Trial(number=number, expected_samples=0)
    with tempfile.TemporaryDirectory(prefix="fairlane-benchmark-") as folder:
        database = open_database(arguments.engine, Path(folder))
        await database.create()
        try:
            site = Site(
                engine=arguments.engine,
                url=database.url,
                options=options,
                seed=arguments.seed,
                warmup=arguments.warmup,
                database=database,
                scratch=folder,
                redis_url=redis_url,
            )
            await WORKLOADS[arguments.workload](site, trial)
        except Exception as exc:
            logger.exception("Trial %d ended early.", number)
            trial.problems.append(f"ended early with {type(exc).__name__}")
        finally:
            await database.drop()
    trial.check()
    return trial


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="benchmarks", description="Measure Fairlane.")
    commands = parser.add_subparsers(dest="command", required=True)
    run = commands.add_parser("run", help="run one workload and store its raw samples")
    run.add_argument("workload", choices=list(WORKLOADS))
    run.add_argument("--engine", choices=list(ENGINES), default="sqlite")
    run.add_argument("--redis", action="store_true", help=f"wake workers through {REDIS_VARIABLE}")
    run.add_argument("--seed", type=int, default=1)
    run.add_argument("--trials", type=int, default=3)
    run.add_argument("--warmup", type=int, default=20, help="jobs to run before measuring")
    run.add_argument("--output", type=Path, default=Path("benchmark-results"))
    for field in fields(Options):
        option = "--" + field.name.replace("_", "-")
        run.add_argument(option, type=type(field.default), default=field.default)
    show = commands.add_parser("show", help="summarise stored results")
    show.add_argument("results", type=Path, nargs="+")
    comparison = commands.add_parser("compare", help="compare two results of the same workload")
    comparison.add_argument("before", type=Path)
    comparison.add_argument("after", type=Path)
    return parser


if __name__ == "__main__":
    raise SystemExit(main())
