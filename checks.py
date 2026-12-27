"""Every check of this repository, for developers and for CI.

    uv run --locked python checks.py            the fast checks
    uv run --locked python checks.py changed    only what the changes since origin/main affect
    uv run --locked python checks.py release    everything a release needs, with one verdict
    uv run --locked python checks.py list       every group and what it needs
    uv run --locked python checks.py postgres   one group, or several

The fast group needs nothing but the repository. Any other group fails, and says why, when
something it needs is missing or when it finds no test to run.
"""

import argparse
import os
import shutil
import subprocess
import sys
import time
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path, PurePosixPath

ROOT = Path(__file__).parent
PYTHON = sys.executable
CODE = ("src", "tests", "tools", "benchmarks", "examples", "checks.py")
TYPED: tuple[str, ...] = CODE
if sys.platform == "win32":
    # The benchmarks measure with functions that only Unix has.
    TYPED = ("src", "tests", "tools", "examples", "checks.py", "--exclude", "^tests/benchmarks/")
DOCUMENT_SUFFIXES = (".md",)
DOCUMENT_FOLDERS = ("docs", "examples")


@dataclass(frozen=True)
class Group:
    """Commands that together prove one thing."""

    proves: str
    commands: tuple[tuple[str, ...], ...]
    variables: tuple[str, ...] = ()
    """Environment variables that must be set."""
    modules: tuple[str, ...] = ()
    """Modules that an extra has to install."""
    programs: tuple[str, ...] = ()


def tests(*arguments: str) -> tuple[str, ...]:
    return (PYTHON, "-m", "pytest", "-q", *arguments)


def engine(name: str, variable: str, module: str) -> Group:
    """Run every contract on a server, including the fault injection."""
    return Group(
        proves=f"every contract, fault and {name} feature on a real server",
        commands=(
            tests("--engine", name, "tests"),
            tests("--engine", name, "--faults", "tests/faults"),
        ),
        variables=(variable,),
        modules=(module,),
    )


def broker(name: str, variable: str, module: str) -> Group:
    """Run what every broker has to do, and what only this one does."""
    return Group(
        proves=f"messages in, events out and outages with a real server for {name}",
        commands=(tests("--broker", name, "tests/bridges/contracts", f"tests/bridges/{name}"),),
        variables=(variable,),
        modules=(module,),
    )


STYLE = (
    (PYTHON, "-m", "ruff", "format", "--check", *CODE),
    (PYTHON, "-m", "ruff", "check", *CODE),
    (PYTHON, "-m", "mypy", *TYPED),
)

GROUPS = {
    "fast": Group(
        proves="style, types, scheduling rules and SQLite round trips",
        commands=(
            *STYLE,
            tests(
                *(
                    f"tests/{folder}"
                    for folder in (
                        "domain",
                        "scheduling",
                        "contracts",
                        "bridges",
                        "sqlite",
                        "worker",
                        "schedules",
                        "observability",
                        "packaging",
                        "ui",
                    )
                )
            ),
        ),
    ),
    "docs": Group(
        proves="links in the documentation and examples that run",
        commands=(tests("tests/docs"),),
    ),
    "complete": Group(
        proves="every test that needs no server",
        commands=(*STYLE, tests("tests")),
    ),
    "faults": Group(
        proves="recovery from killed and frozen workers and outages on SQLite",
        commands=(tests("--faults", "tests/faults"),),
    ),
    "postgres": engine("postgres", "FAIRLANE_TEST_POSTGRES_URL", "asyncpg"),
    "mysql": engine("mysql", "FAIRLANE_TEST_MYSQL_URL", "asyncmy"),
    "sqlserver": engine("sqlserver", "FAIRLANE_TEST_SQLSERVER_URL", "mssql_python"),
    "redis": Group(
        proves="wake-ups through a real Redis server",
        commands=(tests("--redis", "tests/wakeup"),),
        variables=("FAIRLANE_TEST_REDIS_URL",),
        modules=("redis",),
    ),
    "rabbitmq": broker("rabbitmq", "FAIRLANE_TEST_RABBITMQ_URL", "aio_pika"),
    "kafka": broker("kafka", "FAIRLANE_TEST_KAFKA_URL", "aiokafka"),
    "sqs": broker("sqs", "FAIRLANE_TEST_SQS_URL", "aiobotocore"),
    "jetstream": broker("jetstream", "FAIRLANE_TEST_NATS_URL", "nats"),
    "benchmarks": Group(
        proves="that every workload completes. The figures of so short a run mean nothing",
        commands=tuple(
            (PYTHON, "-m", "benchmarks", "run", workload, "--trials", "1", "--jobs", "40")
            for workload in (
                "steps",
                "idle-steps",
                "idle-start",
                "waits",
                "ordering",
                "delayed",
                "failure",
            )
        ),
    ),
    "distribution": Group(
        proves="that the built archives install and work outside the repository",
        commands=((PYTHON, "-m", "tools.distribution"),),
        programs=("uv",),
    ),
    "workflows": Group(
        proves="the syntax of the CI workflows",
        commands=(("actionlint",),),
        programs=("actionlint",),
    ),
}


RELEASE = (
    "complete",
    "workflows",
    "faults",
    "distribution",
    "postgres",
    "mysql",
    "sqlserver",
    "redis",
    "rabbitmq",
    "kafka",
    "sqs",
    "jetstream",
)
"""Everything a release has to pass. A group that could not run counts as missing evidence."""


def missing(group: Group) -> list[str]:
    """Name everything a group needs that is not there."""
    absent = [f"the variable {name}" for name in group.variables if not os.environ.get(name)]
    absent += [
        f"the module {name}"
        for name in group.modules
        if subprocess.run([PYTHON, "-c", f"import {name}"], capture_output=True).returncode
    ]
    return absent + [f"the program {name}" for name in group.programs if not shutil.which(name)]


def run(name: str) -> str | None:
    """Run one group and return what went wrong."""
    group = GROUPS[name]
    if absent := missing(group):
        return f"not run: it needs {', '.join(absent)}"
    for command in group.commands:
        print(f"$ {' '.join(command).replace(PYTHON, 'python')}", flush=True)
        code = subprocess.run(command, cwd=ROOT).returncode
        if code:
            shown = " ".join(command).replace(PYTHON, "python")
            return f"failed: {shown} ended with status {code}"
    return None


def affected(paths: Sequence[str]) -> list[str]:
    """Choose the groups that a set of changed files calls for.

    Workflows call for none: the host of the repository checks their syntax when they run, and the
    ``workflows`` group does so before that. The website has checks of its own.
    """
    documents = [path for path in paths if _is_document(path) and not path.startswith("website/")]
    elsewhere = [path for path in paths if path.startswith((".github/", "website/"))]
    code = set(paths) - set(documents) - set(elsewhere)
    return [
        name
        for name, wanted in (
            ("fast", bool(code)),
            ("docs", bool(documents or code)),
        )
        if wanted
    ]


def _is_document(path: str) -> bool:
    location = PurePosixPath(path)
    return location.suffix in DOCUMENT_SUFFIXES or location.parts[0] in DOCUMENT_FOLDERS


def changed_since(base: str) -> list[str]:
    """List changed files. The first push of a branch has no base, so every file is new."""
    git = shutil.which("git")
    if git is None:
        raise SystemExit("The program git is needed to find changes.")
    no_base = set(base) == {"0"}
    result = subprocess.run(
        [git, "ls-files"] if no_base else [git, "diff", "--name-only", f"{base}...HEAD"],
        cwd=ROOT,
        capture_output=True,
        text=True,
        check=True,
    )
    return result.stdout.splitlines()


def show_groups() -> None:
    for name, group in GROUPS.items():
        needs = ", ".join((*group.variables, *group.modules, *group.programs))
        print(f"{name:12} {group.proves}" + (f"\n{'':12} needs {needs}" if needs else ""))


def run_all(names: Sequence[str]) -> list[str]:
    """Run groups one after another, summarise them and return those without proof."""
    results = {}
    for name in names:
        started = time.monotonic()
        results[name] = (run(name), time.monotonic() - started)
    print("\nSummary")
    for name, (problem, seconds) in results.items():
        print(f"  {name}: {problem or 'passed'} ({seconds:.0f} s)")
    return [name for name, (problem, _) in results.items() if problem]


def release() -> int:
    unproven = run_all(RELEASE)
    verdict = f"NOT READY: no proof for {', '.join(unproven)}" if unproven else "every check passed"
    print(f"\nRelease: {verdict}")
    return 1 if unproven else 0


def main() -> int:
    parser = argparse.ArgumentParser(description="Run this repository's checks.")
    parser.add_argument("groups", nargs="*", default=["fast"], metavar="GROUP")
    parser.add_argument("--base", default="origin/main", help="what 'changed' compares with")
    arguments = parser.parse_args()
    chosen: list[str] = arguments.groups
    if chosen == ["list"]:
        show_groups()
        return 0
    if chosen == ["release"]:
        return release()
    if chosen == ["changed"]:
        chosen = affected(changed_since(arguments.base))
        print(f"The changes call for: {', '.join(chosen) or 'no check'}")
    if unknown := set(chosen) - GROUPS.keys():
        parser.error(f"unknown group {', '.join(sorted(unknown))}. Try 'list'.")
    return 1 if run_all(chosen) else 0


if __name__ == "__main__":
    raise SystemExit(main())
