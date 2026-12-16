"""What is recorded about a trial and the machine it ran on."""

import os
import platform
import resource
import sqlite3
import subprocess
import sys
import time
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass, field
from importlib.metadata import PackageNotFoundError, version
from typing import Any, Final

from fairlane import Client

DRIVERS: Final = ("asyncpg", "asyncmy", "mssql-python", "redis")
MEBIBYTE: Final = 1024 * 1024
ON_MACOS: Final = platform.system() == "Darwin"


@dataclass
class Trial:
    """One run of a workload: every raw sample and what it cost."""

    number: int
    expected_samples: int
    samples: dict[str, list[float]] = field(default_factory=dict)
    """Raw measurements in seconds, by name, in the order they were taken."""
    completed_jobs: int = 0
    elapsed_seconds: float = 0.0
    cost: dict[str, float] = field(default_factory=dict)
    bounds: dict[str, float] = field(default_factory=dict)
    """Limits in seconds that were set before the run."""
    missed_bounds: list[str] = field(default_factory=list)
    """Limits the run did not keep. The result stays valid and says so."""
    figures: dict[str, float | bool] = field(default_factory=dict)
    """Single observations that are not samples."""
    sample_counts: dict[str, int] = field(default_factory=dict)
    """Expected samples by name, where they differ from ``expected_samples``."""
    problems: list[str] = field(default_factory=list)
    """Why this trial must not be summarised."""

    def add(self, name: str, seconds: float) -> None:
        self.samples.setdefault(name, []).append(seconds)

    def check(self) -> None:
        """Note every measurement that is missing."""
        if not self.samples:
            self.problems.append("nothing was measured")
        for name, values in self.samples.items():
            expected = self.sample_counts.get(name, self.expected_samples)
            if len(values) != expected:
                self.problems.append(f"{name}: {len(values)} of {expected} samples were taken")
        for name in self.sample_counts.keys() - self.samples.keys():
            self.problems.append(f"{name}: no sample was taken")


@contextmanager
def measured(trial: Trial, clients: Sequence[Client]) -> Iterator[None]:
    """Record the time, processor, memory and connections that a block takes."""
    before = resource.getrusage(resource.RUSAGE_SELF)
    pools = [client.store.pool_usage() for client in clients]
    started = time.monotonic()
    try:
        yield
    finally:
        trial.elapsed_seconds = time.monotonic() - started
        after = resource.getrusage(resource.RUSAGE_SELF)
        now = [client.store.pool_usage() for client in clients]
        trial.cost = {
            "cpu_seconds": after.ru_utime + after.ru_stime - before.ru_utime - before.ru_stime,
            "peak_process_memory_mib": _mebibytes(after.ru_maxrss),
            "memory_mib_at_end": resident_mib(os.getpid()),
            "connections_borrowed": sum(p.lent for p in now) - sum(p.lent for p in pools),
            "connection_held_seconds": sum(p.lent_seconds for p in now)
            - sum(p.lent_seconds for p in pools),
            "most_connections_at_once": sum(p.most_in_use for p in now),
        }


def resident_mib(pid: int) -> float:
    """Read a process's present memory from the operating system."""
    result = subprocess.run(
        ["/bin/ps", "-o", "rss=", "-p", str(pid)], capture_output=True, text=True, check=True
    )
    return int(result.stdout) / 1024


def environment(engine: str) -> dict[str, Any]:
    """Describe the code, the machine and the software a result belongs to."""
    installed = {}
    for driver in DRIVERS:
        try:
            installed[driver] = version(driver)
        except PackageNotFoundError:
            continue
    return {
        "revision": _git("rev-parse", "HEAD"),
        "uncommitted_changes": bool(_git("status", "--porcelain")),
        "fairlane": version("fairlane"),
        "python": sys.version.split()[0],
        "platform": platform.platform(),
        "processor": _processor(),
        "processor_count": os.cpu_count(),
        "memory_mib": os.sysconf("SC_PAGE_SIZE") * os.sysconf("SC_PHYS_PAGES") // MEBIBYTE,
        "engine": engine,
        "sqlite": sqlite3.sqlite_version,
        "drivers": installed,
        "load_average_before": os.getloadavg(),
        "clock": {
            "durations": "time.monotonic of one host",
            "due times and leases": "the database's clock",
            "resolution_seconds": time.get_clock_info("monotonic").resolution,
        },
        "resource_limits": "none: the process may use the whole machine",
    }


def _processor() -> str:
    if ON_MACOS:
        return _output("/usr/sbin/sysctl", "-n", "machdep.cpu.brand_string")
    return platform.processor() or platform.machine()


def _git(*arguments: str) -> str:
    return _output("/usr/bin/git", *arguments)


def _output(*command: str) -> str:
    return subprocess.run(command, capture_output=True, text=True, check=True).stdout.strip()


def _mebibytes(maximum: int) -> float:
    """Convert ``ru_maxrss``, which is in bytes on macOS and in KiB elsewhere."""
    return maximum / MEBIBYTE if ON_MACOS else maximum / 1024
