"""The ``fairlane`` command."""

import argparse
import platform
import sys
from importlib.metadata import version
from typing import TYPE_CHECKING

from fairlane.bootstrap.backends import BACKEND_DRIVERS, REDIS_DRIVER, parse_backend
from fairlane.errors import ConfigurationError

if TYPE_CHECKING:
    from collections.abc import Sequence

EXIT_OK = 0
EXIT_CONFIGURATION = 2


def main(argv: "Sequence[str] | None" = None) -> int:
    """Run one command and return its exit code."""
    arguments = _parser().parse_args(argv)
    try:
        return _doctor(arguments.backend)
    except ConfigurationError as exc:
        print(f"fairlane: {exc}", file=sys.stderr)
        return EXIT_CONFIGURATION


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="fairlane", description="Operate a Fairlane job queue.")
    parser.add_argument("--version", action="version", version=f"fairlane {version('fairlane')}")
    commands = parser.add_subparsers(dest="command", required=True)
    doctor = commands.add_parser("doctor", help="show the interpreter and the installed drivers")
    doctor.add_argument("--backend", help="check one backend and fail when its driver is missing")
    return parser


def _doctor(backend: str | None) -> int:
    if backend is not None:
        driver = BACKEND_DRIVERS[parse_backend(backend)]
        driver.load()
        print(f"{driver.feature}: driver {driver.module} is installed")
        return EXIT_OK
    print(f"fairlane {version('fairlane')}")
    print(f"python {platform.python_version()}")
    for driver in (*BACKEND_DRIVERS.values(), REDIS_DRIVER):
        status = "installed" if driver.installed else f"missing, install fairlane[{driver.extra}]"
        print(f"{driver.feature}: {status}")
    return EXIT_OK
