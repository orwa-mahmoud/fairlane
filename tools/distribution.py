"""Builds the archives from the committed source and uses them from fresh environments.

    uv run --locked python -m tools.distribution [--keep FOLDER]

A server database takes part when its test variable is set. Otherwise the summary says that it was
not tested.
"""

import argparse
import asyncio
import hashlib
import os
import shutil
import subprocess
import sys
import tarfile
import tempfile
import tomllib
import zipfile
from pathlib import Path

from support.engines import ENGINES, missing_target, open_database

ROOT = Path(__file__).parents[1]
PYTHONS = ("3.12", "3.14")
"""The oldest and the newest supported version."""
EXTRAS = {
    "postgres": ("asyncpg", "fairlane.infrastructure.persistence.postgres"),
    "mysql": ("asyncmy", "fairlane.infrastructure.persistence.mysql"),
    "sqlserver": ("mssql_python", "fairlane.infrastructure.persistence.sqlserver"),
    "redis": ("redis", "fairlane.infrastructure.wakeup.redis"),
    "ui": ("uvicorn", "fairlane.ui"),
    "rabbitmq": ("aio_pika", "fairlane.infrastructure.brokers.rabbitmq"),
    "kafka": ("aiokafka", "fairlane.infrastructure.brokers.kafka"),
    "sqs": ("aiobotocore", "fairlane.infrastructure.brokers.sqs"),
    "nats": ("nats", "fairlane.infrastructure.brokers.jetstream"),
    "opentelemetry": ("opentelemetry", "fairlane.infrastructure.telemetry"),
}
"""The module that each extra installs, and the part of Fairlane that uses it."""
_LOAD = """
from importlib import import_module
from pkgutil import walk_packages

part = import_module("{part}")
for module in walk_packages(getattr(part, "__path__", ()), part.__name__ + "."):
    import_module(module.name)
"""
"""Loads every module of one part."""
FORBIDDEN_PARTS = (".env", ".git", ".venv", "__pycache__", "tests", "benchmarks", "AGENTS.md")


class RehearsalError(Exception):
    """An archive is not fit to be released."""


def run(*command: str, folder: Path, variables: dict[str, str] | None = None) -> str:
    result = subprocess.run(
        command, cwd=folder, env=_environment(variables), capture_output=True, text=True
    )
    if result.returncode:
        raise RehearsalError(f"{' '.join(command)}\n{result.stdout}{result.stderr}")
    return result.stdout


def _environment(variables: dict[str, str] | None) -> dict[str, str]:
    """Leave out everything through which the repository could be found."""
    hidden = ("PYTHONPATH", "VIRTUAL_ENV")
    kept = {name: value for name, value in os.environ.items() if name not in hidden}
    return kept | (variables or {})


def build(work: Path) -> tuple[Path, Path]:
    """Build from what is committed, so that stray files cannot get in."""
    snapshot, output = work / "snapshot", work / "archives"
    snapshot.mkdir()
    archive = work / "snapshot.tar"
    run("git", "archive", "--output", str(archive), "HEAD", folder=ROOT)
    with tarfile.open(archive) as source:
        source.extractall(snapshot, filter="data")
    run("uv", "build", "--out-dir", str(output), folder=snapshot)
    (wheel,), (sdist,) = list(output.glob("*.whl")), list(output.glob("*.tar.gz"))
    return wheel, sdist


def inspect(archive: Path, names: list[str]) -> None:
    """Compare an archive's contents with the source it was built from."""
    source = ROOT / "src"
    committed = run("git", "ls-files", "src", folder=ROOT).splitlines()
    expected = {(ROOT / name).relative_to(source).as_posix() for name in committed}
    packaged = {
        name.partition("src/")[2] or name
        for name in names
        if "fairlane/" in name and name[-1] != "/"
    }
    project = tomllib.loads((ROOT / "pyproject.toml").read_text())["project"]
    expected |= set(project["license-files"])
    packaged |= {Path(name).name for name in names}
    if absent := sorted(name for name in expected if name not in packaged):
        raise RehearsalError(f"{archive.name} lacks {', '.join(absent)}")
    for name in names:
        if set(Path(name).parts) & set(FORBIDDEN_PARTS):
            raise RehearsalError(f"{archive.name} contains {name}")


def environment(work: Path, name: str, python: str, requirement: str) -> Path:
    """Create a fresh environment with one installed requirement and return its interpreter."""
    folder = work / name
    run("uv", "venv", "--python", python, str(folder), folder=work)
    interpreter = folder / ("Scripts/python.exe" if os.name == "nt" else "bin/python")
    run("uv", "pip", "install", "--python", str(interpreter), requirement, folder=work)
    run("uv", "pip", "check", "--python", str(interpreter), folder=work)
    return interpreter


def consume(work: Path, interpreter: Path, url: str) -> str:
    """Run the consumer program in an empty folder."""
    folder = Path(tempfile.mkdtemp(dir=work))
    program = ROOT / "tools" / "consumer.py"
    shutil.copy(program, folder)
    variables = {"FAIRLANE_DATABASE_URL": url, "FAIRLANE_POLL_SECONDS": "0.1"}
    result = run(str(interpreter), program.name, folder=folder, variables=variables).strip()
    mypy = shutil.which("mypy")
    if mypy is None:
        raise RehearsalError("mypy is needed to type-check the installed package")
    run(
        mypy,
        "--strict",
        "--python-executable",
        str(interpreter),
        program.name,
        folder=folder,
    )
    return result


def check_extra(work: Path, wheel: Path, extra: str) -> str:
    """Install one extra and prove that it brings what its part of Fairlane needs, and no more."""
    driver, part = EXTRAS[extra]
    interpreter = environment(
        work, f"extra-{extra}", PYTHONS[0], f"fairlane[{extra}] @ {wheel.as_uri()}"
    )
    drivers = [name for name, _ in EXTRAS.values()]
    program = (
        "from importlib.util import find_spec;"
        f"print(' '.join(name for name in {drivers!r} if find_spec(name)))"
    )
    found = run(str(interpreter), "-c", program, folder=work).split()
    if found != [driver]:
        raise RehearsalError(f"fairlane[{extra}] brought {found} instead of {driver} alone")
    run(str(interpreter), "-c", _LOAD.format(part=part), folder=work)
    if extra not in ENGINES:
        return "installs alone"
    if missing := missing_target(extra):
        return f"installs alone. NOT TESTED on a server: {missing}"
    return f"installs alone, {asyncio.run(_consume_on_server(work, interpreter, extra))}"


async def _consume_on_server(work: Path, interpreter: Path, engine: str) -> str:
    """Use a database that is created for this rehearsal and dropped after it."""
    database = open_database(engine, work)
    await database.create()
    try:
        return await asyncio.to_thread(consume, work, interpreter, database.url)
    finally:
        await database.drop()


def main() -> int:
    parser = argparse.ArgumentParser(description="Rehearse a release from its archives.")
    parser.add_argument("--keep", type=Path, help="copy the archives and their hashes here")
    arguments = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="fairlane-release-") as folder:
        work = Path(folder)
        try:
            lines = _rehearse(work, arguments.keep)
        except RehearsalError as exc:
            print(f"The archives are not fit for release: {exc}", file=sys.stderr)
            return 1
    print("\n".join(lines))
    return 0


def _rehearse(work: Path, keep: Path | None) -> list[str]:
    wheel, sdist = build(work)
    with zipfile.ZipFile(wheel) as contents:
        inspect(wheel, contents.namelist())
    with tarfile.open(sdist) as source:
        inspect(sdist, source.getnames())
    lines = [f"{hashlib.sha256(a.read_bytes()).hexdigest()}  {a.name}" for a in (wheel, sdist)]
    for archive in (wheel, sdist):
        for python in PYTHONS:
            name = f"{archive.suffix.strip('.')}-{python}"
            interpreter = environment(work, name, python, str(archive))
            result = consume(work, interpreter, "sqlite:///jobs.sqlite3")
            lines.append(f"{archive.name} on Python {python}: {result}")
    lines += [f"fairlane[{extra}]: {check_extra(work, wheel, extra)}" for extra in EXTRAS]
    if keep is not None:
        keep.mkdir(parents=True, exist_ok=True)
        for archive in (wheel, sdist):
            shutil.copy(archive, keep)
        (keep / "SHA256SUMS").write_text("\n".join(lines[:2]) + "\n")
    return lines


if __name__ == "__main__":
    raise SystemExit(main())
