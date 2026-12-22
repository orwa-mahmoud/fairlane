"""The release rehearsal refuses archives that are incomplete or carry too much."""

from pathlib import Path

import pytest

from tools.distribution import RehearsalError, inspect, run

ROOT = Path(__file__).parents[2]
ARCHIVE = Path("fairlane-0.1.0-py3-none-any.whl")


@pytest.fixture
def complete() -> list[str]:
    files = run("git", "ls-files", "src", folder=ROOT).splitlines()
    licenses = [f"fairlane-0.1.0.dist-info/licenses/{name}" for name in ("LICENSE", "NOTICE")]
    return [name.removeprefix("src/") for name in files] + licenses


def test_complete_archive_is_accepted(complete: list[str]) -> None:
    inspect(ARCHIVE, complete)


@pytest.mark.parametrize(
    "lost", ["fairlane/infrastructure/persistence/schema.py", "fairlane/py.typed"]
)
def test_missing_file_is_named(complete: list[str], lost: str) -> None:
    complete.remove(lost)
    with pytest.raises(RehearsalError, match=f"lacks {lost}"):
        inspect(ARCHIVE, complete)


@pytest.mark.parametrize("lost", ["LICENSE", "NOTICE"])
def test_missing_license_text_is_named(complete: list[str], lost: str) -> None:
    """Whoever passes the package on has to pass these on as well."""
    without = [name for name in complete if not name.endswith(f"/{lost}")]
    with pytest.raises(RehearsalError, match=f"lacks {lost}"):
        inspect(ARCHIVE, without)


@pytest.mark.parametrize("stray", ["fairlane/.env", "tests/conftest.py"])
def test_stray_file_is_named(complete: list[str], stray: str) -> None:
    with pytest.raises(RehearsalError, match=stray):
        inspect(ARCHIVE, [*complete, stray])
