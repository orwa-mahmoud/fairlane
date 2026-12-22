"""A check never reports success for something it did not prove."""

import subprocess
import sys
from pathlib import Path

import pytest

import checks

ROOT = Path(checks.__file__).parent


def run(*arguments: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, "checks.py", *arguments], cwd=ROOT, capture_output=True, text=True
    )


@pytest.mark.parametrize("group", ["postgres", "mysql", "sqlserver", "redis"])
def test_absent_server_fails_its_group_by_name(group: str, monkeypatch: pytest.MonkeyPatch) -> None:
    variable = checks.GROUPS[group].variables[0]
    monkeypatch.delenv(variable, raising=False)
    result = run(group)
    assert result.returncode == 1
    assert f"{group}: not run: it needs the variable {variable}" in result.stdout


def test_failing_tool_and_empty_test_group_are_not_a_pass(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    failing = checks.Group("nothing", ((sys.executable, "-c", "raise SystemExit(3)"),))
    empty = checks.Group("nothing", (checks.tests(str(tmp_path)),))
    absent = checks.Group("nothing", (), programs=("no-such-program",))
    monkeypatch.setattr(checks, "GROUPS", {"failing": failing, "empty": empty, "absent": absent})
    assert "ended with status 3" in (checks.run("failing") or "")
    assert "ended with status 5" in (checks.run("empty") or "")
    assert checks.run("absent") == "not run: it needs the program no-such-program"


def test_release_is_not_ready_while_evidence_is_missing(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    passing = checks.Group("nothing", ((sys.executable, "-c", ""),))
    absent = checks.Group("nothing", (), variables=("NO_SUCH_SERVER_URL",))
    monkeypatch.setattr(checks, "GROUPS", {"complete": passing, "postgres": absent})
    monkeypatch.setattr(checks, "RELEASE", ("complete", "postgres"))
    monkeypatch.setattr(sys, "argv", ["checks.py", "release"])
    assert checks.main() == 1
    assert "Release: NOT READY: no proof for postgres" in capsys.readouterr().out
    monkeypatch.setattr(checks, "RELEASE", ("complete",))
    assert checks.main() == 0
    assert "Release: every check passed" in capsys.readouterr().out


def test_first_push_checks_everything() -> None:
    assert "src/fairlane/__init__.py" in checks.changed_since("0" * 40)


@pytest.mark.parametrize(
    ("paths", "groups"),
    [
        (["README.md"], ["docs"]),
        (["examples/quickstart.py"], ["docs"]),
        (["src/fairlane/errors.py"], ["fast", "docs"]),
        (["uv.lock"], ["fast", "docs"]),
        ([".github/workflows/checks.yml"], []),
        (["website/src/site.mjs", "website/src/content/features/schedules.md"], []),
        ([], []),
    ],
)
def test_changes_select_the_checks_they_affect(paths: list[str], groups: list[str]) -> None:
    assert checks.affected(paths) == groups
