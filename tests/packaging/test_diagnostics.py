"""What an operator sees when an installation cannot run the selected backend."""

from importlib.metadata import metadata

import pytest

from fairlane._interpreter import unsupported_interpreter_message
from fairlane.bootstrap import backends
from fairlane.cli.main import EXIT_CONFIGURATION, main


def test_missing_driver_names_an_extra_the_package_provides(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setattr(backends, "find_spec", lambda _module: None)
    provided = set(metadata("fairlane").get_all("Provides-Extra") or [])
    for backend, driver in backends.BACKEND_DRIVERS.items():
        if driver.extra is None:
            continue
        assert main(["doctor", "--backend", backend]) == EXIT_CONFIGURATION
        assert f"fairlane[{driver.extra}]" in capsys.readouterr().err
        assert driver.extra in provided


def test_unknown_backend_is_rejected_instead_of_replaced(
    capsys: pytest.CaptureFixture[str],
) -> None:
    assert main(["doctor", "--backend", "oracle"]) == EXIT_CONFIGURATION
    captured = capsys.readouterr()
    assert captured.out == ""
    assert "'oracle'" in captured.err
    assert "sqlite" in captured.err


def test_old_interpreter_is_told_which_version_it_needs() -> None:
    message = unsupported_interpreter_message(">=3.12", (3, 11))
    assert message is not None
    assert "3.12" in message
    assert "3.11" in message
    assert unsupported_interpreter_message(">=3.12", (3, 12)) is None
