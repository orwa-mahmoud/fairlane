"""OpenTelemetry stays optional: a missing extra is named, and import stays lazy."""

import subprocess
import sys

import pytest

from fairlane import OpenTelemetry
from fairlane.bootstrap import backends
from fairlane.errors import MissingDriverError


def test_missing_api_names_its_extra(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(backends, "find_spec", lambda _module: None)
    with pytest.raises(MissingDriverError, match=r"fairlane\[opentelemetry\]"):
        OpenTelemetry()


def test_opentelemetry_is_not_imported_unless_opened() -> None:
    program = "import sys; import fairlane; print('opentelemetry' in sys.modules)"
    result = subprocess.run(
        [sys.executable, "-c", program], capture_output=True, text=True, check=True
    )
    assert result.stdout.strip() == "False"
