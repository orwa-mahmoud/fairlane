"""Interpreter check. Keep the syntax readable by interpreters older than the supported range."""

import re
import sys
from importlib.metadata import metadata


def unsupported_interpreter_message(requires_python, running):
    # type: (str, tuple[int, int]) -> str | None
    """Explain why the running interpreter is too old, or return None when it is supported."""
    minimum = re.search(r">=\s*(\d+)\.(\d+)", requires_python)
    if minimum is None or running >= (int(minimum.group(1)), int(minimum.group(2))):
        return None
    return "Fairlane needs Python {}.{} or newer and is running on Python {}.{}.".format(
        minimum.group(1), minimum.group(2), *running
    )


def require_supported_interpreter():
    # type: () -> None
    """Stop the import with a readable message on an unsupported interpreter."""
    message = unsupported_interpreter_message(
        metadata("fairlane")["Requires-Python"], (sys.version_info[0], sys.version_info[1])
    )
    if message is not None:
        raise RuntimeError(message)
