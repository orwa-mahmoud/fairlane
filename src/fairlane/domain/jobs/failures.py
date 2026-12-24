"""What an error means for a job."""

import logging
import unicodedata
from dataclasses import dataclass, field
from typing import Final

from fairlane.errors import (
    AttemptTimeoutError,
    ConfigurationError,
    HandlerFailedError,
    HandlerProcessLostError,
    InvalidJobError,
    JobFailedError,
    OperationResultError,
    UncertainOutcomeError,
)

logger = logging.getLogger("fairlane.worker")

_PERMANENT: Final = (ConfigurationError, InvalidJobError, OperationResultError)
"""Errors in the job or its handler that another attempt would only repeat."""
_SAFE_TEXT: Final = (
    AttemptTimeoutError,
    HandlerProcessLostError,
    JobFailedError,
    UncertainOutcomeError,
)

MAX_MESSAGE_LENGTH: Final = 1000
"""The most characters that are kept of an error's message."""
_CUT: Final = "…"
_UNREADABLE: Final = "The error could not be turned into text."
_LINE_CHARACTERS: Final = "\n\t"


@dataclass(frozen=True, slots=True, kw_only=True)
class Failure:
    """An error reduced to what may be stored and what follows from it."""

    note: str
    """The type of the error, with its text when that is safe for everyone who sees the job."""
    message: str | None = field(default=None, repr=False)
    """The text that the note leaves out because it may hold private data."""
    final: bool = False
    uncertain: bool = False
    retry_after_seconds: float | None = None


def describe(error: BaseException) -> Failure:
    """Classify an error. Text that may hold private data goes into the message, not the note."""
    if isinstance(error, HandlerFailedError):
        failure: Failure = error.failure
        return failure
    name = type(error).__name__
    asked = error if isinstance(error, JobFailedError) else None
    safe = isinstance(error, _SAFE_TEXT)
    return Failure(
        note=f"{name}: {_storable(str(error))}" if safe else name,
        message=None if safe else _message(error),
        final=isinstance(error, _PERMANENT) or (asked is not None and not asked.retry),
        uncertain=isinstance(error, UncertainOutcomeError),
        retry_after_seconds=None if asked is None else asked.retry_after_seconds,
    )


def _message(error: BaseException) -> str | None:
    """Return the start of an error's text, or None when it has none."""
    try:
        text = str(error)
    except Exception:
        logger.exception("An error of type %s could not be turned into text.", type(error).__name__)
        return _UNREADABLE
    if len(text) > MAX_MESSAGE_LENGTH:
        text = text[: MAX_MESSAGE_LENGTH - len(_CUT)] + _CUT
    return _storable(text) or None


def _storable(text: str) -> str:
    """Replace characters that a database refuses or that would steer a terminal."""
    return "".join(
        character
        if character in _LINE_CHARACTERS or unicodedata.category(character) not in ("Cc", "Cs")
        else "\N{REPLACEMENT CHARACTER}"
        for character in text.replace("\r\n", "\n")
    )
