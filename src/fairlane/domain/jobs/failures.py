"""What an error means for a job."""

import logging
import unicodedata
from dataclasses import dataclass, field
from typing import Final

from fairlane._numbers import is_zero_or_more
from fairlane.domain.jobs.entities import MAX_KEY_LENGTH, ErrorCode, validate_name
from fairlane.domain.jobs.policies import LONGEST_RETRY_WAIT_SECONDS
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

_OWN_CODES: Final[dict[type[BaseException], ErrorCode]] = {
    AttemptTimeoutError: ErrorCode.TIMED_OUT,
    HandlerProcessLostError: ErrorCode.PROCESS_LOST,
}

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
    code: str
    """What operators find such errors by."""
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
    error = _deciding(error)
    name = type(error).__name__
    asked = error if isinstance(error, JobFailedError) else None
    safe = isinstance(error, _SAFE_TEXT)
    return Failure(
        note=f"{name}: {_storable(_text(error))}" if safe else name,
        code=_code(error),
        message=None if safe else _message(error),
        final=_is_final(error),
        uncertain=isinstance(error, UncertainOutcomeError),
        retry_after_seconds=None if asked is None else _wait(asked.retry_after_seconds),
    )


def _deciding(error: BaseException) -> BaseException:
    """Return the error of a group, such as a ``TaskGroup`` raises, that says what follows.

    A doubt about an effect comes first, then an error that no other attempt can fix, then one
    that was raised for operators. A group without any of them stands for itself.
    """
    if not isinstance(error, BaseExceptionGroup):
        return error
    most = max(map(_deciding, error.exceptions), key=_weight)
    return most if _weight(most) else error


def _weight(error: BaseException) -> int:
    if isinstance(error, UncertainOutcomeError):
        return 3
    return 2 if _is_final(error) else int(isinstance(error, JobFailedError))


def _is_final(error: BaseException) -> bool:
    if isinstance(error, JobFailedError):
        return not error.retry
    return isinstance(error, _PERMANENT)


def _wait(given: object) -> float | None:
    """Return the wait that an error asks for, or None to leave it to the job's retry policy.

    A longer wait than any policy may have is a mistake, such as a date in milliseconds.
    """
    if given is None:
        return None
    if (
        isinstance(given, int | float)
        and is_zero_or_more(given)
        and given <= LONGEST_RETRY_WAIT_SECONDS
    ):
        return given
    logger.error(
        "The wait of %r seconds before another attempt cannot be used. "
        "The retry policy of the job decides.",
        given,
    )
    return None


def _code(error: BaseException) -> str:
    """Return the code the error was given, Fairlane's own, or the name of the error's class."""
    if own := _OWN_CODES.get(type(error)):
        return own.value
    given = error.code if isinstance(error, JobFailedError) else None
    if given is not None:
        try:
            validate_name("The code of an error", given, limit=MAX_KEY_LENGTH)
        except InvalidJobError:
            # The attempt still ends as its handler decided.
            logger.exception("The code %r cannot be stored. The class name is used.", given)
        else:
            return str.__str__(given)  # Plain text, also when it is a member of an enum.
    return _storable(type(error).__name__)[:MAX_KEY_LENGTH]


def _message(error: BaseException) -> str | None:
    """Return the start of an error's text, or None when it has none."""
    text = _text(error)
    if len(text) > MAX_MESSAGE_LENGTH:
        text = text[: MAX_MESSAGE_LENGTH - len(_CUT)] + _CUT
    return _storable(text) or None


def _text(error: BaseException) -> str:
    try:
        return str(error)
    except Exception:
        logger.exception("An error of type %s could not be turned into text.", type(error).__name__)
        return _UNREADABLE


def _storable(text: str) -> str:
    """Replace characters that a database refuses or that would steer a terminal."""
    return "".join(
        character
        if character in _LINE_CHARACTERS or unicodedata.category(character) not in ("Cc", "Cs")
        else "\N{REPLACEMENT CHARACTER}"
        for character in text.replace("\r\n", "\n")
    )
