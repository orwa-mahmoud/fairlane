"""What an error means for a job."""

from dataclasses import dataclass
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

_PERMANENT: Final = (ConfigurationError, InvalidJobError, OperationResultError)
"""Errors in the job or its handler that another attempt would only repeat."""
_SAFE_TEXT: Final = (
    AttemptTimeoutError,
    HandlerProcessLostError,
    JobFailedError,
    UncertainOutcomeError,
)


@dataclass(frozen=True, slots=True, kw_only=True)
class Failure:
    """An error reduced to what may be stored and what follows from it."""

    note: str
    final: bool = False
    uncertain: bool = False
    retry_after_seconds: float | None = None


def describe(error: BaseException) -> Failure:
    """Classify an error. Text that may hold private data is left out of the note."""
    if isinstance(error, HandlerFailedError):
        failure: Failure = error.failure
        return failure
    name = type(error).__name__
    asked = error if isinstance(error, JobFailedError) else None
    return Failure(
        note=f"{name}: {error}" if isinstance(error, _SAFE_TEXT) else name,
        final=isinstance(error, _PERMANENT) or (asked is not None and not asked.retry),
        uncertain=isinstance(error, UncertainOutcomeError),
        retry_after_seconds=None if asked is None else asked.retry_after_seconds,
    )
