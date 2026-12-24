"""What an error means for a job."""

import logging
import unicodedata
from dataclasses import dataclass, field
from datetime import timedelta
from typing import Final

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
    return "".join(
        character
        if character in _LINE_CHARACTERS or unicodedata.category(character) not in ("Cc", "Cs")
        else "\N{REPLACEMENT CHARACTER}"
        for character in text.replace("\r\n", "\n")
    )
