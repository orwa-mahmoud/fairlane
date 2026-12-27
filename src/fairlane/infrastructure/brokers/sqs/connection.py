"""Opens a client of Amazon SQS."""

from collections.abc import Awaitable, Callable
from contextlib import AbstractAsyncContextManager
from inspect import isawaitable
from typing import Any, Final

from aiobotocore.config import AioConfig
from aiobotocore.session import get_session
from botocore.exceptions import (
    BotoCoreError,
    ClientError,
    NoCredentialsError,
    ParamValidationError,
    PartialCredentialsError,
)

from fairlane.errors import BrokerError, ConfigurationError, FairlaneError
from fairlane.infrastructure.brokers.sqs.settings import Sqs

LONGEST_POLL_SECONDS: Final = 20
"""How long SQS can wait for a message to arrive."""
_CONFIG: Final = AioConfig(
    connect_timeout=5,
    read_timeout=LONGEST_POLL_SECONDS + 10,
    retries={"mode": "standard", "total_max_attempts": 2},
)
_UNREADABLE_ENDPOINT: Final = "The Amazon SQS endpoint cannot be read. Write it as a URL."
_NO_CREDENTIALS: Final = (
    "Amazon SQS found no credentials. They are looked for in the environment, in the shared "
    "AWS files and from the role of the machine."
)
_AWAY: Final = (
    "Amazon SQS cannot be reached. Check the region, the endpoint and that the service answers."
)


def connect(service: Sqs) -> AbstractAsyncContextManager[Any]:
    """Return a client. It connects with its first request."""
    try:
        raw = get_session().create_client(
            "sqs", region_name=service.region, endpoint_url=service.endpoint, config=_CONFIG
        )
    except ValueError as exc:
        raise ConfigurationError(_UNREADABLE_ENDPOINT) from exc
    opened: AbstractAsyncContextManager[Any] = _Opened(raw)
    return opened


def failure_code(error: BaseException) -> str:
    """Return the code AWS gave, or empty text when the error has none."""
    cause = error.__cause__ if error.__cause__ is not None else error
    if not isinstance(cause, ClientError):
        return ""
    code = str(cause.response.get("Error", {}).get("Code") or "")
    return code.rsplit(".", 1)[-1]


class _Opened:
    """Enters the client of aiobotocore and turns its errors into Fairlane's."""

    def __init__(self, raw: Any) -> None:
        self._raw = raw
        self._entered = False

    async def __aenter__(self) -> Any:
        try:
            inner = await self._raw.__aenter__()
        except ValueError as exc:
            raise ConfigurationError(_UNREADABLE_ENDPOINT) from exc
        except ParamValidationError:
            raise
        except (BotoCoreError, ClientError, OSError) as exc:
            raise _translated(exc) from exc
        self._entered = True
        return _Client(inner)

    async def __aexit__(self, *exc: object) -> None:
        if not self._entered:
            return
        self._entered = False
        try:
            await self._raw.__aexit__(*exc)
        except ParamValidationError:
            raise
        except (BotoCoreError, ClientError, OSError) as err:
            raise _translated(err) from err


class _Client:
    """The SQS client, with every call translated at this border."""

    def __init__(self, inner: Any) -> None:
        object.__setattr__(self, "_inner", inner)

    def __getattr__(self, name: str) -> Any:
        value = getattr(self._inner, name)
        return _called(value) if callable(value) else value

    def __setattr__(self, name: str, value: Any) -> None:
        if callable(value):
            value = _called(value)
        object.__setattr__(self, name, value)


def _called(call: Callable[..., Any]) -> Callable[..., Awaitable[Any]]:
    async def wrapped(*args: Any, **kwargs: Any) -> Any:
        try:
            result = call(*args, **kwargs)
            if isawaitable(result):
                result = await result
        except ParamValidationError:
            raise
        except (BotoCoreError, ClientError, OSError) as exc:
            raise _translated(exc) from exc
        else:
            return result

    return wrapped


def _translated(exc: BaseException) -> FairlaneError:
    if isinstance(exc, (NoCredentialsError, PartialCredentialsError)):
        return BrokerError(_NO_CREDENTIALS)
    if isinstance(exc, ClientError):
        code = failure_code(exc) or "unknown"
        return BrokerError(
            f"Amazon SQS refused the request ({code}). Check the region, the endpoint, the "
            "queue and the rights to use it."
        )
    return BrokerError(_AWAY)
