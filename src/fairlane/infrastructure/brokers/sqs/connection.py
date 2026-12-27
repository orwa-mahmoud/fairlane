"""Opens a client of Amazon SQS."""

from collections.abc import Iterator
from contextlib import AbstractAsyncContextManager, contextmanager
from typing import Any, Final

from aiobotocore.config import AioConfig
from aiobotocore.session import get_session
from botocore.exceptions import (
    BotoCoreError,
    ClientError,
    NoCredentialsError,
    PartialCredentialsError,
)

from fairlane.errors import BrokerError, ConfigurationError
from fairlane.infrastructure.brokers.sqs.settings import Sqs, SqsQueue

LONGEST_POLL_SECONDS: Final = 20
"""How long SQS can wait for a message to arrive."""
MESSAGES_PER_REQUEST: Final = 10
"""The most messages that SQS gives, takes or answers in one request."""
_CONFIG: Final = AioConfig(
    connect_timeout=5,
    read_timeout=LONGEST_POLL_SECONDS + 10,
    retries={"mode": "standard", "total_max_attempts": 2},
)


def connect(service: Sqs) -> AbstractAsyncContextManager[Any]:
    """Return a client. It connects with its first request."""
    client: AbstractAsyncContextManager[Any] = get_session().create_client(
        "sqs", region_name=service.region, endpoint_url=service.endpoint, config=_CONFIG
    )
    return client


class SqsClient:
    """The client for one queue. It opens when it is needed, also after it was closed."""

    def __init__(self, queue: SqsQueue) -> None:
        self._queue = queue
        self._opening: AbstractAsyncContextManager[Any] | None = None
        self._client: Any = None

    async def open(self) -> Any:
        """Return the client that sends requests."""
        if self._client is None:
            opening = connect(self._queue.service)
            with aws_errors(self._queue):
                try:
                    self._client = await opening.__aenter__()
                except ValueError as exc:
                    raise ConfigurationError(
                        "The Amazon SQS endpoint cannot be read. Write it as a URL."
                    ) from exc
            self._opening = opening
        return self._client

    async def close(self) -> None:
        opening, self._opening, self._client = self._opening, None, None
        if opening is not None:
            with aws_errors(self._queue):
                await opening.__aexit__(None, None, None)


@contextmanager
def aws_errors(queue: SqsQueue) -> Iterator[None]:
    """Turn what the AWS client raises into errors of Fairlane."""
    try:
        yield
    except (NoCredentialsError, PartialCredentialsError) as exc:
        raise BrokerError(
            "Amazon SQS found no credentials. They are looked for in the environment, in the "
            "shared AWS files and from the role of the machine."
        ) from exc
    except ClientError as exc:
        code = exc.response["Error"]["Code"]
        raise BrokerError(
            f"Amazon SQS refused the request ({code}) for queue {queue.name!r}. Check the region, "
            "the endpoint, the queue and the rights to use it."
        ) from exc
    except (BotoCoreError, OSError) as exc:
        raise BrokerError(
            "Amazon SQS cannot be reached. Check the region, the endpoint and that the service "
            "answers."
        ) from exc
