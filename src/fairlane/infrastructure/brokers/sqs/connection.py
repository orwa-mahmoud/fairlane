"""Opens a client of Amazon SQS."""

from collections.abc import Iterator
from contextlib import AbstractAsyncContextManager, contextmanager
from typing import Any, Final
from urllib.parse import urlsplit

from aiobotocore.config import AioConfig
from aiobotocore.session import get_session
from botocore.exceptions import (
    BotoCoreError,
    ClientError,
    ConnectTimeoutError,
    EndpointConnectionError,
    HTTPClientError,
    NoCredentialsError,
    PartialCredentialsError,
    ProxyConnectionError,
    SSLError,
)

from fairlane.errors import BrokerError, ConfigurationError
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
    client: AbstractAsyncContextManager[Any] = get_session().create_client(
        "sqs", region_name=service.region, endpoint_url=service.endpoint, config=_CONFIG
    )
    return client


def queue_name(url: str) -> str:
    """Return the name at the end of a queue URL."""
    return urlsplit(url).path.rstrip("/").rsplit("/", 1)[-1]


@contextmanager
def aws_errors(*, queue: str | None = None) -> Iterator[None]:
    """Turn what the AWS client raises into errors of Fairlane."""
    refused = f"queue {queue!r}" if queue else "the queue"
    try:
        yield
    except ValueError as exc:
        raise ConfigurationError(_UNREADABLE_ENDPOINT) from exc
    except (NoCredentialsError, PartialCredentialsError) as exc:
        raise BrokerError(_NO_CREDENTIALS) from exc
    except ClientError as exc:
        code = exc.response["Error"]["Code"]
        raise BrokerError(
            f"Amazon SQS refused the request ({code}) for {refused}. Check the region, the "
            "endpoint, the queue and the rights to use it."
        ) from exc
    except (
        BotoCoreError,
        EndpointConnectionError,
        ConnectTimeoutError,
        HTTPClientError,
        ProxyConnectionError,
        SSLError,
        OSError,
    ) as exc:
        raise BrokerError(_AWAY) from exc
