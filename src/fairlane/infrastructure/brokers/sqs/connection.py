"""Opens a client of Amazon SQS."""

from contextlib import AbstractAsyncContextManager
from typing import Any, Final

from aiobotocore.config import AioConfig
from aiobotocore.session import get_session

from fairlane.infrastructure.brokers.sqs.settings import Sqs

LONGEST_POLL_SECONDS: Final = 20
"""How long SQS can wait for a message to arrive."""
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
