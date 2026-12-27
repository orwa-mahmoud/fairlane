"""Opens a connection to RabbitMQ."""

import asyncio
from typing import Final

import aio_pika
from aio_pika.abc import AbstractConnection
from aio_pika.exceptions import AMQPError, ChannelInvalidStateError, DeliveryError

from fairlane.errors import BrokerError, ConfigurationError
from fairlane.infrastructure.brokers.rabbitmq.settings import RabbitMQ

CONNECT_SECONDS: Final = 10
LOST_CONNECTION: Final = (
    AMQPError,
    OSError,
    TimeoutError,
    asyncio.IncompleteReadError,
    ChannelInvalidStateError,
)
"""Errors that mean RabbitMQ is away, or closed the connection or the channel under us."""


def lost_connection(error: object) -> bool:
    """Whether this error means RabbitMQ is away or closed the channel under us."""
    if isinstance(error, DeliveryError):
        return False
    return isinstance(error, LOST_CONNECTION)


def unreachable() -> BrokerError:
    """The error both directions raise when RabbitMQ cannot be reached."""
    return BrokerError(
        "RabbitMQ cannot be reached. Check that it runs, and the host, the user and the "
        "vhost in the URL."
    )


async def connect(server: RabbitMQ) -> AbstractConnection:
    """Connect once. A connection that is lost is not opened again by itself."""
    try:
        return await aio_pika.connect(server.url, ssl_context=server.tls, timeout=CONNECT_SECONDS)
    except ValueError as exc:
        raise ConfigurationError(
            "The RabbitMQ URL cannot be read. Write it like amqps://user:password@host/vhost, with "
            "%40 for an @ in the password, %2F for a / and so on for other signs."
        ) from exc
    except (AMQPError, OSError) as exc:
        raise unreachable() from exc
