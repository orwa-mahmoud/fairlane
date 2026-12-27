"""Opens a connection to RabbitMQ."""

import asyncio
from contextlib import suppress
from typing import Final

import aio_pika
from aio_pika.abc import AbstractConnection
from aio_pika.exceptions import AMQPError, ChannelInvalidStateError

from fairlane.errors import BrokerError, ConfigurationError
from fairlane.infrastructure.brokers.rabbitmq.settings import RabbitMQ

CONNECT_SECONDS: Final = 10
CLOSE_SECONDS: Final = 5.0
"""How long RabbitMQ may take to answer a close. A silent server must not hold the bridge."""
LOST_CONNECTION: Final = (
    AMQPError,
    OSError,
    TimeoutError,
    asyncio.IncompleteReadError,
    ChannelInvalidStateError,
)
"""Errors that mean RabbitMQ is away, or closed the connection or the channel under us."""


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


async def leave(connection: AbstractConnection | None) -> None:
    """Close a connection. RabbitMQ puts back what was not acknowledged, answer or not."""
    if connection is None or connection.is_closed:
        return
    with suppress(*LOST_CONNECTION, RuntimeError):
        async with asyncio.timeout(CLOSE_SECONDS):
            await connection.close()
