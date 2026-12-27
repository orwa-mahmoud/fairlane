"""Where RabbitMQ is, and which queue or exchange to use."""

from collections.abc import Sequence
from dataclasses import dataclass, field
from ssl import SSLContext

from fairlane.domain.bridges.brokers import Destination, Queue


@dataclass(frozen=True, slots=True, kw_only=True)
class RabbitMQ:
    """A RabbitMQ server and how to sign in to it."""

    url: str = field(repr=False)
    """Such as ``amqps://user:password@host/vhost``. Use ``amqps`` outside your own network."""
    tls: SSLContext | None = None
    """For a certificate authority or a client certificate of your own."""


@dataclass(frozen=True, slots=True, kw_only=True)
class RabbitBinding:
    """How messages get from an exchange into a queue."""

    exchange: str
    """A topic exchange."""
    routing_keys: Sequence[str]
    """Such as ``order.paid`` or ``order.*``."""


@dataclass(frozen=True, slots=True, kw_only=True)
class RabbitQueue(Queue):
    """A durable queue to take messages from."""

    server: RabbitMQ
    """Where RabbitMQ is."""
    name: str
    """The name of the queue."""
    create: RabbitBinding | None = None
    """Give it to have the queue, its exchange and the binding made when they are missing. Without
    it the queue has to exist, and the user needs no right to change anything."""


@dataclass(frozen=True, slots=True, kw_only=True)
class RabbitExchange(Destination):
    """An exchange that takes events. The routing key is the name of the event."""

    server: RabbitMQ
    """Where RabbitMQ is."""
    name: str
    """The name of the exchange."""
    create: bool = False
    """Make a durable topic exchange when it is missing."""
