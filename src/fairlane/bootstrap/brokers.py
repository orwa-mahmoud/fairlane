"""Opens the adapter that belongs to a broker's settings."""

from fairlane.domain.bridges.brokers import (
    Destination,
    EventPublisher,
    IncomingMessages,
    Queue,
)
from fairlane.errors import ConfigurationError
from fairlane.infrastructure.brokers.jetstream.settings import JetStreamConsumer
from fairlane.infrastructure.brokers.memory.settings import MemoryQueue, MemoryTopic


def open_queue(queue: Queue) -> IncomingMessages:
    """Build the adapter that takes messages, without connecting, or name the extra it needs."""
    match queue:
        case MemoryQueue():
            from fairlane.infrastructure.brokers.memory.incoming import MemoryMessages

            return MemoryMessages(queue)
        case JetStreamConsumer():
            from fairlane.bootstrap.backends import NATS_DRIVER
            from fairlane.infrastructure.brokers.jetstream.incoming import JetStreamMessages

            NATS_DRIVER.load()
            return JetStreamMessages(queue)
        case _:
            raise _unknown(queue)


def open_destination(destination: Destination) -> EventPublisher:
    """Build the adapter that publishes, without connecting, or name the extra it needs."""
    match destination:
        case MemoryTopic():
            from fairlane.infrastructure.brokers.memory.outgoing import MemoryPublisher

            return MemoryPublisher(destination)
        case _:
            raise _unknown(destination)


def _unknown(settings: object) -> ConfigurationError:
    name = type(settings).__name__
    return ConfigurationError(f"{name} does not name a queue or a destination of a known broker.")
