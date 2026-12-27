"""Opens the adapter that belongs to a broker's settings."""

from fairlane.bootstrap.backends import KAFKA_DRIVER, NATS_DRIVER, RABBITMQ_DRIVER, SQS_DRIVER
from fairlane.domain.bridges.brokers import (
    Destination,
    EventPublisher,
    IncomingMessages,
    Queue,
)
from fairlane.errors import ConfigurationError
from fairlane.infrastructure.brokers.jetstream.settings import JetStreamConsumer, JetStreamSubject
from fairlane.infrastructure.brokers.kafka.settings import KafkaSubscription, KafkaTopic
from fairlane.infrastructure.brokers.memory.settings import MemoryQueue, MemoryTopic
from fairlane.infrastructure.brokers.rabbitmq.settings import RabbitExchange, RabbitQueue
from fairlane.infrastructure.brokers.sqs.settings import SqsQueue


def open_queue(queue: Queue) -> IncomingMessages:
    """Build the adapter that takes messages, without connecting, or name the extra it needs."""
    match queue:
        case MemoryQueue():
            from fairlane.infrastructure.brokers.memory.incoming import MemoryMessages

            return MemoryMessages(queue)
        case SqsQueue():
            SQS_DRIVER.load()
            from fairlane.infrastructure.brokers.sqs.incoming import SqsMessages

            return SqsMessages(queue)
        case JetStreamConsumer():
            NATS_DRIVER.load()
            from fairlane.infrastructure.brokers.jetstream.incoming import JetStreamMessages

            return JetStreamMessages(queue)
        case RabbitQueue():
            RABBITMQ_DRIVER.load()
            from fairlane.infrastructure.brokers.rabbitmq.incoming import RabbitMessages

            return RabbitMessages(queue)
        case KafkaSubscription():
            KAFKA_DRIVER.load()
            from fairlane.infrastructure.brokers.kafka.incoming import KafkaMessages

            return KafkaMessages(queue)
        case _:
            raise _unknown(queue)


def open_destination(destination: Destination) -> EventPublisher:
    """Build the adapter that publishes, without connecting, or name the extra it needs."""
    match destination:
        case MemoryTopic():
            from fairlane.infrastructure.brokers.memory.outgoing import MemoryPublisher

            return MemoryPublisher(destination)
        case KafkaTopic():
            KAFKA_DRIVER.load()
            from fairlane.infrastructure.brokers.kafka.outgoing import KafkaPublisher

            return KafkaPublisher(destination)
        case SqsQueue():
            SQS_DRIVER.load()
            from fairlane.infrastructure.brokers.sqs.outgoing import SqsPublisher

            return SqsPublisher(destination)
        case JetStreamSubject():
            NATS_DRIVER.load()
            from fairlane.infrastructure.brokers.jetstream.outgoing import JetStreamPublisher

            return JetStreamPublisher(destination)
        case RabbitExchange():
            RABBITMQ_DRIVER.load()
            from fairlane.infrastructure.brokers.rabbitmq.outgoing import RabbitPublisher

            return RabbitPublisher(destination)
        case _:
            raise _unknown(destination)


def _unknown(settings: object) -> ConfigurationError:
    name = type(settings).__name__
    return ConfigurationError(f"{name} does not name a queue or a destination of a known broker.")
