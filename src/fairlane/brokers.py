"""The queues and destinations of every broker, for the ``intakes`` and ``publish_to`` of a bridge.

Importing this needs no broker's client package. A ``Bridge`` names the extra it misses when it
starts.
"""

from fairlane.infrastructure.brokers.jetstream.settings import (
    JetStreamConsumer,
    JetStreamSubject,
    Nats,
)
from fairlane.infrastructure.brokers.kafka.settings import Kafka, KafkaSubscription, KafkaTopic
from fairlane.infrastructure.brokers.memory.settings import MemoryBroker, MemoryQueue, MemoryTopic
from fairlane.infrastructure.brokers.rabbitmq.settings import (
    RabbitBinding,
    RabbitExchange,
    RabbitMQ,
    RabbitQueue,
)
from fairlane.infrastructure.brokers.sqs.settings import Sqs, SqsQueue

__all__ = [
    "JetStreamConsumer",
    "JetStreamSubject",
    "Kafka",
    "KafkaSubscription",
    "KafkaTopic",
    "MemoryBroker",
    "MemoryQueue",
    "MemoryTopic",
    "Nats",
    "RabbitBinding",
    "RabbitExchange",
    "RabbitMQ",
    "RabbitQueue",
    "Sqs",
    "SqsQueue",
]
