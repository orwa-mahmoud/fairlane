"""Where Kafka is, and which topics to use."""

from collections.abc import Sequence
from dataclasses import dataclass, field
from ssl import SSLContext
from typing import Literal

from fairlane.domain.bridges.brokers import Destination, Queue


@dataclass(frozen=True, slots=True, kw_only=True)
class Kafka:
    """A Kafka cluster and how to sign in to it."""

    servers: Sequence[str]
    """Some brokers of the cluster, such as ``["kafka-1:9092", "kafka-2:9092"]``."""
    tls: SSLContext | bool = False
    """``True`` encrypts and checks certificates as Python does. Give a context for a certificate
    authority or a client certificate of your own."""
    user: str | None = None
    """The user, when the cluster asks for one."""
    password: str | None = field(default=None, repr=False)
    """The password of the user."""
    mechanism: Literal["PLAIN", "SCRAM-SHA-256", "SCRAM-SHA-512"] = "SCRAM-SHA-512"
    """How the user signs in."""


@dataclass(frozen=True, slots=True, kw_only=True)
class KafkaSubscription(Queue):
    """Topics to take records from. Bridges with the same group share the partitions."""

    cluster: Kafka
    """Where Kafka is."""
    topics: Sequence[str]
    """The topics to read."""
    group: str
    """Kafka remembers for each group how far it has read."""


@dataclass(frozen=True, slots=True, kw_only=True)
class KafkaTopic(Destination):
    """A topic that takes events. Events that belong in order go to the same partition."""

    cluster: Kafka
    """Where Kafka is."""
    name: str
    """The name of the topic. It has to exist."""
