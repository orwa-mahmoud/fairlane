"""The options every client of a Kafka cluster needs, and the errors both directions share."""

from ssl import create_default_context
from typing import Any, Final

from aiokafka.errors import (
    InvalidTopicError,
    TopicAuthorizationFailedError,
    UnknownTopicOrPartitionError,
)

from fairlane.errors import BrokerError
from fairlane.infrastructure.brokers.kafka.settings import Kafka

REQUEST_MILLISECONDS: Final = 10_000
_MISSING: Final = (UnknownTopicOrPartitionError, InvalidTopicError)


def client_options(cluster: Kafka) -> dict[str, Any]:
    """Return how a consumer or a producer reaches the cluster."""
    options: dict[str, Any] = {
        "bootstrap_servers": list(cluster.servers),
        "client_id": "fairlane",
        "request_timeout_ms": REQUEST_MILLISECONDS,
    }
    if cluster.tls:
        given = cluster.tls
        options["ssl_context"] = create_default_context() if given is True else given
    if cluster.user is not None:
        options["sasl_mechanism"] = cluster.mechanism
        options["sasl_plain_username"] = cluster.user
        options["sasl_plain_password"] = cluster.password
    options["security_protocol"] = _PROTOCOLS[cluster.user is not None, bool(cluster.tls)]
    return options


def kafka_error(topic: str, error: BaseException) -> BrokerError:
    """Return the error both directions raise when Kafka cannot use this topic."""
    if isinstance(error, TopicAuthorizationFailedError):
        text = f"Kafka refused access to topic {topic!r}. Check that this user may use that topic."
    elif isinstance(error, _MISSING):
        text = f"Kafka has no topic {topic!r}. Create it, or check the name."
    else:
        text = (
            f"Kafka cannot use topic {topic!r}. "
            "Check that the cluster runs, its address and how to sign in."
        )
    return BrokerError(text)


_PROTOCOLS: Final = {
    (False, False): "PLAINTEXT",
    (False, True): "SSL",
    (True, False): "SASL_PLAINTEXT",
    (True, True): "SASL_SSL",
}
"""Kafka's names, by whether a user signs in and whether the connection is encrypted."""
