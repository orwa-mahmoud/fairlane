"""The options every client of a Kafka cluster needs, and the errors both directions share."""

from ssl import create_default_context
from typing import Any, Final

from aiokafka.errors import (
    AuthenticationFailedError,
    GroupAuthorizationFailedError,
    InvalidTopicError,
    TopicAuthorizationFailedError,
    UnknownTopicOrPartitionError,
)

from fairlane.errors import BrokerError
from fairlane.infrastructure.brokers.kafka.settings import Kafka

REQUEST_MILLISECONDS: Final = 10_000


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


def kafka_error(error: BaseException, *topics: str) -> BrokerError:
    """Return the error that both directions raise when Kafka cannot be used."""
    names = " or ".join(repr(topic) for topic in topics)
    if isinstance(error, AuthenticationFailedError):
        text = "Kafka refused the sign-in. Check the user, the password and the mechanism."
    elif isinstance(error, TopicAuthorizationFailedError):
        text = f"Kafka refused access to topic {names}. Give this user the right to use it."
    elif isinstance(error, GroupAuthorizationFailedError):
        text = "Kafka refused access to the consumer group. Give this user the right to read as it."
    elif isinstance(error, UnknownTopicOrPartitionError | InvalidTopicError):
        text = f"Kafka has no topic {names}. Create it, or check the name."
    else:
        text = "Kafka cannot be reached. Check that the cluster runs and its addresses."
    return BrokerError(text)


_PROTOCOLS: Final = {
    (False, False): "PLAINTEXT",
    (False, True): "SSL",
    (True, False): "SASL_PLAINTEXT",
    (True, True): "SASL_SSL",
}
"""Kafka's names, by whether a user signs in and whether the connection is encrypted."""
