"""The options every client of a Kafka cluster needs."""

from ssl import create_default_context
from typing import Any, Final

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


_PROTOCOLS: Final = {
    (False, False): "PLAINTEXT",
    (False, True): "SSL",
    (True, False): "SASL_PLAINTEXT",
    (True, True): "SASL_SSL",
}
"""Kafka's names, by whether a user signs in and whether the connection is encrypted."""
