"""Where NATS is, and which stream to use."""

from collections.abc import Sequence
from dataclasses import dataclass, field
from os import PathLike
from ssl import SSLContext

from fairlane.domain.bridges.brokers import Destination, Queue


@dataclass(frozen=True, slots=True, kw_only=True)
class Nats:
    """NATS servers with JetStream and how to sign in to them."""

    servers: Sequence[str]
    """Such as ``["tls://nats-1:4222", "tls://nats-2:4222"]``."""
    credentials: str | PathLike[str] | None = None
    """The path of a ``.creds`` file. Reading it needs the package ``nats-py[nkeys]``."""
    user: str | None = None
    """The user, when the servers ask for one."""
    password: str | None = field(default=None, repr=False)
    """The password of the user."""
    token: str | None = field(default=None, repr=False)
    """A token, when the servers ask for that instead."""
    tls: SSLContext | None = None
    """For a certificate authority or a client certificate of your own."""


@dataclass(frozen=True, slots=True, kw_only=True)
class JetStreamConsumer(Queue):
    """A durable pull consumer. Bridges with the same one share its messages."""

    server: Nats
    """Where NATS is."""
    stream: str
    """The stream that holds the messages."""
    name: str
    """The durable name of the consumer."""
    create_for: Sequence[str] = ()
    """The subjects of the consumer to make when it is missing, such as ``["orders.>"]``. Without
    it the consumer has to exist. The stream always has to."""


@dataclass(frozen=True, slots=True, kw_only=True)
class JetStreamSubject(Destination):
    """Subjects that take events. A stream has to cover them."""

    server: Nats
    """Where NATS is."""
    prefix: str
    """The subject is this and the name of the event, such as ``jobs.export.succeeded``."""
