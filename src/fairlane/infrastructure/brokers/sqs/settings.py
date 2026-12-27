"""Where Amazon SQS is, and which queue to use."""

from dataclasses import dataclass

from fairlane.domain.bridges.brokers import Destination, Queue


@dataclass(frozen=True, slots=True, kw_only=True)
class Sqs:
    """A region of Amazon SQS.

    Credentials are found as the AWS tools find them: in the environment, in the shared files or
    from the role of the machine.
    """

    region: str
    """Such as ``eu-west-1``."""
    endpoint: str | None = None
    """The URL of a private endpoint or of a simulator."""


@dataclass(frozen=True, slots=True, kw_only=True)
class SqsQueue(Queue, Destination):
    """A standard or FIFO queue, to take messages from or to send events to."""

    service: Sqs
    """The region the queue is in."""
    url: str
    """The URL of the queue. That of a FIFO queue ends in ``.fifo``."""

    @property
    def name(self) -> str:
        """The name at the end of the URL."""
        return self.url.rstrip("/").rsplit("/", 1)[-1]

    @property
    def is_fifo(self) -> bool:
        """Tell whether the queue keeps an order."""
        return self.url.endswith(".fifo")
