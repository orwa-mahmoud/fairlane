"""Publishes events to NATS JetStream."""

import asyncio
import re
from collections.abc import Sequence
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Final

from nats.errors import Error as NatsError
from nats.errors import MaxPayloadError
from nats.js.client import JetStreamContext
from nats.js.errors import APIError, NoStreamResponseError

from fairlane.domain.bridges.brokers import OutgoingEvent, SendReport
from fairlane.errors import BrokerError, ConfigurationError
from fairlane.infrastructure.brokers.jetstream.connection import connect, unreachable
from fairlane.infrastructure.brokers.jetstream.settings import JetStreamSubject

if TYPE_CHECKING:
    from nats.aio.client import Client

PUBLISH_AT_ONCE: Final = 32
"""How many events wait for a stream acknowledgement at the same time."""
ACK_SECONDS: Final = 25.0
"""Whole-call wait, shorter than the bridge's 30 seconds, so arrived answers are kept."""
MSG_ID: Final = "Nats-Msg-Id"
TOO_LARGE: Final = frozenset({10054, 10097})
"""The stream will never take this message: it or its headers are above the limit."""
# A subject to publish to is one or more tokens with no dots, whitespace or wildcards.
_SUBJECT: Final = re.compile(r"[^\s.*>]+(?:\.[^\s.*>]+)*")
_CANNOT_BE_A_SUBJECT: Final = (
    "The name of the event cannot be a NATS subject. Use letters, digits, "
    "dots, dashes and underscores, without spaces, '*' or '>'."
)
_TOO_LARGE_FOR_NATS: Final = (
    "The event is larger than NATS allows. Store large data elsewhere and pass a reference to it."
)
_TOO_LARGE_FOR_STREAM: Final = (
    "The event is larger than the stream allows. Store large data elsewhere and "
    "pass a reference to it."
)
_NO_ANSWER: Final = (
    "NATS did not confirm the events in time. Check that it runs and that a stream covers "
    "the subjects."
)


@dataclass(slots=True)
class _Answers:
    """What NATS said about the events of one call."""

    confirmed: list[str] = field(default_factory=list)
    refused: dict[str, str] = field(default_factory=dict)
    problem: BrokerError | None = None
    """Why an event got no answer, for when none of them got one."""
    waiting: bool = False
    """NATS answered, and the event comes again."""


class JetStreamPublisher:
    """Sends events to subjects that a stream covers."""

    def __init__(self, destination: JetStreamSubject) -> None:
        _require_prefix(destination.prefix)
        self._destination = destination
        self._client: Client | None = None

    async def publish(self, events: Sequence[OutgoingEvent]) -> SendReport:
        answers = _Answers()
        try:
            async with asyncio.timeout(ACK_SECONDS) as limit:
                await self._send(events, answers)
        except TimeoutError:
            if not limit.expired():
                raise
            answers.problem = answers.problem or BrokerError(_NO_ANSWER)
        if self._client is not None and not self._client.is_connected:
            await self.close()
        if answers.confirmed or answers.refused or answers.waiting or answers.problem is None:
            return SendReport(confirmed=answers.confirmed, refused=answers.refused)
        raise answers.problem

    async def close(self) -> None:
        client, self._client = self._client, None
        if client is not None:
            await client.close()

    async def _send(self, events: Sequence[OutgoingEvent], answers: _Answers) -> None:
        ready = []
        for event in events:
            if _is_subject(self._subject(event)):
                ready.append(event)
            else:
                answers.refused[event.id] = _CANNOT_BE_A_SUBJECT
        if not ready:
            return
        if self._client is None:
            self._client = await connect(self._destination.server)
        jetstream = self._client.jetstream()
        at_once = asyncio.Semaphore(PUBLISH_AT_ONCE)

        async def send(event: OutgoingEvent) -> None:
            async with at_once:
                await self._publish(jetstream, event, answers)

        async with asyncio.TaskGroup() as group:
            for event in ready:
                group.create_task(send(event))

    async def _publish(
        self, jetstream: JetStreamContext, event: OutgoingEvent, answers: _Answers
    ) -> None:
        """Send one event and note what became of it."""
        subject = self._subject(event)
        try:
            await jetstream.publish(
                subject,
                event.body,
                timeout=ACK_SECONDS,
                headers={**event.headers, MSG_ID: event.id},
            )
        except MaxPayloadError:
            answers.refused[event.id] = _TOO_LARGE_FOR_NATS
        except NoStreamResponseError as exc:
            answers.problem = BrokerError(
                f"No stream covers the subject {subject}. Create a stream that takes "
                f"{self._destination.prefix}.>."
            )
            answers.problem.__cause__ = exc
        except APIError as exc:
            if exc.err_code in TOO_LARGE:
                answers.refused[event.id] = _TOO_LARGE_FOR_STREAM
            else:
                answers.waiting = True
        except (NatsError, OSError) as exc:
            answers.problem = unreachable()
            answers.problem.__cause__ = exc
        else:
            answers.confirmed.append(event.id)

    def _subject(self, event: OutgoingEvent) -> str:
        return f"{self._destination.prefix}.{event.name}"


def _require_prefix(prefix: str) -> None:
    if not _is_subject(prefix):
        raise ConfigurationError(
            "The prefix of a JetStream destination must be a NATS subject without wildcards, "
            "such as 'jobs'."
        )


def _is_subject(subject: str) -> bool:
    return _SUBJECT.fullmatch(subject) is not None
