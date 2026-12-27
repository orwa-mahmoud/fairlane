"""Publishes events to NATS JetStream."""

import asyncio
import re
from collections.abc import Sequence
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Final

from nats.errors import BadSubjectError, MaxPayloadError
from nats.errors import Error as NatsError
from nats.js.client import JetStreamContext
from nats.js.errors import APIError, NoStreamResponseError

from fairlane.domain.bridges.brokers import OutgoingEvent, SendReport
from fairlane.errors import BrokerError, ConfigurationError
from fairlane.infrastructure.brokers.jetstream.connection import connect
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
_UNREACHABLE: Final = "NATS cannot be reached. Check that it runs, its address and how to sign in."
_NO_ANSWER: Final = (
    "NATS did not confirm the events in time. Check that it runs and that a stream covers "
    "the subjects."
)


@dataclass(slots=True)
class _Answers:
    """What NATS said about the events of one call."""

    confirmed: list[str] = field(default_factory=list)
    refused: dict[str, str] = field(default_factory=dict)
    uncovered: NoStreamResponseError | None = None
    uncovered_subject: str = ""
    lost: Exception | None = None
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
        timed_out: TimeoutError | None = None
        limit = asyncio.timeout(ACK_SECONDS)
        try:
            async with limit:
                await self._send(events, answers)
        except TimeoutError as exc:
            # nats-py's timeout is a TimeoutError too; only this call's limit is ours to keep.
            if not limit.expired():
                raise
            timed_out = exc
        return await self._report(answers, timed_out)

    async def close(self) -> None:
        await self._drop()

    async def _send(self, events: Sequence[OutgoingEvent], answers: _Answers) -> None:
        if not events:
            return
        if not any(_is_subject(f"{self._destination.prefix}.{event.name}") for event in events):
            for event in events:
                answers.refused[event.id] = _CANNOT_BE_A_SUBJECT
            return
        jetstream = await self._jetstream()
        room = asyncio.Semaphore(PUBLISH_AT_ONCE)
        async with asyncio.TaskGroup() as group:
            for event in events:
                group.create_task(self._publish(jetstream, room, event, answers))

    async def _report(self, answers: _Answers, timed_out: TimeoutError | None) -> SendReport:
        if answers.lost is not None:
            await self._drop()
        if answers.confirmed or answers.refused or answers.waiting:
            return SendReport(confirmed=answers.confirmed, refused=answers.refused)
        if answers.lost is not None:
            raise BrokerError(_UNREACHABLE) from answers.lost
        if answers.uncovered is not None:
            raise BrokerError(
                f"No stream covers the subject {answers.uncovered_subject}. Create a stream that "
                f"takes {self._destination.prefix}.>."
            ) from answers.uncovered
        if timed_out is not None:
            await self._drop()
            raise BrokerError(_NO_ANSWER) from timed_out
        return SendReport()

    async def _jetstream(self) -> JetStreamContext:
        if self._client is None or not self._client.is_connected:
            await self._drop()
            self._client = await connect(self._destination.server)
        return self._client.jetstream()

    async def _drop(self) -> None:
        client = self._client
        self._client = None
        if client is not None:
            await client.close()

    async def _publish(
        self,
        jetstream: JetStreamContext,
        room: asyncio.Semaphore,
        event: OutgoingEvent,
        answers: _Answers,
    ) -> None:
        subject = f"{self._destination.prefix}.{event.name}"
        if not _is_subject(subject):
            answers.refused[event.id] = _CANNOT_BE_A_SUBJECT
            return
        async with room:
            try:
                await jetstream.publish(
                    subject,
                    event.body,
                    timeout=ACK_SECONDS,
                    headers={**event.headers, MSG_ID: event.id},
                )
            except MaxPayloadError:
                answers.refused[event.id] = _TOO_LARGE_FOR_NATS
            except BadSubjectError:
                answers.refused[event.id] = _CANNOT_BE_A_SUBJECT
            except NoStreamResponseError as exc:
                answers.uncovered = exc
                answers.uncovered_subject = subject
            except APIError as exc:
                if exc.err_code in TOO_LARGE:
                    answers.refused[event.id] = _TOO_LARGE_FOR_STREAM
                else:
                    answers.waiting = True
            except (NatsError, OSError) as exc:
                answers.lost = exc
            else:
                answers.confirmed.append(event.id)


def _require_prefix(prefix: str) -> None:
    if not _is_subject(prefix):
        raise ConfigurationError(
            "The prefix of a JetStream destination must be a NATS subject without wildcards, "
            "such as 'jobs'."
        )


def _is_subject(subject: str) -> bool:
    return _SUBJECT.fullmatch(subject) is not None
