"""Publishes events to NATS JetStream."""

import asyncio
import re
from collections.abc import Sequence
from dataclasses import dataclass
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
"""Shorter than the 30-second bridge wait, so answers that already arrived are still reported."""
MSG_ID: Final = "Nats-Msg-Id"
TOO_LARGE: Final = frozenset({10054, 10097})
"""The stream will never take this message: it or its headers are above the limit."""
DUPLICATE_IN_PROCESS: Final = 10158
"""The same id is being stored now. The next try finds out whether it landed."""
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


@dataclass(frozen=True, slots=True, kw_only=True)
class _Answer:
    """What one publish learned about an event. An event left unmentioned is sent again."""

    id: str
    subject: str
    confirmed: bool = False
    refused: str = ""
    uncovered: BaseException | None = None
    lost: BaseException | None = None


class JetStreamPublisher:
    """Sends events to subjects that a stream covers."""

    def __init__(self, destination: JetStreamSubject) -> None:
        _require_prefix(destination.prefix)
        self._destination = destination
        self._client: Client | None = None

    async def publish(self, events: Sequence[OutgoingEvent]) -> SendReport:
        sending, refused = _split(self._destination.prefix, events)
        if not sending:
            return SendReport(refused=refused)
        answers = await self._send(sending)
        return await self._report(answers, refused)

    async def close(self) -> None:
        await self._drop()

    async def _send(self, sending: Sequence[tuple[OutgoingEvent, str]]) -> list[_Answer]:
        jetstream = await self._jetstream()
        room = asyncio.Semaphore(PUBLISH_AT_ONCE)
        return list(
            await asyncio.gather(
                *[self._publish(jetstream, room, event, subject) for event, subject in sending]
            )
        )

    async def _report(self, answers: Sequence[_Answer], refused: dict[str, str]) -> SendReport:
        confirmed, uncovered, lost = _collect(answers, refused)
        if lost is not None:
            await self._drop()
            if not confirmed and not refused:
                raise BrokerError(_UNREACHABLE) from lost
        if uncovered is not None and not confirmed and _all_uncovered(answers):
            raise BrokerError(
                f"No stream covers the subject {uncovered.subject}. Create a stream that takes "
                f"{self._destination.prefix}.>."
            ) from uncovered.uncovered
        return SendReport(confirmed=confirmed, refused=refused)

    async def _jetstream(self) -> JetStreamContext:
        if self._client is None or not self._client.is_connected:
            await self._drop()
            self._client = await connect(self._destination.server)
        return self._client.jetstream(timeout=ACK_SECONDS)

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
        subject: str,
    ) -> _Answer:
        async with room:
            try:
                await jetstream.publish(
                    subject,
                    event.body,
                    timeout=ACK_SECONDS,
                    headers={**event.headers, MSG_ID: event.id},
                )
            except (NatsError, OSError) as exc:
                return _from_error(event, subject, exc)
            return _Answer(id=event.id, subject=subject, confirmed=True)


def _collect(
    answers: Sequence[_Answer], refused: dict[str, str]
) -> tuple[list[str], _Answer | None, BaseException | None]:
    confirmed: list[str] = []
    uncovered: _Answer | None = None
    lost: BaseException | None = None
    for answer in answers:
        if answer.confirmed:
            confirmed.append(answer.id)
        elif answer.refused:
            refused[answer.id] = answer.refused
        elif answer.uncovered is not None:
            uncovered = answer
        elif answer.lost is not None:
            lost = answer.lost
    return confirmed, uncovered, lost


def _all_uncovered(answers: Sequence[_Answer]) -> bool:
    return bool(answers) and all(answer.uncovered is not None for answer in answers)


def _from_error(event: OutgoingEvent, subject: str, error: BaseException) -> _Answer:
    if isinstance(error, NoStreamResponseError):
        return _Answer(id=event.id, subject=subject, uncovered=error)
    if isinstance(error, MaxPayloadError):
        return _Answer(id=event.id, subject=subject, refused=_TOO_LARGE_FOR_NATS)
    if isinstance(error, BadSubjectError):
        return _Answer(id=event.id, subject=subject, refused=_CANNOT_BE_A_SUBJECT)
    if isinstance(error, APIError):
        return _from_api(event, subject, error)
    return _Answer(id=event.id, subject=subject, lost=error)


def _from_api(event: OutgoingEvent, subject: str, error: APIError) -> _Answer:
    if error.err_code in TOO_LARGE:
        return _Answer(id=event.id, subject=subject, refused=_TOO_LARGE_FOR_STREAM)
    if error.err_code is None:
        return _Answer(id=event.id, subject=subject, lost=error)
    if error.err_code == DUPLICATE_IN_PROCESS:
        return _Answer(id=event.id, subject=subject)
    # A full stream, a store that is busy, and a timeout all come again.
    return _Answer(id=event.id, subject=subject)


def _split(
    prefix: str, events: Sequence[OutgoingEvent]
) -> tuple[list[tuple[OutgoingEvent, str]], dict[str, str]]:
    sending: list[tuple[OutgoingEvent, str]] = []
    refused: dict[str, str] = {}
    for event in events:
        subject = _subject(prefix, event.name)
        if subject is None:
            refused[event.id] = _CANNOT_BE_A_SUBJECT
        else:
            sending.append((event, subject))
    return sending, refused


def _subject(prefix: str, name: str) -> str | None:
    subject = f"{prefix}.{name}"
    return subject if _is_subject(subject) else None


def _require_prefix(prefix: str) -> None:
    if not _is_subject(prefix):
        raise ConfigurationError(
            "The prefix of a JetStream destination must be a NATS subject without wildcards, "
            "such as 'jobs'."
        )


def _is_subject(subject: str) -> bool:
    return _SUBJECT.fullmatch(subject) is not None
