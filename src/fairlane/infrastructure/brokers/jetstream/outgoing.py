"""Publishes events to NATS JetStream."""

import asyncio
from collections.abc import Sequence
from typing import TYPE_CHECKING, Final

from nats.errors import BadSubjectError, MaxPayloadError
from nats.errors import Error as NatsError
from nats.errors import TimeoutError as NatsTimeoutError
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
ACK_SECONDS: Final = 30.0
"""How long one publish may wait for its acknowledgement, matching the sender."""
MSG_ID: Final = "Nats-Msg-Id"
TOO_LARGE: Final = frozenset({10054, 10097})
"""The stream will never take this message: it or its headers are above the limit."""
DUPLICATE_IN_PROCESS: Final = 10158
"""The same id is being stored now. The next try finds out whether it landed."""
_WHITESPACE: Final = frozenset(" \t\r\n")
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
        outcomes = await self._send(sending)
        return await self._report(outcomes, refused)

    async def close(self) -> None:
        await self._drop()

    async def _send(
        self, sending: Sequence[tuple[OutgoingEvent, str]]
    ) -> list[tuple[OutgoingEvent, str, str, str, BaseException | None]]:
        jetstream = await self._jetstream()
        room = asyncio.Semaphore(PUBLISH_AT_ONCE)
        return list(
            await asyncio.gather(
                *[self._publish(jetstream, room, event, subject) for event, subject in sending]
            )
        )

    async def _report(
        self,
        outcomes: Sequence[tuple[OutgoingEvent, str, str, str, BaseException | None]],
        refused: dict[str, str],
    ) -> SendReport:
        confirmed: list[str] = []
        missing: tuple[str, BaseException] | None = None
        lost: BaseException | None = None
        for event, subject, outcome, reason, cause in outcomes:
            match outcome:
                case "confirmed":
                    confirmed.append(event.id)
                case "refused":
                    refused[event.id] = reason
                case "missing" if cause is not None:
                    missing = subject, cause
                case "lost" if cause is not None:
                    lost = cause
        if lost is not None:
            await self._drop()
            if not confirmed and not refused:
                raise BrokerError(
                    "NATS cannot be reached. Check that it runs, its address and how to sign in."
                ) from lost
        if missing is not None:
            subject, cause = missing
            raise BrokerError(
                f"No stream covers the subject {subject}. Create a stream that takes "
                f"{self._destination.prefix}.>."
            ) from cause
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
    ) -> tuple[OutgoingEvent, str, str, str, BaseException | None]:
        async with room:
            try:
                await jetstream.publish(
                    subject,
                    event.body,
                    timeout=ACK_SECONDS,
                    headers={**event.headers, MSG_ID: event.id},
                )
            except NoStreamResponseError as exc:
                return event, subject, "missing", "", exc
            except (MaxPayloadError, BadSubjectError) as exc:
                reason = (
                    _TOO_LARGE_FOR_NATS
                    if isinstance(exc, MaxPayloadError)
                    else _CANNOT_BE_A_SUBJECT
                )
                return event, subject, "refused", reason, None
            except APIError as exc:
                outcome, reason = _api_outcome(exc)
                cause = exc if outcome in {"missing", "lost"} else None
                return event, subject, outcome, reason, cause
            except (NatsTimeoutError, NatsError, OSError) as exc:
                return event, subject, "lost", "", exc
            return event, subject, "confirmed", "", None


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


def _api_outcome(error: APIError) -> tuple[str, str]:
    if error.err_code in TOO_LARGE:
        return "refused", _TOO_LARGE_FOR_STREAM
    if error.err_code == DUPLICATE_IN_PROCESS:
        return "retry", ""
    if error.err_code is None:
        return "lost", ""
    # A full stream, a store that is busy, and a timeout all come again.
    return "retry", ""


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
    if not subject or subject[0] == "." or subject[-1] == ".":
        return False
    if any(character in _WHITESPACE or character in "*>" for character in subject):
        return False
    return all(bool(token) for token in subject.split("."))
