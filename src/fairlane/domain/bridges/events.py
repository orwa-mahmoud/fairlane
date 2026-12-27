"""What others are told when a job has ended."""

import json
from collections.abc import Collection, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime
from enum import StrEnum
from typing import Protocol

from fairlane.domain.bridges.brokers import OutgoingEvent
from fairlane.domain.bridges.envelope import Envelope
from fairlane.domain.jobs.codec import JsonValue
from fairlane.domain.jobs.entities import All, Job, JobState, Outcome, Publish


class EventState(StrEnum):
    """Where an event is on its way out."""

    WAITING = "waiting"
    """It is to be sent, or is being sent now."""
    SENT = "sent"
    """The broker confirmed that it has the event."""
    SET_ASIDE = "set_aside"
    """The broker does not take it. It is sent again only when an operator says so."""


@dataclass(frozen=True, slots=True, kw_only=True)
class StoredEvent:
    """What became of a job, kept until a broker has it."""

    sequence: int
    """Its place in the order in which events were stored."""
    id: str
    """Names the event. It stays the same however often the event is sent."""
    tenant: str | None
    """The tenant of the job."""
    job_id: str
    """The job that ended."""
    kind: str
    """The kind of the job."""
    outcome: JobState
    """How the job ended."""
    ordering_key: str | None
    """The ordering key of the job. Its events are sent in the order in which its jobs ended."""
    correlation_id: str | None
    """The correlation id of the job."""
    data: Mapping[str, JsonValue] = field(repr=False)
    """What the event tells about the job."""
    state: EventState
    """Where it is on its way out."""
    created_at: datetime
    """When the job ended."""
    settled_at: datetime | None
    """When the broker confirmed the event, or when it was set aside."""
    tries: int
    """How often a broker that could be reached did not confirm it."""
    detail: str | None
    """Why it was set aside."""

    @property
    def name(self) -> str:
        """The kind of the job and how it ended, such as ``export.succeeded``."""
        return f"{self.kind}.{self.outcome}"

    def outgoing(self, source: str) -> OutgoingEvent:
        """Write the event as it goes to a broker, in the name of ``source``."""
        envelope = Envelope(
            source=source,
            id=self.id,
            event=self.name,
            tenant=self.tenant,
            ordering_key=self.ordering_key,
            correlation_id=self.correlation_id,
            data=dict(self.data),
        )
        headers = {
            "fairlane-source": source,
            "fairlane-event": self.name,
            "fairlane-id": self.id,
            "fairlane-tenant": self.tenant,
            "correlation-id": self.correlation_id,
        }
        return OutgoingEvent(
            id=self.id,
            name=self.name,
            order=f"{self.tenant or ''}/{self.ordering_key or self.job_id}",
            headers={name: value for name, value in headers.items() if value is not None},
            body=envelope.to_json(),
        )


@dataclass(frozen=True, slots=True, kw_only=True)
class ClaimedEvents:
    """Events that one relay may send for a while."""

    claim: str
    """Tells this claim from a later one of the same events."""
    events: Sequence[StoredEvent]


class EventStore(Protocol):
    """Keeps events until a broker has them. A job and its event are stored together."""

    async def claim_events(self, *, limit: int, seconds: float) -> ClaimedEvents:
        """Reserve the oldest events that may be sent now, for ``seconds``.

        Of the events with one ordering key only the first is taken, so that the next cannot
        overtake it.
        """
        ...

    async def settle_events(
        self,
        claimed: ClaimedEvents,
        *,
        sent: Collection[str],
        set_aside: Mapping[str, str],
        again_in: Mapping[str, float],
    ) -> None:
        """Store what became of claimed events, by their ids.

        ``set_aside`` holds the reasons, and ``again_in`` the seconds until the next try. An event
        that another relay has claimed meanwhile is left alone.
        """
        ...

    async def release_events(self, claimed: ClaimedEvents) -> None:
        """Let the events be claimed again at once. It does not count as a try."""
        ...

    async def events(
        self,
        *,
        tenant: str | All | None,
        state: EventState | None,
        before: int | None,
        limit: int,
    ) -> Sequence[StoredEvent]:
        """Read stored events, newest first."""
        ...

    async def send_again(self, event_id: str, *, tenant: str | None) -> bool:
        """Send an event that was sent or set aside once more. False means there is none."""
        ...


def tell(job: Job, state: JobState, outcome: Outcome, ended_at: datetime) -> dict[str, JsonValue]:
    """Return what the event of a job says. ``job`` is the job as it was before it ended."""
    data: dict[str, JsonValue] = {
        "job_id": job.id,
        "kind": job.submission.kind,
        "outcome": state.value,
        "attempts": job.attempts,
        "ended_at": ended_at.isoformat(),
        "error_code": outcome.error_code,
    }
    if job.submission.publish is Publish.RESULT:
        data["result"] = None if outcome.result is None else json.loads(outcome.result)
        data["error"] = outcome.error
    return data
