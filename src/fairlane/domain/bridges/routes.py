"""Which messages may become which jobs."""

from collections.abc import Callable, Collection, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any, Final

from fairlane.domain.bridges.brokers import Delivery, Queue
from fairlane.domain.bridges.envelope import Envelope, validate_source
from fairlane.domain.bridges.refusals import MessageRefusedError, RefusalReason
from fairlane.domain.jobs.entities import All, JobSubmission, validate_name, validate_tenant
from fairlane.domain.jobs.registration import JobKind, require_kind
from fairlane.errors import ConfigurationError, InvalidJobError, PayloadTooLargeError

MOST_WAITING_JOBS: Final = 10_000


@dataclass(frozen=True, slots=True, kw_only=True)
class Route:
    """Lets one kind of event become one kind of job."""

    source: str
    """Who may send the event: the ``source`` of its envelope."""
    event: str
    """The event to take."""
    job: JobKind[Any]
    """The job it becomes. The data of the event is its payload."""
    tenants: Collection[str | None] | All
    """The tenants this source may speak for. ``ALL`` trusts it with every tenant, and ``{None}``
    is for events without one."""
    schema: int = 1
    """The version of the event's data. Add a route for each version that can still arrive."""

    def __post_init__(self) -> None:
        validate_source(self.source)
        validate_name("event", self.event)
        require_kind(self.job)
        if isinstance(self.tenants, str):
            raise ConfigurationError(f"tenants must be a list, such as [{self.tenants!r}].")
        if not isinstance(self.tenants, All):
            for tenant in self.tenants:
                validate_tenant(tenant)

    def allows(self, tenant: str | None) -> bool:
        """Tell whether the source may speak for a tenant."""
        return isinstance(self.tenants, All) or tenant in self.tenants


def read_envelope(delivery: Delivery) -> Envelope:
    """Read a message that Fairlane, or somebody who knows its envelope, has sent."""
    return Envelope.from_json(delivery.body)


@dataclass(frozen=True, slots=True, kw_only=True)
class Intake:
    """Turns the messages of one queue into jobs."""

    name: str
    """What the list of refused messages calls it. Keep it when the queue moves."""
    queue: Queue
    """Where the messages are, with the settings of its broker."""
    routes: Sequence[Route]
    """The events it takes. Every other message is refused and kept for you to look at."""
    read: Callable[[Delivery], Envelope] = read_envelope
    """Reads messages in a format of your own. Raise any error for one that cannot be read."""
    most_waiting_jobs: int = MOST_WAITING_JOBS
    """It takes no messages while this many jobs of the database wait to start."""
    _by_event: Mapping[tuple[str, str, int], Route] = field(init=False, repr=False)

    def __post_init__(self) -> None:
        validate_name("name", self.name)
        if self.most_waiting_jobs < 1:
            raise ConfigurationError("most_waiting_jobs must be at least 1.")
        by_event = {(route.source, route.event, route.schema): route for route in self.routes}
        if len(by_event) != len(self.routes):
            raise ConfigurationError(f"Two routes of intake {self.name!r} take the same event.")
        object.__setattr__(self, "_by_event", by_event)

    def submission(self, delivery: Delivery, *, max_bytes: int) -> JobSubmission:
        """Return the job that a message asks for, or raise ``MessageRefusedError``."""
        envelope = self._envelope(delivery)
        route = self._by_event.get((envelope.source, envelope.event, envelope.schema))
        if route is None:
            raise MessageRefusedError(
                RefusalReason.NO_ROUTE,
                f"No route takes {envelope.event!r} in version {envelope.schema}"
                f" from {envelope.source!r}.",
            )
        if not route.allows(envelope.tenant):
            raise MessageRefusedError(
                RefusalReason.TENANT_NOT_ALLOWED,
                f"{envelope.source!r} may not send {envelope.event!r} for this tenant.",
            )
        try:
            return _submission(envelope, route.job, max_bytes=max_bytes)
        except InvalidJobError as exc:
            too_large = isinstance(exc, PayloadTooLargeError)
            reason = RefusalReason.TOO_LARGE if too_large else RefusalReason.INVALID_DATA
            raise MessageRefusedError(reason, str(exc), tenant=envelope.tenant) from exc

    def _envelope(self, delivery: Delivery) -> Envelope:
        try:
            return self.read(delivery)
        except InvalidJobError as exc:
            raise MessageRefusedError(RefusalReason.UNREADABLE, str(exc)) from exc
        except Exception as exc:  # The application's own reader. Its text may repeat the message.
            detail = f"The message could not be read: {type(exc).__name__}."
            raise MessageRefusedError(RefusalReason.UNREADABLE, detail) from exc


def _submission(envelope: Envelope, job: JobKind[Any], *, max_bytes: int) -> JobSubmission:
    options = job.options
    payload = job.payloads.from_json_value(envelope.data)
    return JobSubmission(
        tenant=envelope.tenant,
        kind=options.kind,
        payload=job.payloads.encode(payload, max_bytes=max_bytes),
        payload_version=options.version,
        lane=options.lane,
        priority=options.priority,
        demand=options.demand,
        max_attempts=options.max_attempts,
        ordering_key=envelope.ordering_key,
        idempotency_key=envelope.key,
        correlation_id=envelope.correlation_id,
        publish=options.publish,
    )
