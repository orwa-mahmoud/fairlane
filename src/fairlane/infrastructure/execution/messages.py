"""What a worker and its child processes say to each other.

Each message is measured before it is sent and carries plain data only.
"""

from collections.abc import Mapping, Sequence
from dataclasses import asdict, dataclass, fields
from typing import Final, Protocol

from fairlane.domain.jobs.entities import Progress
from fairlane.domain.jobs.failures import Failure
from fairlane.domain.jobs.operations import Access
from fairlane.infrastructure.execution import wire

ENVELOPE_BYTES: Final = 16 * 1024
"""Room for the fields around a payload of the largest allowed size, such as an error's message."""
GROWTH_OF_JSON: Final = 2
"""How much longer JSON can become as a text in JSON, which escapes its quotes and backslashes."""


@dataclass(frozen=True, slots=True, kw_only=True)
class Run:
    """Worker to child: run this job."""

    job_id: str
    tenant: str | None
    owner: str | None
    attempt: int
    idempotency_key: str | None
    kind: str
    version: int
    payload: str


@dataclass(frozen=True, slots=True, kw_only=True)
class Call:
    """Child to worker: run a registered operation for me."""

    operation: str
    access: Access
    arguments: Sequence[object]
    keywords: Mapping[str, object]
    ends: bool = False
    """Whether the job ends as succeeded in the same transaction."""


@dataclass(frozen=True, slots=True, kw_only=True)
class Answer:
    """Worker to child: the operation's plain result, or that it failed."""

    value: object = None
    failed: bool = False


@dataclass(frozen=True, slots=True, kw_only=True)
class Done:
    """Child to worker: the job ended."""

    result: str = ""
    failure: Failure | None = None
    traceback: str = ""
    grown_mib: int = 0
    """How far the child's peak memory rose above what it needed to start."""


type Message = Run | Call | Answer | Done | Progress

_KINDS: Final = {kind.__name__: kind for kind in (Run, Call, Answer, Done, Progress)}


class Pipe(Protocol):
    """One end of a pipe between two processes, whose class depends on the operating system."""

    def send_bytes(self, buf: bytes, /) -> None: ...

    def recv_bytes(self, maxlength: int | None = None, /) -> bytes: ...

    def close(self) -> None: ...


def _largest(max_bytes: int) -> int:
    """Return the most bytes of a message that carries a payload or result of ``max_bytes``."""
    return GROWTH_OF_JSON * max_bytes + ENVELOPE_BYTES


def send(connection: Pipe, message: Message, *, max_bytes: int) -> None:
    content = {field.name: getattr(message, field.name) for field in fields(message)}
    if isinstance(message, Call):
        content["access"] = message.access.value
    if isinstance(message, Done) and message.failure is not None:
        content["failure"] = asdict(message.failure)
    # A payload and a result were measured on their own, before they became a part of these.
    most = _largest(max_bytes) if isinstance(message, (Run, Done)) else max_bytes + ENVELOPE_BYTES
    data = wire.dumps([type(message).__name__, content], max_bytes=most)
    connection.send_bytes(data)


def receive(connection: Pipe, *, max_bytes: int) -> Message:
    name, content = wire.loads(connection.recv_bytes(_largest(max_bytes)))
    if name == Done.__name__ and content["failure"] is not None:
        content["failure"] = Failure(**content["failure"])
    if name == Call.__name__:
        content["access"] = Access(content["access"])
    message: Message = _KINDS[name](**content)
    return message
