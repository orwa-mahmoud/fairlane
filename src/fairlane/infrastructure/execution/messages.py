"""What a worker and its child processes say to each other.

Each message is measured before it is sent and carries plain data only.
"""

from collections.abc import Mapping, Sequence
from dataclasses import asdict, dataclass, fields
from typing import Any, Final, Protocol

from fairlane.domain.jobs.entities import Progress
from fairlane.domain.jobs.failures import MAX_MESSAGE_LENGTH, Failure
from fairlane.domain.jobs.operations import Access
from fairlane.infrastructure.execution import wire

ENVELOPE_BYTES: Final = 4096 + 12 * MAX_MESSAGE_LENGTH
"""Room for the fields around a payload of the largest allowed size.

One of them is the message of an error, in which JSON writes a character with up to 12 bytes.
"""
QUOTING: Final = 2
"""How much longer a payload, which is JSON already, may become as a text inside a message."""


@dataclass(frozen=True, slots=True, kw_only=True)
class Ready:
    """Child to worker: the handlers are imported, so jobs can run."""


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
    refusal: Mapping[str, Any] | None = None
    """What a ``JobFailedError`` of the operation said, from which the child makes it again."""
    uncertain: str | None = None
    """The text of an ``UncertainOutcomeError`` of the operation."""


@dataclass(frozen=True, slots=True, kw_only=True)
class Done:
    """Child to worker: the job ended."""

    result: str = ""
    failure: Failure | None = None
    traceback: str = ""
    grown_mib: int = 0
    """How far the child's peak memory rose above what it needed to start."""
    cpu_seconds: float = 0.0
    """CPU time of this job in the child, user and system together."""
    memory_peak_mib: int = 0
    """The highest memory the child process has needed so far."""


type Message = Ready | Run | Call | Answer | Done | Progress

_KINDS: Final = {kind.__name__: kind for kind in (Ready, Run, Call, Answer, Done, Progress)}


class Pipe(Protocol):
    """One end of a pipe between two processes, whose class depends on the operating system."""

    def send_bytes(self, buf: bytes, /) -> None: ...

    def recv_bytes(self, maxlength: int | None = None, /) -> bytes: ...

    def fileno(self) -> int: ...

    def close(self) -> None: ...


def send(connection: Pipe, message: Message, *, max_bytes: int) -> None:
    content = {field.name: getattr(message, field.name) for field in fields(message)}
    if isinstance(message, Call):
        content["access"] = message.access.value
    if isinstance(message, Done) and message.failure is not None:
        content["failure"] = asdict(message.failure)
    data = wire.dumps([type(message).__name__, content], max_bytes=_limit(max_bytes))
    connection.send_bytes(data)


def receive(connection: Pipe, *, max_bytes: int) -> Message:
    name, content = wire.loads(connection.recv_bytes(_limit(max_bytes)))
    if name == Done.__name__ and content["failure"] is not None:
        content["failure"] = Failure(**content["failure"])
    if name == Call.__name__:
        content["access"] = Access(content["access"])
    message: Message = _KINDS[name](**content)
    return message


def _limit(max_bytes: int) -> int:
    """The largest message for payloads of ``max_bytes``."""
    return QUOTING * max_bytes + ENVELOPE_BYTES
