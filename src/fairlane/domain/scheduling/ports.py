"""What a scheduler is given and what it answers."""

from collections.abc import Sequence
from dataclasses import dataclass, field
from datetime import datetime
from enum import StrEnum
from typing import Protocol

from fairlane.domain.jobs.entities import Lane
from fairlane.domain.scheduling.resources import Dimension, Resources


class WaitReason(StrEnum):
    """Why a ready job was not started."""

    BUSY = "busy"
    """It fits this worker once running jobs finish."""
    UNSCHEDULABLE = "unschedulable"
    """It needs more than this worker can ever give it."""


@dataclass(frozen=True, slots=True, kw_only=True)
class Candidate:
    """A ready job as the scheduler sees it. The payload is not part of the decision."""

    job_id: str
    sequence: int
    tenant: str
    lane: Lane
    demand: Resources
    ready_at: datetime
    priority: int = 0


@dataclass(frozen=True, slots=True, kw_only=True)
class Wait:
    """Why one candidate waits and which resources are short."""

    reason: WaitReason
    short_of: tuple[Dimension, ...] = ()


@dataclass(frozen=True, slots=True, kw_only=True)
class Decision:
    """The job to start, if any, and the reason every candidate passed over has to wait."""

    start: Candidate | None = None
    waits: dict[str, Wait] = field(default_factory=dict)


class Scheduler(Protocol):
    """Chooses the next job from a bounded set of ready candidates."""

    def pick(self, candidates: Sequence[Candidate], free: Resources) -> Decision:
        """Choose at most one candidate that fits ``free``. Must not change any state."""
        ...
