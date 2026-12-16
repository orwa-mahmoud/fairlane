"""What a running handler knows about its job."""

from dataclasses import dataclass


@dataclass(frozen=True, slots=True, kw_only=True)
class JobContext:
    """Identifies the job and the attempt a handler is working on."""

    job_id: str
    tenant: str
    attempt: int
