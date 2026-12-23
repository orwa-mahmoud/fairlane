"""Starting and ending a single job through the store, which takes groups."""

from collections.abc import Mapping

from fairlane.domain.jobs.entities import Job, Lane
from fairlane.domain.jobs.ports import JobStore, Settlement


async def claim_one(
    store: JobStore,
    job_id: str,
    *,
    owner: str = "w",
    lease_seconds: float = 30.0,
    tenant_limits: Mapping[Lane, int] | None = None,
) -> Job | None:
    """Start a job, or return None when it may not start."""
    started = await store.claim(
        [job_id], owner=owner, lease_seconds=lease_seconds, tenant_limits=tenant_limits
    )
    return started.get(job_id)


async def settle_one(store: JobStore, job: Job, settlement: Settlement) -> bool:
    """Record how an attempt ended, or return False when the job was lost before."""
    return job.id in await store.settle([(job, settlement)])
