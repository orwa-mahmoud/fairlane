"""A set of workers is checked before any of them starts."""

import pytest

from fairlane.domain.jobs.entities import Lane
from fairlane.domain.scheduling.budget import WorkerBudget
from fairlane.domain.scheduling.deployment import Deployment
from fairlane.domain.scheduling.resources import Resources
from fairlane.domain.scheduling.roles import WorkerRole
from fairlane.errors import ConfigurationError

HOST = Resources(cpu_millicores=4000, memory_mib=4096)
LIMIT = Resources(cpu_millicores=2000, memory_mib=2048, tasks=10, processes=1)


def test_workers_may_not_promise_more_than_the_host_has() -> None:
    role = WorkerRole.shared(WorkerBudget(limit=LIMIT))
    Deployment(host=HOST, workers=[(role, 2)])
    with pytest.raises(ConfigurationError, match="6000 cpu_millicores"):
        Deployment(host=HOST, workers=[(role, 3)])


def test_job_that_no_role_can_run_is_named() -> None:
    role = WorkerRole.dedicated(Lane.INTERACTIVE, WorkerBudget(limit=LIMIT))
    deployment = Deployment(host=HOST, workers=[(role, 1)])
    small = Resources(cpu_millicores=100, memory_mib=64, tasks=1)
    deployment.require_room_for([("reply", Lane.INTERACTIVE, small)])
    with pytest.raises(ConfigurationError, match=r"export \(heavy\)"):
        deployment.require_room_for([("export", Lane.HEAVY, small)])
