"""A set of workers is checked before any of them starts."""

import pytest

from fairlane import Deployment, Resources, Settings
from fairlane.errors import ConfigurationError

HOST = Resources(cpu_millicores=4000, memory_mib=4096)
WORKER = Settings(cpu_millicores=2000, memory_mib=2048, lanes="replies:0%-10%")


def test_workers_may_not_promise_more_than_the_host_has() -> None:
    Deployment(host=HOST, workers=[(WORKER.capacity, 2), (Settings().capacity, 5)])
    with pytest.raises(ConfigurationError, match="6000 cpu_millicores"):
        Deployment(host=HOST, workers=[(WORKER.capacity, 3)])


def test_job_that_no_worker_can_run_is_named() -> None:
    deployment = Deployment(host=HOST, workers=[(WORKER.capacity, 1)])
    small, large = (Resources(cpu_millicores=cpu, memory_mib=64) for cpu in (100, 300))
    deployment.require_room_for([("reply", "replies", small), ("export", "heavy", large)])
    jobs = [
        ("reply", "replies", large),
        ("mail", "mails", small),
        ("export", "heavy", Resources()),
    ]
    with pytest.raises(ConfigurationError) as refused:
        deployment.require_room_for(jobs)
    for named in ("reply (replies): it needs more", "mail (mails): none serves its lane"):
        assert named in str(refused.value)
    assert "export (heavy): it does not say its cpu_millicores" in str(refused.value)
    beside = Deployment(host=HOST, workers=[(WORKER.capacity, 1), (Settings().capacity, 1)])
    beside.require_room_for([("export", "heavy", Resources())])
