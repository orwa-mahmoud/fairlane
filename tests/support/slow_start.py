"""An application whose modules take a while to import in a child process."""

import multiprocessing
import time

from fairlane import ComputeContext, JobRegistry, Profile
from support.compute_jobs import Order

LIMIT_SECONDS = 1.0

jobs = JobRegistry()

if multiprocessing.parent_process() is not None:
    time.sleep(1.2 * LIMIT_SECONDS)


@jobs.job("quick", Order, profile=Profile.COMPUTE, max_attempts=1, timeout_seconds=LIMIT_SECONDS)
def quick(context: ComputeContext, order: Order) -> int:
    return order.number
