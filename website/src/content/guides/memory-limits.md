---
order: 2
topic: resources
label: "Stay within memory"
title: "Stop Python workers from being killed for memory"
description: "A worker that runs too many large jobs at once is killed by its container. Declare what a job needs and give the worker a budget, so a job waits for room."
answer: "Give each large job a memory demand and the worker a memory budget below the container's limit. A job starts only when its memory is free, so ten large jobs no longer start together."
---

## Why it happens

A worker with ten slots takes ten jobs, whatever they are. Ten small ones are fine. Ten exports that each fill 500 MiB are not, and the kernel
kills the process with all of its jobs.

## Count memory and not only jobs

```python
from dataclasses import dataclass

from fairlane import ComputeContext, JobRegistry, Lane, Profile, Resources

jobs = JobRegistry()


@dataclass
class Export:
    year: int


@jobs.job(
    "export",
    Export,
    profile=Profile.COMPUTE,
    lane=Lane.HEAVY,
    demand=Resources(cpu_millicores=1000, memory_mib=600, tasks=1, processes=1),
)
def export_year(context: ComputeContext, export: Export) -> int: ...
```

```sh
fairlane worker app:jobs --memory-mib 4096 --cpu-millicores 4000 --processes 4
```

The worker keeps 128 MiB for itself and 10% free. The rest is what jobs may reserve. An export starts when 600 MiB are free and waits otherwise,
while small jobs go on.

## Find the right number

Run one job of the largest size alone, watch the memory of its child process, and add some room. An export that filled 150 MiB used 182 MiB in its
child process when it was [measured](/docs/workers/#budgets).

## A budget is a plan and not a wall

Fairlane reserves what you declared. It does not measure or enforce it, so a job that takes twice as much still takes it. Set the container's limit
as well, a little above the worker's budget.

Work with the compute profile runs in a child process. If that one is killed, the worker and its other jobs live on, and the job is recorded as
"ended unexpectedly". Raise its `memory_mib`, or make the job smaller.

## A job that never fits

If a job needs more than any worker has, `fairlane explain` says `unschedulable`. `Deployment(...).require_room_for(jobs.demands)` finds that before
you deploy.
