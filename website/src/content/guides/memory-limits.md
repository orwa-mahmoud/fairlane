---
order: 2
topic: resources
label: "Stay within memory"
title: "Stop Python workers from being killed for memory"
description: "A worker that runs too many large jobs at once is killed by its container. Say what a job needs and what the worker may use, so a job waits for room."
answer: "Say how much memory each job needs, and give the worker an amount below the container's limit. A job starts only when its memory is free, so ten large jobs no longer start together."
---

## Why it happens

A worker with ten slots takes ten jobs, whatever they are. Ten small ones are fine. Ten exports that each fill 500 MiB are not, and the kernel
kills the process with all of its jobs.

## Count memory and not only jobs

```python
from dataclasses import dataclass

from fairlane import ComputeContext, JobRegistry, Lane, Profile

jobs = JobRegistry()


@dataclass
class Export:
    year: int


@jobs.job(
    "export",
    Export,
    profile=Profile.COMPUTE,
    lane=Lane.HEAVY,
    cpu_millicores=1000,
    memory_mib=600,
)
def export_year(context: ComputeContext, export: Export) -> int: ...
```

```sh
fairlane worker app:jobs --cpu-millicores 4000 --memory-mib 3500
```

All of it is for the jobs, so set less than the container has: here 3,500 MiB of 4,096. The process of a worker used about 40 MiB of its own when
it was measured. An export starts when 600 MiB are free and waits otherwise, while small jobs go on. Every job of such a worker says what it needs.

## Find the right number

Run one job of the largest size alone, watch the memory of its child process, and add some room. An export that filled 150 MiB used 182 MiB in its
child process when it was measured on SQLite.

## Watch the memory that is really in use

A job can take more than it said, and Fairlane cannot stop it. It can stop starting new ones:

```sh
fairlane worker app:jobs --cpu-millicores auto --memory-mib auto --pause-above-memory 85%
```

`auto` takes the size of the container. Above 85% of the memory in use nothing new starts, and running jobs go on. Below it, starts go on by
themselves. Jobs that start together have not used their memory yet, so [say what they really need](/docs/workers/#take-the-size-of-the-server) as
well, and set the container's limit.

Work with the compute profile runs in a child process. If that one is killed, the worker and its other jobs live on, and the job is recorded as
"ended unexpectedly". Raise its `memory_mib`, or make the job smaller.

## A job that never fits

If a job needs more than any worker has, `fairlane explain` says `unschedulable`. `Deployment(...).require_room_for(jobs.demands)` finds that before
you deploy.
