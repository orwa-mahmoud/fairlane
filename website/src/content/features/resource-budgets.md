---
order: 3
topic: capacity
label: CPU and memory budgets
title: "CPU and memory budgets for Python jobs"
description: "Say how much CPU and memory a job needs and what a worker may use, or let it take the size of its server. A job starts only when its share is free."
answer: "Give the worker its CPU and memory, and say on each job what it needs. A job starts only when both are free. With auto, the worker takes the size of its container or server."
elsewhere: "The closest is Hatchet, where a task can take more than one of a worker's slots. Separate amounts of CPU and memory for each job were not found in the documentation of the ten queues in the comparison."
---

## A number of jobs is not always enough

Ten places take ten jobs, whatever they are. Ten small ones are fine. Ten that fill 500 MiB each are not.

## What a worker may use

```ini
FAIRLANE_CPU_MILLICORES=4000
FAIRLANE_MEMORY_MIB=4096
```

All of it is for the jobs. 1,000 millicores are one core. There is no maximum number of jobs: as many run as fit.

## What a job needs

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

Four exports run at once, because the fifth finds no free CPU. Every job of such a worker states both numbers, or the worker does not
start and names the jobs that do not.

## Take the size of the server

```ini
FAIRLANE_CPU_MILLICORES=auto
FAIRLANE_MEMORY_MIB=auto
FAIRLANE_PAUSE_ABOVE_MEMORY=85%
```

`auto` is the limit of the container, or the size of the computer without one. On a bigger server more jobs run, and nobody changes a
number.

The last line looks at the memory that is really in use. Above 85% nothing new starts, even when a job said that it needs little, and
running jobs go on. [The guide](/docs/workers/#take-the-size-of-the-server) says when to use numbers instead.

## Lanes and tenants

A worker with CPU and memory also has an [order of lanes](/features/choosing-the-next-job/#a-worker-with-cpu-and-memory), gives
[tenants turns](/features/tenant-fairness/) and [collects room for large jobs](/features/large-jobs/).

## Lend the CPU while you wait

An async job that waits for a slow service needs its memory, but no CPU:

```python
async with context.waiting():
    answer = await service.ask(question)
```

Other jobs may use its CPU until the block ends.

## Check the plan before you deploy

```python
from fairlane import Deployment, Resources, Settings

settings = Settings(cpu_millicores=2000, memory_mib=2048)
plan = Deployment(
    host=Resources(cpu_millicores=4000, memory_mib=4096),
    workers=[(settings.capacity, 2)],
)
plan.require_room_for(jobs.demands)
```

This fails if the workers are promised more than the host has, or if a job fits none of them.

## Planned, not enforced

Fairlane reserves what you declare and cannot stop a job that uses more. Your container has to enforce the limit. The guide to
[memory limits](/guides/memory-limits/) shows how to find the right numbers.
