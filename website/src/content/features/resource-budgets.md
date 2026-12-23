---
order: 3
topic: capacity
label: CPU and memory budgets
title: "CPU and memory budgets for Python jobs"
description: "Say how much CPU and memory a job needs and what a worker may use. A job starts only when its share is free, so large jobs never pile up in one process."
answer: "Give a job a demand and the worker a budget. A job starts only when its CPU, its memory, a task slot and a process slot are all free."
elsewhere: "The closest is Hatchet, where a task can take more than one of a worker's slots. Separate amounts of CPU and memory for each job were not found in the documentation of the ten queues in the comparison."
---

## Slots alone are not enough

Ten slots take ten jobs, whatever they are. Ten small ones are fine. Ten that fill 500 MiB each are not.

## What a job needs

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

A job without a `demand` gets the default of its profile:

| Profile | CPU | Memory | Runs in |
| --- | --- | --- | --- |
| `IO` | 50 millicores | 32 MiB | The worker's event loop |
| `COMPUTE` | 1,000 millicores | 256 MiB | A child process |

## What a worker may use

```sh
fairlane worker app:jobs --cpu-millicores 4000 --memory-mib 4096 --tasks 60 --processes 2
```

The worker takes 100 millicores and 128 MiB for itself and keeps 10% of the rest free.

## Lend the CPU while you wait

An async job that waits for a slow service needs its memory, but no CPU:

```python
async with context.waiting():
    answer = await service.ask(question)
```

Other jobs may use its CPU until the block ends.

## Check the plan before you deploy

```python
from fairlane import Deployment, Resources, WorkerBudget, WorkerRole

budget = WorkerBudget(
    limit=Resources(cpu_millicores=4000, memory_mib=4096, tasks=60, processes=2)
)
plan = Deployment(
    host=Resources(cpu_millicores=4000, memory_mib=4096),
    workers=[(WorkerRole.shared(budget), 1)],
)
plan.require_room_for(jobs.demands)
```

This fails if the workers are promised more than the host has, or if a job fits none of them.

## Planned, not enforced

Fairlane reserves what you declare and does not measure it. Your container has to enforce the limit. The guide to
[memory limits](/guides/memory-limits/) shows how to find the right numbers.
