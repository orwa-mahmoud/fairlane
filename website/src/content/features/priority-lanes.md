---
order: 2
topic: capacity
label: Lanes and priorities
title: "Priority queues in Python that do not starve anyone"
description: "Put urgent work first without making the rest wait for ever. When to use a lane, when to use a priority, and how waiting raises a job's rank."
answer: "Use a lane for the kind of work and a priority for the order of one tenant's jobs inside it. Waiting jobs move up over time, so low priority never means never."
elsewhere: "Separate queues or separate workers for urgent work are common. Room that one shared worker keeps free for urgent work was not found in the documentation of the ten queues in the comparison."
---

## Two different questions

"Someone is watching a spinner" is about the kind of work. "This export before that one" is about order. One number cannot answer both
well, and a queue with only numbers soon has everything at the highest.

## Lanes for the kind of work

```python
from dataclasses import dataclass

from fairlane import JobContext, JobRegistry, Lane

jobs = JobRegistry()


@dataclass
class Export:
    year: int


@jobs.job("preview", Export, lane=Lane.INTERACTIVE)
async def preview(context: JobContext, export: Export) -> None: ...


@jobs.job("export", Export)
async def export_year(context: JobContext, export: Export) -> None: ...
```

`INTERACTIVE` is for work that someone waits for, `STANDARD` is the default, and `HEAVY` is for long or large jobs. A shared worker
guarantees each lane a quarter of its capacity, so exports can never take the last slot from a preview.

## Priority inside a lane

```python
await client.enqueue(export_year, Export(2026), tenant="acme", priority=10)
```

A higher number goes first among the jobs of one tenant in one lane. It never moves a job ahead of another tenant, so no customer can get to
the front by asking for the highest number.

## Why nothing starves

Waiting raises a job's rank step by step, by default one step for every five seconds. An old job with a low priority passes a new one with a
high priority in the end. [How the next job is chosen](/features/choosing-the-next-job/) shows all rules together. Large jobs are
protected too: after 30 seconds the job whose turn it is may collect capacity until it fits.
