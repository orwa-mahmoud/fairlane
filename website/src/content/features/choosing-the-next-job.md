---
order: 1
topic: capacity
label: How the next job is chosen
title: "How the next job is chosen: from FIFO to weights"
description: "First in, first out by default. With CPU and memory, lanes have an order and tenants take turns. Or pass your own function. The rules in order, with an example."
answer: "First in, first out, unless you ask for more. Give the worker its CPU and memory, and lanes get an order and tenants take turns. Or give it a function of your own that decides."
elsewhere: "Priorities are common, and Hatchet can weigh tasks against a rate limit. One decision that takes tenant weights, waiting time, priority, CPU and memory together was not found in the documentation of the ten queues in the comparison."
---

## Start simple

Submit your jobs and set nothing else. A worker runs 50 at once, and they start in the order in which they were submitted.

```python
await client.enqueue(send_email, Email("ada@example.com"))
```

Add only what you need:

| You want | You set |
| --- | --- |
| First in, first out | Nothing |
| More or fewer jobs at once | `FAIRLANE_JOBS_AT_ONCE=60` |
| Urgent jobs first | `priority=` |
| Room that is always free for replies | [`FAIRLANE_LANES=replies:10-60`](/features/priority-lanes/) and `lane=` on the job |
| A most for each tenant, by its plan | [`tenant_rule`](/features/tenant-limits/) |
| A worker that is not overloaded by large jobs | [CPU and memory](/features/resource-budgets/) for the worker and for each job |
| Lanes in an order and tenants that take turns | The same CPU and memory |
| Each job finished before the next one starts | [`ordering_key=`](/features/ordered-jobs/) |
| Something else | [Your own rule](#your-own-rule) |

With several places, jobs start in order and may finish in another one.

## First what may start, then who goes first

These hold a job back in every mode, and the next job is tried in its place:

- An earlier job with the same [ordering key](/features/ordered-jobs/) is not finished.
- The tenant has reached its [limit](/features/tenant-limits/).
- Its [lane](/features/priority-lanes/) uses the most it may, or only room that is kept for another lane is free.
- There is no place, or not enough CPU or memory.

Who goes first among the others depends on what the worker counts.

### A worker that counts jobs

The highest priority goes first, then the first job in, over all lanes and all tenants. Every 5 seconds of waiting count as one more
step of priority, so an old job rises to the top in the end.

### A worker with CPU and memory

1. **The lane.** `interactive`, then your own lanes as you wrote them, then `standard`, then `heavy`. A lane that started nothing for 30
   seconds gets a turn before the others.
2. **The tenant.** Divide the number of its running jobs in that lane by its weight. The lowest result goes first. If two are level, the
   one that has gone longer without a start does.
3. **That tenant's job.** The highest priority goes first, with the same step for every 5 seconds of waiting.

A job that has waited 30 seconds and still does not fit may [collect room](/features/large-jobs/) until it does.

## An example with CPU and memory

Three tenants have work in the same lane. `acme` has the weight 3.

| Tenant | Running | Weight | Running for its weight |
| --- | --- | --- | --- |
| `acme` | 3 | 3 | 1.0 |
| `globex` | 2 | 1 | 2.0 |
| `initech` | 0 | 1 | 0.0 |

The next start goes to `initech`, then to `acme`. The number of waiting jobs plays no part, so 1,500 waiting jobs of `acme` move nobody
back.

`initech` has two jobs waiting:

| Job | Priority | Has waited | Counts as |
| --- | --- | --- | --- |
| Monthly export | 0 | 60 seconds | 12 |
| Urgent export | 10 | 0 seconds | 10 |

The monthly export goes first, because it has waited long enough to overtake. If it needs 600 MiB and only 400 are free, the worker keeps
those 400 for it until enough has come together, because it has waited longer than 30 seconds.

## Your own rule

Pass a function, and it decides the order in place of all the above:

```python
from collections.abc import Iterable, Sequence

from fairlane import WaitingJob, Worker


def newest_first(waiting: Sequence[WaitingJob]) -> Iterable[WaitingJob]:
    return sorted(waiting, key=lambda job: job.sequence, reverse=True)


worker = Worker(client, jobs, pick=newest_first)
```

It gets the tenant, kind, lane, priority and waiting time of some waiting jobs and returns them in the order you want. Room, lanes, limits
and ordering keys are checked as always. [The guide](/docs/workers/#your-own-order) says what it sees and what happens when it fails.

To choose only the priority of a job, compute it when you submit the job. It is a number from -100 to 100.

## What you can set

| Setting | Where | Default |
| --- | --- | --- |
| How many jobs run at once | `FAIRLANE_JOBS_AT_ONCE` | 50 |
| Or the CPU and the memory for them | `FAIRLANE_CPU_MILLICORES` and `FAIRLANE_MEMORY_MIB` | Not set |
| Your own lanes, and what each one gets | `FAIRLANE_LANES` | Nothing is kept or limited |
| Lane, priority, CPU and memory of a kind of job | `@jobs.job(...)` | `standard`, 0, none |
| Priority of one job | `client.enqueue(..., priority=10)` | That of its kind |
| Weight and limits of each tenant | `SchedulingPolicy(tenant_rule=...)` | 1, no limit |
| Seconds of waiting for one step of priority | `SchedulingPolicy(aging_seconds=...)` | 5 |
| Seconds before a job may collect room | `SchedulingPolicy(hold_after_seconds=...)` | 30 |
| The order itself | `Worker(..., pick=...)` | As above |

## Ask why a job waits

[`fairlane explain`](/features/explain/) names the rule that holds a job back.
