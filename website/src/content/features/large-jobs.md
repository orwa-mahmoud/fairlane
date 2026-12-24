---
order: 4
topic: capacity
label: Room for large jobs
title: "Large jobs that small jobs cannot starve"
description: "Small jobs always fit first, so a large one can wait for ever. After 30 seconds a worker with CPU and memory collects room for the one whose turn it is."
answer: "Give the worker its CPU and memory. After 30 seconds the job whose turn it is may collect capacity as other jobs end, and it starts as soon as it fits."
elsewhere: "Collecting capacity for a large job was not found in the documentation of the ten queues in the comparison."
---

## Why large jobs starve

A worker has 4 GiB, and a report needs 3. Small jobs come and go, and at any moment some of the memory is in use. Whenever a little
is free, the next small job takes it. The report never fits, although its turn came long ago.

## What Fairlane does

On a worker with [CPU and memory](/features/resource-budgets/):

1. The report waits like any other job at first.
2. After 30 seconds it may collect capacity. What ends now is kept for it, and small jobs that would take it wait.
3. When enough has come together, it starts.

One worker collects for one job at a time. Two large ones would otherwise each keep half of what the other needs. Whose turn it is comes first.

Jobs that fit beside the collected amount go on starting, and the [room kept](/features/priority-lanes/) for other lanes stays
theirs. In the [mixed load measurements](/docs/performance/#mixed-load) one large job started within 4.1 seconds every time, beside
thousands of small ones.

A worker that counts jobs has nothing to collect: every free place fits the next job.

## Change the time

```python
from fairlane import SchedulingPolicy, Worker

worker = Worker(client, jobs, policy=SchedulingPolicy(hold_after_seconds=10))
```

A shorter time starts large jobs sooner and leaves capacity unused more often. A function can choose the time of each job:

```python
def hold_time(job: WaitingJob) -> float:
    return 600 if job.kind == "monthly_report" else 5


policy = SchedulingPolicy(hold_after_seconds=hold_time)
```

## What it needs from you

Collecting works only if running jobs end. Give them a [`timeout_seconds`](/features/timeouts-and-cancellation/).

A job that is larger than every worker never starts. `fairlane explain` calls it `unschedulable`, and
[`Deployment`](/features/resource-budgets/#check-the-plan-before-you-deploy) finds it before you deploy.
