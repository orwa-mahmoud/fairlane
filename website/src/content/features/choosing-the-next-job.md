---
order: 1
topic: capacity
label: How the next job is chosen
title: "How the next job is chosen: from FIFO to weights"
description: "First in, first out by default. Add customers, weights, priorities, CPU or memory when you need them. The rules in order, with an example."
answer: "First in, first out, unless you ask for more. Name your customers and they take turns. Add priorities, weights, CPU or memory, and Fairlane weighs them together."
elsewhere: "Priorities are common, and Hatchet can weigh tasks against a rate limit. One decision that takes customer weights, waiting time, priority, CPU and memory together was not found in the documentation of the ten queues in the comparison."
---

## Start simple

Submit every job with the same tenant and set nothing else. Jobs then start in the order in which they were submitted.

```python
await client.enqueue(send_email, Email("ada@example.com"), tenant="app")
```

Add only what you need:

| You want | You set |
| --- | --- |
| First in, first out | Nothing |
| Customers that take turns | `tenant=` with the customer's name |
| Urgent jobs of a customer first | `priority=` |
| Replies that do not wait behind reports | `lane=` on the kind of job |
| A larger share for some customers | `tenant_weights` in the policy |
| A server that is not overloaded | `demand=` on the kind of job |
| Each job finished before the next one starts | `ordering_key=` |

With several slots, jobs start in order and may finish in another one. A job that does not fit yet lets smaller ones pass, and may
[collect room](/features/large-jobs/) after 30 seconds.

## Your own rule for the priority

A priority is a number from -100 to 100, so any function of yours can choose it when you submit the job:

```python
def urgency(order: Order) -> int:
    return 50 if order.express else 0

await client.enqueue(
    pack,
    order,
    tenant=order.customer,
    priority=urgency(order),
)
```

The rules below are part of Fairlane. You can tune them, but not replace them with a function.

## The rules, in order

1. **Leave out what may not run.** An earlier job with the same [ordering key](/features/ordered-jobs/) is not finished, the customer has
   reached its [limit](/features/tenant-limits/), or the job is larger than the worker.
2. **Go through the lanes.** Interactive work comes first, then standard, then heavy. Each [lane](/features/priority-lanes/) keeps a
   guaranteed part of the worker, so the first one cannot take everything.
3. **Choose the customer.** Divide the number of its running jobs by its weight. The lowest result goes first. If two are level, the one
   that has gone longer without a start does.
4. **Choose that customer's job.** The highest priority goes first. Every 5 seconds of waiting count as one more step of priority, so an
   old job rises to the top in the end.
5. **Check the room.** The job starts if its CPU, its memory, a task slot and a process slot are free, without touching what is
   guaranteed to other lanes. If not, the next one in this order is tried.

A job that has waited 30 seconds and still does not fit may [collect room](/features/large-jobs/) until it does.

## An example

Three customers have work in the same lane. `acme` has the weight 3.

| Customer | Running | Weight | Running for its weight |
| --- | --- | --- | --- |
| `acme` | 3 | 3 | 1.0 |
| `globex` | 2 | 1 | 2.0 |
| `initech` | 0 | 1 | 0.0 |

The next starts go to `initech`, then `acme`, then `globex`. The number of waiting jobs plays no part, so 1,500 waiting jobs of `acme`
move nobody back. The [performance page](/docs/performance/#what-was-measured) measures that.

`initech` has two jobs waiting:

| Job | Priority | Has waited | Counts as |
| --- | --- | --- | --- |
| Monthly export | 0 | 60 seconds | 12 |
| Urgent export | 10 | 0 seconds | 10 |

The monthly export goes first, because it has waited long enough to overtake. If it needs 600 MiB and only 400 are free, the worker keeps
those 400 for it until enough has come together, because it has waited longer than 30 seconds.

## What you can set

| Setting | Where | Default |
| --- | --- | --- |
| Lane, priority, CPU and memory of a kind of job | `@jobs.job(...)` | `STANDARD`, 0, by [profile](/features/resource-budgets/#what-a-job-needs) |
| Priority of one job | `client.enqueue(..., priority=10)` | That of its kind |
| Weights and limits of customers | `SchedulingPolicy(tenant_weights=..., tenant_limits=...)` | 1, no limit |
| Seconds of waiting for one step of priority | `SchedulingPolicy(aging_seconds=...)` | 5 |
| Seconds before a job may collect room | `SchedulingPolicy(hold_after_seconds=...)` | 30 |
| What the worker may use | `WorkerBudget(...)` or `fairlane worker` | 4 CPUs, 2 GiB, 50 task slots, 2 processes |

```python
from fairlane import SchedulingPolicy, Worker

policy = SchedulingPolicy(tenant_weights={"acme": 3}, aging_seconds=10)
worker = Worker(client, jobs, policy=policy)
```

## Ask why a job waits

[`fairlane explain`](/features/explain/) names the rule that holds a job back.
