---
order: 4
topic: resources
label: "Noisy neighbors"
title: "Noisy neighbors in a multi-tenant job queue"
description: "One tenant's backlog, long jobs or memory use can slow down all the others. What a noisy neighbor does to a Python job queue, and how to stop it."
answer: "A noisy neighbor is a tenant whose work slows down the others. In a job queue you stop it with a limit for each tenant, turns between tenants, room kept for urgent work, and CPU and memory counted for large jobs."
---

## How does one tenant slow down the others?

A [tenant](/features/multi-tenant-jobs/) is one company or workspace of an app that many share. In a job queue it can get in the way of the others in four ways:

| One tenant | The others notice | What stops it in Fairlane |
| --- | --- | --- |
| Submits thousands of jobs | Their jobs wait behind the backlog | A limit for each tenant, or turns between them |
| Fills every place with long jobs | Nothing starts until one of them ends | A limit for each tenant, and room kept for urgent work |
| Runs several large jobs at once | The worker gets slow or is killed | CPU and memory for the worker and each job |
| Uses up the quota of an outside service | Their calls are refused | A limit for each tenant |

The name is used for every shared system, not only for queues. Microsoft lists it among the
[antipatterns of cloud design](https://learn.microsoft.com/en-us/azure/architecture/antipatterns/noisy-neighbor/noisy-neighbor).

## A backlog: set a limit

Name the tenant when you submit a job:

```python
await client.enqueue(export, Export(year=2026), tenant="acme")
```

Then say how much one tenant may run at once:

```python
from fairlane import SchedulingPolicy, TenantRule, Worker

policy = SchedulingPolicy(tenant_rule=TenantRule(jobs=8))
worker = Worker(client, jobs, policy=policy)
```

No tenant now runs more than eight jobs at a time, on all workers together. The rest of its backlog waits, and the jobs of other tenants
pass it. This works on every worker. A function can give [each plan its own limit](/features/tenant-limits/#a-limit-by-plan). The price is
that places can stay empty when only one tenant has work.

## Or let tenants take turns

On a worker with [CPU and memory](/features/resource-budgets/), tenants take turns without any setting. The one with the fewest running
jobs goes first, however many jobs another one has waiting.

![Two plans for three slots. By arrival, the job of globex runs after all twelve jobs of acme. In turns, it runs in the next free slot after the first three.](/images/turns.svg)

The [example with two tenants](/docs/examples/#tenants) shows it on your own computer. Behind 1,500 waiting jobs of one tenant that could
use 15 of 16 places, the job of a second tenant started after 12 ms on PostgreSQL. The
[performance page](/docs/performance/#what-was-measured) has the other databases.

Turns count when a place becomes free. If one tenant's long jobs hold every place, the next tenant waits for the first of them to end. A
limit keeps some open, so use both when that wait is too long.

## Urgent work: keep room for it

Put work that someone is waiting for into a lane of its own, and keep room for it:

```ini
FAIRLANE_LANES=replies:10-60
```

```python
@jobs.job("reply", Question, lane="replies")
async def reply(context: JobContext, question: Question) -> str: ...
```

10 places are always free for this [lane](/features/priority-lanes/), so exports cannot take them all.

## Large jobs: count CPU and memory

Give the worker its [CPU and memory](/features/resource-budgets/) and say what each job needs. It then starts only when that much is free:

```python
@jobs.job(
    "import",
    Import,
    cpu_millicores=1000,
    memory_mib=600,
)
async def run_import(context: JobContext, data: Import) -> None: ...
```

These numbers are a plan. Fairlane cannot stop a job that uses more, so give the container a limit as well.

## Which tenant is it?

Ask why a job waits, and look at what a tenant has running:

```sh
fairlane explain JOB_ID --tenant globex
fairlane list --state running --tenant acme
```

The [metrics](/features/metrics/) show how long the oldest job of each lane has waited. They contain no tenant names.

## Which other systems give tenants turns?

Three other systems have turns or shares as well:

| System | How | What it leaves to you |
| --- | --- | --- |
| [Amazon SQS fair queues](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/sqs-fair-queues.html) | A message group names the tenant. When one has far more messages in work than the others, theirs are delivered first | It does not limit how much one tenant may consume |
| [Temporal](https://docs.temporal.io/design-patterns/fairness) | A fairness key and a weight with each task | Fairness does not count how long a task runs, or CPU and memory |
| [pgsq](https://github.com/kafkaigiken/pgsq) for Django's Tasks | A number of slots for each tenant, three unless you change it | It works with Django only |

Taken from their documentation on 22 December 2026.

## What tenants still share

- **The worker's process.** A handler that blocks the event loop holds up everybody. Run [CPU-heavy work](/guides/cpu-bound-jobs/) in a child process.
- **The database.** If a tenant must be fully apart, give it a database and workers of its own.
- **Users of one tenant** share its limit and its turn. [Choose what the tenant is](/features/tenant-fairness/#what-should-i-use-as-the-tenant).
