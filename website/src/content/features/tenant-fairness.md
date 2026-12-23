---
order: 1
topic: capacity
label: Fair turns for tenants
title: Stop one tenant's backlog from delaying others
description: "How a multi-tenant job queue stays fair when one tenant submits thousands of jobs: turns between tenants, lanes with guaranteed slots, and limits."
answer: Give every job a tenant and a lane. Tenants take turns inside a lane, and each lane keeps capacity that the others cannot take, so a backlog delays only its owner.
elsewhere: "Hatchet can share its slots round robin over a key that you configure, DBOS has partitioned queues with a limit for each partition, and RQ has a worker that takes turns between queues you create. In Fairlane tenants take turns by default and share one queue."
---

## The problem

A queue that runs jobs in the order they arrive is fair to jobs, not to tenants. A tenant is one
company or workspace of an app that many share. When one submits 1,500 exports, the next one's single export
waits behind all of them.
This is known as the [noisy neighbor](/guides/noisy-neighbor/) problem.

## Tenants take turns

Name the tenant when you submit a job. The name also keeps its [jobs, keys and schedules](/features/multi-tenant-jobs/) apart:

```python
await client.enqueue(export, Export(year=2026), tenant="acme")
```

Inside a lane the tenant with the fewest running jobs goes first, and level tenants take turns. In
[measurements](/docs/performance/) with 1,500 jobs of one tenant waiting and a [free place](/features/tenant-limits/) for others, the job of a second
tenant started after a median of 4 ms on SQLite and 12 ms on PostgreSQL.

## What should I use as the tenant?

Use the company or workspace. In an app without them, use the user, or leave the tenant out. The tenant is a text that you choose, and
it decides who takes turns with whom:

| Your app has | Use as the tenant |
| --- | --- |
| Companies or workspaces, with one user or many | The company or workspace |
| Users on their own | The user |
| Neither | No tenant |
| Work of the system itself, beside any of these | No tenant for those jobs |

Jobs without a tenant take their turn together, like one tenant.

Users of one tenant do not take turns with each other. Their jobs run by priority and waiting time. If each user should have a turn,
make the user the tenant, for example `acme/user-7`. Limits and weights then apply to each user and no longer to the company.

## Replies get a lane of their own

Turns are not enough when all slots are busy with long work. Put work that someone is waiting for into the
interactive lane:

```python
@jobs.job("reply", Question, lane=Lane.INTERACTIVE)
async def reply(context: JobContext, question: Question) -> str: ...
```

A shared worker guarantees each lane a quarter of its CPU, memory and slots. The rest goes to whoever needs
it. A guarantee that is not in use stays free, because running jobs are never interrupted.

## Large jobs are not passed over

Small jobs could overtake a large one for ever, since they always fit first. After 30 seconds the job whose
turn it is may collect capacity as other jobs end, until it fits. This holds as long as running jobs end, so
give jobs a `timeout_seconds`.

## Weights and limits

`SchedulingPolicy` sets a weight or a limit for a tenant. Priority orders the jobs of one tenant inside a
lane. It never moves a job ahead of another tenant.

## See it happen

The [home page](/) plays back a real run in which one tenant has 1,500 exports waiting.
