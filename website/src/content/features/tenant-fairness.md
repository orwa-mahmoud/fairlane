---
order: 1
topic: capacity
label: Fair turns for tenants
title: Stop one tenant's backlog from delaying others
description: "How a multi-tenant job queue stays fair when one tenant submits thousands of jobs: a limit for each tenant, turns between them, and room kept for urgent work."
answer: "Give every job a tenant. A limit for each tenant keeps one from filling the worker, in every mode. With CPU and memory, tenants also take turns without any setting."
elsewhere: "Hatchet can share its slots round robin over a key that you configure, DBOS has partitioned queues with a limit for each partition, and RQ has a worker that takes turns between queues you create. In Fairlane tenants share one queue, and take turns on a worker with CPU and memory."
---

## The problem

A queue that runs jobs in the order they arrive is fair to jobs, not to tenants. A tenant is one
company or workspace of an app that many share. When one submits 1,500 exports, the next one's single export
waits behind all of them.
This is known as the [noisy neighbor](/guides/noisy-neighbor/) problem.

## Name the tenant

The name also keeps its [jobs, keys and schedules](/features/multi-tenant-jobs/) apart:

```python
await client.enqueue(export, Export(year=2026), tenant="acme")
```

## Two ways to share

| | A limit for each tenant | Turns |
| --- | --- | --- |
| What it does | A tenant at its limit waits, and the next one goes on | The tenant that runs the least goes first |
| Works with | Every worker | A worker with [CPU and memory](/features/resource-budgets/) |
| You set | `tenant_rule` | Nothing. A weight gives a tenant more |

**A limit** protects tenants on every worker. Behind 1,500 jobs of one tenant that may run 15 of 16 places, the next tenant's job finds the
last place free and starts at once:

```python
policy = SchedulingPolicy(tenant_rule=TenantRule(jobs=15))
worker = Worker(client, jobs, policy=policy)
```

[Limits for a tenant](/features/tenant-limits/) shows how to give each plan its own.

**Turns** need no setting on a worker with CPU and memory. Inside a lane the tenant with the fewest running jobs goes first, and level
tenants take turns. A tenant with nothing running comes before every tenant that has something running, whatever their weights are.

Use both together when a new tenant must not wait for a running job to end. In [measurements](/docs/performance/) with both, the job of a
second tenant behind 1,500 others started after a median of 4 ms on SQLite and 12 ms on PostgreSQL.

## What should I use as the tenant?

Use the company or workspace. In an app without them, use the user, or leave the tenant out. The tenant is a text that you choose, and
it decides who shares with whom:

| Your app has | Use as the tenant |
| --- | --- |
| Companies or workspaces, with one user or many | The company or workspace |
| Users on their own | The user |
| Neither | No tenant |
| Work of the system itself, beside any of these | No tenant for those jobs |

Jobs without a tenant count together, like one tenant.

Users of one tenant share its limit and its turn. If each user should have a limit or a turn of their own, make the user the tenant, for
example `acme/user-7`. It then applies to each user and no longer to the company.

## Replies get a lane of their own

Sharing between tenants is not enough when long work fills the worker. Keep room for the work that someone waits for:

```ini
FAIRLANE_LANES=replies:10-60
```

```python
@jobs.job("reply", Question, lane="replies")
async def reply(context: JobContext, question: Question) -> str: ...
```

10 places are now always free for replies. [More about lanes](/features/priority-lanes/).

## See it happen

The [home page](/) plays back a real run in which one tenant has 1,500 exports waiting.
