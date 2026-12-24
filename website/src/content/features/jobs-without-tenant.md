---
order: 0.5
topic: capacity
label: Jobs without a tenant
title: "Background jobs without a tenant"
description: "Nightly clean-ups, system jobs and apps for one company need no tenant. Leave it out, and mix both kinds of jobs in one queue."
answer: "Leave tenant= out. The job then belongs to no tenant, counts together with the other jobs like it, and is found by every call that names no tenant either."
---

## Leave it out

```python
await client.enqueue(clean_files, CleanFiles(days=7))
```

The same goes for a schedule of the system itself:

```python
await client.schedule(
    clean_files,
    CleanFiles(days=7),
    name="clean-files",
    rule="0 3 * * *",
    zone="UTC",
)
```

In the handler `context.tenant` is `None`.

## Which form fits my app?

| Your app has | You write |
| --- | --- |
| No users, or one company | `client.enqueue(job, data)` |
| Users, but no companies | `client.enqueue(job, data, owner="user-17")` |
| Companies with users | `client.enqueue(job, data, tenant="acme", owner="user-17")` |
| Work of the system beside any of these | `client.enqueue(job, data)` for that work |

You can mix them in one queue. `owner` says [which user a job is for](/features/my-jobs/).

## What does a forgotten tenant do?

Nothing dangerous. A call without a tenant means the jobs that have none, and never the jobs of any tenant:

```python
await client.jobs()  # jobs without a tenant
await client.jobs(tenant="acme")  # jobs of one tenant
await client.jobs(tenant=ALL)  # every job, asked for by name
```

On the command line the last one is `fairlane list --all-tenants`. A job of `acme` that is asked for without its tenant is reported as missing.

## How do they share with tenants?

Jobs without a tenant are one group. It has one [limit](/features/tenant-limits/) and takes its turn like one tenant. An app that uses no
tenants has only this group, so nobody is limited or takes turns unless you say so.

To keep places free for the work of the system, give it a lane of its own:

```ini
FAIRLANE_LANES=platform:2-10
```

A [rule for each tenant](/features/tenant-limits/) gets `None` for these jobs, so they can have a limit or a weight of their own.

A [complete program](/docs/examples/#without_tenants) mixes jobs of the system with those of a company.
