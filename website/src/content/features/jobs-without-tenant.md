---
order: 0.5
topic: capacity
label: Jobs without a tenant
title: "Background jobs without a tenant"
description: "Nightly clean-ups, system jobs and apps for one company need no tenant. Leave it out, and mix both kinds of jobs in one queue."
answer: "Leave tenant= out. The job then belongs to no tenant, takes its turn with the other jobs like it, and is found by every call that names no tenant either."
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
await client.jobs()              # jobs without a tenant
await client.jobs(tenant="acme") # jobs of one tenant
await client.jobs(tenant=ALL)    # every job, asked for by name
```

On the command line the last one is `fairlane list --all-tenants`. A job of `acme` that is asked for without its tenant is reported as missing.

## How do they take turns?

Jobs without a tenant are one group, and the group takes its turn like one tenant. An app that uses no tenants has only this group, so
its jobs run by priority and then in the order in which they were submitted.

To give the group a larger share beside your tenants, set a weight for `None`:

```python
policy = SchedulingPolicy(tenant_weights={None: 3})
```

A [complete program](/docs/examples/#without_tenants) mixes jobs of the system with those of a company.
