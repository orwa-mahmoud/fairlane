---
order: 0
topic: capacity
label: Multi-tenant jobs
title: "Multi-tenant background jobs in Python"
description: "Name the tenant of each job, and one queue keeps turns, limits, keys, schedules and clean-up apart for every company or workspace that shares your app."
answer: "Give each job the name of its tenant. All tenants share one queue and the same workers, take turns, and have their own jobs, keys, schedules and limits."
---

## One name is enough

```python
await client.enqueue(export, Export(year=2026), tenant="acme")
```

A tenant is a company or workspace, with one user or many. You do not register it first, and a new one needs no new queue, worker or restart.
In the handler, `context.tenant` says whose job it is.

Leave the tenant out for work that belongs to nobody, such as a nightly clean-up:

```python
await client.enqueue(clean_files, CleanFiles(days=7))
```

Jobs without a tenant share one turn, one set of keys and their own schedules. A call that forgets the tenant finds only them, and never the job of a tenant.

## What does each tenant get?

| Each tenant has | What that means |
| --- | --- |
| [Its turn](/features/tenant-fairness/) | A backlog of one tenant does not hold up the others |
| [A limit and a share](/features/tenant-limits/) | Cap how many jobs it runs at once, or give it a larger part |
| Its own jobs | Reading, listing, cancelling and retrying need its name |
| Its own [idempotency keys](/features/idempotency-keys/) | Two tenants can both send `import-1`, and each gets its job |
| Its own [order](/features/ordered-jobs/) | An ordering key holds back jobs of the same tenant only |
| Its own [schedules](/features/schedules/) | The same name can exist for every tenant, each in its time zone |
| Its own [clean-up](/features/retention/) | Delete the finished jobs of one tenant and leave the rest |

## Show a tenant its own jobs

Take the tenant from the signed-in user and never from the request:

```python
job = await client.get(job_id, tenant=user.workspace)
if job is None:
    raise HTTPException(404)
```

A job of another tenant is reported as missing. [`explain`](/features/explain/) says why a job waits without naming anyone else.

## A schedule for each tenant

```python
await client.schedule(
    report,
    Report("sales"),
    name="weekly-report",
    tenant="acme",
    rule="0 8 * * MON",
    zone="Europe/Berlin",
)
```

Every workspace can have a `weekly-report` on Monday at eight in its own time zone.

## Do I need a queue for each tenant?

No. All tenants share one queue and take turns inside it. To separate kinds of work, such as replies and exports, use
[lanes](/features/priority-lanes/).

## What is not separated

- **Access to the database.** Tenants are separated by name only. Code that can reach the database can reach every tenant.
- **Storage.** The jobs of all tenants are in the same tables, and payloads are readable JSON. A tenant that must be fully apart needs a database and
  workers of its own.
- **Users of one tenant.** They do not take turns with each other. [What should I use as the tenant?](/features/tenant-fairness/#what-should-i-use-as-the-tenant)
