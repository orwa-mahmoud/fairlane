---
order: 0
topic: capacity
label: Multi-tenant jobs
title: "Multi-tenant background jobs in Python"
description: "Name the tenant of each job, and one queue keeps limits, turns, keys, schedules and clean-up apart for every company or workspace that shares your app."
answer: "Give each job the name of its tenant. All tenants share one queue and the same workers, and have their own jobs, keys, schedules and limits."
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

Jobs without a tenant share one limit, one set of keys and their own schedules. A call that forgets the tenant finds only them, and never the job of a tenant.

## What does each tenant get?

| Each tenant has | What that means |
| --- | --- |
| [A limit](/features/tenant-limits/) | Cap how many jobs it runs at once by its plan, so its backlog does not hold up the others |
| [Its turn](/features/tenant-fairness/) | On a worker with CPU and memory, tenants take turns, and a weight gives one a larger part |
| Its own jobs | Reading, listing, cancelling and retrying need its name |
| Its own [idempotency keys](/features/idempotency-keys/) | Two tenants can both send `import-1`, and each gets its job |
| Its own [order](/features/ordered-jobs/) | An ordering key holds back jobs of the same tenant only |
| Its own [schedules](/features/schedules/) | The same name can exist for every tenant, each in its time zone |
| Its own [clean-up](/features/retention/) | Delete its finished jobs, or [everything of it](/features/retention/#when-a-tenant-leaves) when it leaves |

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

No. All tenants share one queue, and [a limit or turns](/features/tenant-fairness/) keep one from holding up the others. To separate kinds of work, such as replies and exports, use
[lanes](/features/priority-lanes/).

## Can the database keep them apart?

Yes, on PostgreSQL. A guarded database user sees only the rows of the tenant that its transaction names, also in your own SQL:

```sh
fairlane migrate --guard-user app --guard-setting app.tenant
```

A transaction that forgets the tenant sees nothing. [The guide](/docs/databases/#let-postgresql-keep-tenants-apart) shows how to create the
user, and which one the workers use.

## What is not separated

- **Access to the database.** Without that guard, tenants are separated by name only, and code that can reach the database can reach every
  tenant.
- **Storage.** The jobs of all tenants are in the same tables, and payloads are readable JSON. A tenant that must be fully apart needs a database and
  workers of its own.
- **Users of one tenant.** They share its limit and its turn. [What should I use as the tenant?](/features/tenant-fairness/#what-should-i-use-as-the-tenant)
