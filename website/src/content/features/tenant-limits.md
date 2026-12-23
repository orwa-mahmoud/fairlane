---
order: 5
topic: capacity
label: Limits for a tenant
title: "Limit concurrent jobs per tenant in Python"
description: "Cap how many background jobs one tenant runs at once across all workers, or give a large tenant a bigger share, without a queue for each of them."
answer: "Pass a SchedulingPolicy to the worker. tenant_limits caps the running jobs of each tenant in a lane across all workers, and tenant_weights gives named tenants a larger share."
---

## A cap for everyone

```python
from fairlane import Lane, SchedulingPolicy, Worker

worker = Worker(
    client,
    jobs,
    policy=SchedulingPolicy(tenant_limits={Lane.STANDARD: 5, Lane.HEAVY: 1}),
)
```

No tenant now runs more than five standard jobs and one heavy job at the same time. The limit counts the jobs on all workers, not on this
one alone, so adding workers does not raise it. Give every worker the same policy.

## What counts as running

The limit counts jobs at work. When a job's work ends, its place is free at once and the tenant's next job can start. The end is saved
in the database right after. For that moment, which is a few milliseconds, the admin page and `client.jobs()` can show more running
jobs than the limit. If the end cannot be saved, they show it until the job's [lease](/features/crash-recovery/) ends.

## A larger share for some

```python
policy = SchedulingPolicy(tenant_weights={"acme": 3})
```

While others are waiting, `acme` gets about three times the running jobs of a tenant that is not listed. When nobody else waits, anyone
may use what is free.

## Do you need a limit at all?

Fairness needs no limit: [tenants take turns](/features/tenant-fairness/) by default. A limit makes sense when

- a job of another tenant has to start at once, without waiting until one of the running jobs ends,
- a tenant's jobs all call that tenant's own slow system,
- an external service allows a number of parallel calls for each account, or
- the contract says so.

A limit leaves capacity unused when only one tenant has work. That is its price.

## See it work

A job held back by a limit says so:

```sh
fairlane explain JOB_ID --tenant acme
```

The reason is `tenant_limit`.
