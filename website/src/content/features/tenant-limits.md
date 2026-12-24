---
order: 5
topic: capacity
label: Limits for a tenant
title: "Limit concurrent jobs per tenant in Python"
description: "Cap how many background jobs one tenant runs at once across all workers, by its plan. One rule sets the limit and the share, without a queue for each tenant."
answer: "Pass a tenant_rule to the worker: one TenantRule for every tenant, or a function that returns the rule of each. Free runs 2 jobs at once and pro runs 20, counted across all workers."
---

## A cap for everyone

```python
from fairlane import SchedulingPolicy, TenantRule, Worker

worker = Worker(
    client,
    jobs,
    policy=SchedulingPolicy(tenant_rule=TenantRule(jobs=5)),
)
```

No tenant now runs more than five jobs at the same time. The limit counts the jobs on all workers, not on this one alone, so adding workers
does not raise it. Give every worker the same rule. It works on every worker, whether it counts jobs or CPU and memory.

## A limit by plan

Pass a function, and each tenant gets its own rule:

```python
FREE = TenantRule(jobs=2)
PRO = TenantRule(jobs=20, weight=10)
plans = {"acme": "pro"}


def rule_of(tenant: str | None) -> TenantRule:
    return PRO if plans.get(tenant) == "pro" else FREE


policy = SchedulingPolicy(tenant_rule=rule_of)
```

A new plan counts from the next start, without a restart. The function is called often, so keep the plans in memory and do not ask a
database in it. If it fails for a tenant, that tenant's jobs wait, the log has the error, and the others go on.

## What a rule can hold

| Field | What it sets |
| --- | --- |
| `jobs=5` | The most jobs at once, over all lanes |
| `lanes={"reports": 1}` | The most jobs at once in one lane |
| `cpu_millicores=`, `memory_mib=` | The most its running jobs may need together, on a worker with [CPU and memory](/features/resource-budgets/) |
| `weight=10` | Its share while others wait, on a worker with CPU and memory |

What is not set has no limit.

## What counts as running

The limit counts jobs at work. When a job's work ends, its place is free at once and the tenant's next job can start. The end is saved
in the database right after. For that moment, which is a few milliseconds, the admin page and `client.jobs()` can show more running
jobs than the limit. If the end cannot be saved, they show it until the job's [lease](/features/crash-recovery/) ends.

## A larger share

On a worker with CPU and memory, [tenants take turns](/features/tenant-fairness/), and a weight makes a turn larger. While others wait, a
tenant with the weight 10 gets about ten times the running jobs of one with the weight 1. The small one still gets its first job at the
next free place, before the large one gets another. When nobody else waits, anyone may use what is free.

## Do you need a limit?

On a worker that counts jobs, a limit is what keeps one tenant's backlog from holding up the others. With CPU and memory they take turns
by themselves, and a limit makes sense when

- a job of another tenant has to start at once, without waiting until one of the running jobs ends,
- a tenant's jobs all call that tenant's own slow system,
- an external service allows a number of parallel calls for each account, or
- the plan or the contract says so.

A limit leaves places unused when only one tenant has work. That is its price.

## See it work

A job held back by a limit says so:

```sh
fairlane explain JOB_ID --tenant acme
```

The reason is `tenant_limit`.
