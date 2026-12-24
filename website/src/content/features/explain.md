---
order: 1
topic: operation
label: Explain a waiting job
title: Find out why a background job is not running
description: One command says whether a job is delayed, blocked by another, waiting for capacity, too large for every worker or without a handler, and what to do.
answer: Run fairlane explain with the job's id. It names one reason, such as no_worker or ordering, and each reason has one next step.
elsewhere: "A command that names why one job is waiting was not found in the documentation of the ten queues in the comparison."
---

## Ask for the reason

```sh
fairlane explain JOB_ID --tenant acme
```

```text
state    waiting
reason   no_worker
summary  No worker is running.
```

## Reasons that need nothing from you

- **`delayed`**: the job is not due yet. `starts_after` says when it is.
- **`queued`**: other work goes first.
- **`busy`** and **`protected`**: all the room the job may use is taken. Wait, or add workers. `short_of` names
  the scarce resource.

## Reasons that need a change

- **`no_worker`** and **`unserved_lane`**: start a worker for the job's lane.
- **`no_handler`**: no running worker knows this kind and payload version. Deploy one that does.
- **`unschedulable`**: the job needs more than any worker has. Start a larger worker, or cancel the job.
- **`ordering`**: an earlier job with the same ordering key comes first. Look at the job in `blocked_by`. If
  that one is `uncertain`, [resolve it](/features/uncertain-jobs/#say-what-happened).
- **`lane_limit`**: the lane already uses the most it may. Wait, or raise its second number in `FAIRLANE_LANES`.
- **`compute_limit`**: calculation jobs already use the most they may. Wait, or raise `FAIRLANE_COMPUTE_MAX`.
- **`memory_in_use`**: more memory is really in use than `FAIRLANE_PAUSE_ABOVE_MEMORY` allows. Wait, and state in
  `memory_mib` what the jobs really use.
- **`tenant_limit`**: the tenant has as many running jobs as it may have. Wait, or raise its limit.
- **`over_tenant_limit`**: the job alone needs more than its tenant may use. Raise the limit, or cancel the job.
- **`tenant_rule_failed`**: your `tenant_rule` function failed. The worker's log says why.

## The worker is lost

If a worker died, its job is taken over when the lease ends, at most `FAIRLANE_LEASE_SECONDS` after the last
renewal. **`worker_lost`** means that this time has passed and nobody has taken the job over. If that lasts, no
worker is running: start one, or cancel the job. `fairlane workers` lists them, and `lost` means that a worker
stopped reporting.

## The same from Python

```python
explanation = await client.explain(job_id, tenant="acme")
```

Put `--json` before the command to read the answer in another program.
