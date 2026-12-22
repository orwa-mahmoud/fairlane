---
order: 3
topic: tasks
label: "Generate reports"
title: "Generate PDF and CSV reports in the background"
description: "Build large reports and exports in Python without blocking the web app. Return at once, run in a child process, and let the customer collect the file."
answer: "Return the job's id at once, build the file in a compute job in the heavy lane, store it where your files live, and return its address as the job's result."
---

## The job

```python
from dataclasses import dataclass

from fairlane import ComputeContext, JobRegistry, Lane, Profile, Resources

jobs = JobRegistry()


@dataclass
class Report:
    account: int
    month: str


@jobs.job(
    "build-report",
    Report,
    profile=Profile.COMPUTE,
    lane=Lane.HEAVY,
    timeout_seconds=600,
    demand=Resources(cpu_millicores=1000, memory_mib=512, tasks=1, processes=1),
)
def build_report(context: ComputeContext, report: Report) -> str:
    path = f"reports/{report.account}-{report.month}.csv"
    # Build the file here, and store it where every server can read it.
    return path


job = await client.enqueue(
    build_report,
    Report(account=7, month="2026-12"),
    tenant="acme",
    idempotency_key="report-7-2026-12",
)
```

- The **compute profile** runs the function in a child process, so layout and compression cannot freeze other jobs.
- The **heavy lane** keeps reports from taking the slots of [work that someone waits for](/features/priority-lanes/).
- The **key** means that five impatient clicks build one report.

## Store the file outside the job

A result may be at most 64 KiB, so return an address and not the file. Use a name that follows from the payload, as above. If the job runs twice, it writes the same
file again and leaves no orphan.

## Tell the customer

```python
from fairlane import JobState

report = await client.get(job.job_id, tenant="acme")
ready = report.state is JobState.SUCCEEDED
```

Let the page ask every few seconds, or let the job submit an [email](/guides/send-emails/) when it is done. When one customer orders a hundred reports,
[the others still get theirs](/features/tenant-fairness/).
