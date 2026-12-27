---
order: 3.5
topic: operation
label: OpenTelemetry
title: "OpenTelemetry traces for Python background jobs"
description: "Add one observer to a worker and each attempt of a job becomes a span in the trace of the request that started it, with metrics beside it."
answer: "Pass OpenTelemetry() to the observers of a worker and give each job the traceparent of the request as its correlation_id. The attempts then stand in the same trace as the request."
---

## Turn it on

```sh
pip install "fairlane[opentelemetry]"
```

```python
from fairlane import OpenTelemetry, Worker

worker = Worker(client, jobs, observers=[OpenTelemetry()])
```

Fairlane uses the OpenTelemetry API. The exporter, the endpoint and the sampling are those of your application, set up with the OpenTelemetry SDK.

## Join the trace of the request

```python
from opentelemetry.propagate import inject

carrier: dict[str, str] = {}
inject(carrier)
await client.enqueue(export, payload, correlation_id=carrier.get("traceparent"))
```

Every attempt becomes one span from its start to its end. A second attempt is a second span in the same trace. Any other `correlation_id` is an
attribute of the span.

## What is recorded

| On a span | Never |
| --- | --- |
| Kind, lane, attempt, outcome and job id | Payloads, results and error texts |
| Tenant and owner, when you ask for them with `include_tenant` and `include_owner` | |

The metrics count the same as [those for Prometheus](/features/metrics/), with names such as `fairlane.attempts` and `fairlane.start_delay`. Tenants, owners
and job ids are never on a metric.

## When the collector is slow

Observers run in the background. A slow one loses events, which are counted, and never delays a job.
