---
order: 5
topic: operation
label: Retention
title: "Clean up old background jobs in your database"
description: "Keep the jobs table small. Preview what would be deleted, choose how long to keep results, failures and keys, and delete everything of a tenant that leaves."
answer: "Run fairlane cleanup to count what has expired and add --delete to remove it. Waiting, running and uncertain jobs are never deleted, and nothing goes before you ask."
---

## Look first

```sh
fairlane cleanup --all-tenants
fairlane cleanup --all-tenants --delete
```

The first command only counts.

| Rows | Kept for |
| --- | --- |
| Succeeded jobs and their results | 7 days |
| Failed and cancelled jobs | 30 days |
| History | 30 days |
| Idempotency keys | 30 days |

Change them with `--succeeded-days`, `--failed-days`, `--history-days` and `--key-days`.

## Do it every night

Run the command from your system's scheduler, or call it from a program of your own:

```python
from fairlane import ALL, Retention

retention = Retention(succeeded_days=3, key_days=60)
print(await client.preview_cleanup(retention, tenant=ALL))
await client.clean_up(retention, tenant=ALL)
```

## Keep keys longer than callers retry

An idempotency key stops a second job only as long as it is remembered. If a partner may repeat a webhook for 45 days, keep keys for more than 45 days.

## When a tenant leaves

Delete everything of it: jobs in every state with their results and history, keys and schedules.

```sh
fairlane delete-tenant acme
fairlane delete-tenant acme --delete --actor orla
```

The first command only counts. The second asks for the tenant's name again, because this cannot be undone. A running job is asked to stop, and
the command says how many are left, so [run it again](/docs/operations/#delete-everything-of-one-tenant) once they have ended.

To remove only finished work of one tenant by the rules above, use `fairlane cleanup --tenant acme --delete`.

## Does a full table slow the queue down?

Workers look for waiting jobs, and [the measurements](/docs/performance/) were made with up to 100,000 of them. Finished rows cost storage and backup time.
