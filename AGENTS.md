# Fairlane contributor guide

## Engineering principles

- Keep the implementation small and readable. Use names that describe the job, decision or outcome. Prefer a short function with a clear responsibility over an extra layer.
- Define each policy, configuration key, default, unit and public type once. Reuse the same use cases from the SDK and CLI. Share behaviour and contract tests across backends.
- Test observable behaviour. Every test should catch a failure a caller or operator could encounter. Coverage helps locate risk. A percentage alone is never a reason to add a test.

## Package layout

```text
src/fairlane/
├── domain/                the rules, the words and the ports. Plain Python
│   ├── jobs/              jobs, states, retries, retention and the port `JobStore`
│   ├── scheduling/        which job starts next, room, lanes, tenants, size of a worker
│   ├── schedules/         recurring jobs
│   ├── idempotency/       repeated submissions
│   └── bridges/           envelopes, routes, events and the two ports of a broker
├── application/           one use case per file: claim, execute, settle, recover
│   └── bridges/           receive messages, send events
├── infrastructure/        adapters
│   ├── persistence/       one file per database on shared portable SQL
│   ├── brokers/           one folder per broker
│   ├── execution/         async handlers and child processes
│   ├── wakeup/            Redis
│   ├── server/            the size of the computer or container
│   └── telemetry/         OpenTelemetry
├── configuration/         settings, units, checks and defaults
├── bootstrap/             chooses adapters and connects the parts
├── sdk/                   what a developer uses in Python
├── cli/                   the command `fairlane`
└── ui/                    the admin page and its API
```

Imports point inwards:

| Folder | May import |
| --- | --- |
| `domain` | `errors.py` and the small modules whose names start with an underscore |
| `application`, `infrastructure`, `configuration` | the same and `domain`, never each other |
| `bootstrap` | all of the above |
| `sdk` | `bootstrap`, `configuration`, `application`, `domain` |
| `cli`, `ui` | `sdk`, `bootstrap`, `configuration`, `domain`. The command `fairlane ui` starts the page, so `cli` may import `ui` |

- **Domain** owns states, legal transitions, replay identity and scheduling. Keep fairness, priority aging and resource accounting deterministic. Pass time and available capacity explicitly. Keep databases, networks and frameworks out.
- **Application** runs a use case: it asks the domain and calls ports. It holds no SQL and no rule that belongs to a job.
- **Infrastructure** translates between a port and a driver, and decides nothing. Driver errors become errors of Fairlane in the adapter.
- **Bootstrap** is the only place that knows which adapter belongs to a URL or a setting.
- Importing `fairlane` works without any optional driver and without a network.

### Add a database

Write one file in `infrastructure/persistence/` on top of `SqlStore`, with the dialect, the pool and the locking of that database. Add its driver and scheme in `bootstrap/backends.py`, its case in `bootstrap/stores.py`, its extra in `pyproject.toml` and its server in `tests/support/`. The contract tests run on it with `--engine`.

### Add a broker

Write a folder in `infrastructure/brokers/` with `settings.py`, `connection.py`, `incoming.py` and `outgoing.py`. The last two implement `IncomingMessages` and `EventPublisher` of `domain/bridges/brokers.py`. Add its driver in `bootstrap/backends.py`, its cases in `bootstrap/brokers.py`, its settings to `fairlane/brokers.py`, its extra in `pyproject.toml` and its server in `tests/support/brokers/`. The contract tests run on it with `--broker`. Duplicates, tenants, routes, refused messages, retries and order belong to the shared bridge, never to an adapter.

## Website

- `website/` is a static Astro site. Its documentation, changelog and examples pages are built from `README.md`, `docs/`, `CHANGELOG.md` and `examples/`, so change the text there. Pages of their own live in `website/src/`, and addresses and identifiers in `website/src/site.mjs`.
- Run `npm ci`, `npm run check` and `npm run build` in `website/`. The build checks titles, links, anchors, structured data and the sharing cards. After a change to a page title run `npm run cards`.
- The home page plays back a recorded run. Record it again with `uv run --locked python -m tools.site_run website/src/data/run.json` when scheduling changes.
- The picture in `docs/images/` is drawn by code. Draw it again with `uv run --locked python -m tools.figures docs/images` after a change to `tools/figures.py`.
- The reference is written from docstrings, signatures and the command line's help. Describe a public name where it is defined, then run `uv run --locked python -m tools.site_reference website/src/data/reference.json`.

## Reliability and isolation

- Commit durable intent before acknowledging work. Preserve caller-owned transaction boundaries. Treat notifications as hints. A dropped or repeated wake-up must leave the database authoritative.
- Scope identity, replay and ordering by tenant and operation. Reject a reused key with different input. Use bound SQL and validated handler registrations. Keep secrets and sensitive payloads out of errors and logs.
- Keep claims short and atomic. Fence renewals and completion against stale attempts. Release pooled connections before handler execution, external I/O, backoff or CPU work. Never pass request sessions to workers. Verify release while jobs are still waiting.
- Preserve per-key order, limits and turns of tenants, room kept for a lane and progress for eligible heavy jobs. Account for CPU, memory and concurrency independently. Keep blocking work off the event loop.
- Distinguish duplicate submission protection from external delivery. Reconcile uncertain effects before retrying an unsafe operation. Preserve exception causes and log the full failure once at the handling boundary with safe context.

## Development and verification

- Use uv-managed Python and one `pyproject.toml` and `uv.lock`. Run `uv sync --locked` with the extras under test. Keep runtime drivers optional. Check dependency changes with `uv lock --check`.
- After reviewing a change, run `uv run --locked ruff format --check`, `uv run --locked ruff check` and `uv run --locked mypy` on affected paths. Run `uv run --locked pytest -q` with the relevant test paths. Include direct consumers of changed public contracts. For documentation changes check affected links and executable examples.
- Exercise success, realistic failures and recovery through public entry points. Coordinate races with barriers or controlled clocks. Avoid tests that pin prose, internal call order or arbitrary timing. Investigate failing assertions. Keep diagnostics enabled and fix the cause.
- Use isolated data and least-privileged credentials. Exercise persistence changes against the affected real engines, including rollback, schema drift and replay. Keep slow compatibility matrices, fault injection, sustained load and release rehearsals separate from ordinary push checks.
- For distribution changes run `uv build` and verify clean wheel and source installs outside the checkout. Test the documented SDK, CLI and optional dependencies. Report the commands run, results and any unverified configurations. Keep public changes focused on behaviour and evidence.
