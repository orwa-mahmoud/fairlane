# Fairlane contributor guide

## Engineering principles

- Keep the implementation small and readable. Use names that describe the job, decision or outcome. Prefer a short function with a clear responsibility over an extra layer.
- Define each policy, configuration key, default, unit and public type once. Reuse the same use cases from the SDK and CLI. Share behaviour and contract tests across backends.
- Test observable behaviour. Every test should catch a failure a caller or operator could encounter. Coverage helps locate risk. A percentage alone is never a reason to add a test.

## Package layout

Use these paths as features are implemented. Create each module with its first working implementation. Keep closely related additions in the owning module until a separate responsibility warrants a split.

```text
src/fairlane/
├── domain/
│   ├── jobs/
│   │   ├── entities.py
│   │   ├── ports.py
│   │   └── policies.py
│   ├── scheduling/
│   │   ├── ports.py
│   │   ├── weighted_picker.py
│   │   ├── fairness.py
│   │   ├── priority.py
│   │   └── resources.py
│   └── idempotency/
│       ├── entities.py
│       └── ports.py
├── application/
│   ├── enqueue.py
│   ├── claim.py
│   ├── execute.py
│   ├── recover.py
│   └── schedule.py
├── infrastructure/
│   ├── persistence/
│   │   ├── postgres.py
│   │   ├── mysql.py
│   │   ├── sqlite.py
│   │   └── sqlserver.py
│   ├── execution/
│   │   ├── async_executor.py
│   │   └── process_executor.py
│   └── wakeup/
│       ├── postgres.py
│       ├── redis.py
│       └── polling.py
├── bootstrap/
├── configuration/
└── sdk/
```

- **Domain** owns job state, legal transitions, replay identity, scheduling contracts and the Python picker. Keep fairness, priority aging and resource accounting deterministic. Pass time and available capacity explicitly. Keep database, network and framework imports out of policy.
- **Application** orchestrates submission, claims, execution, recovery and schedules. Define a port beside the use case when only that use case needs it. Keep repository and scheduling contracts with their domain owners.
- **Infrastructure** owns SQL, migrations, transaction mechanics, driver error translation, execution and wake-ups. Prefer one cohesive adapter per database. A new backend implements the same contracts without adding driver branches to the picker or use cases.
- **Configuration** defines typed settings, units, validation and defaults. **Bootstrap** selects adapters and the scheduler, wires dependencies and manages resource ownership. **SDK** exposes typed public operations. Keep CLI parsing and presentation at the boundary. Importing the package must work without unused drivers or network access.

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
