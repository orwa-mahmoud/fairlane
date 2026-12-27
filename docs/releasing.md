# Compatibility and releases

## What a version promises

Fairlane follows semantic versioning, with the rule for versions before 1.0: a new minor version
(0.2.0) may change the public interface, and a patch (0.1.1) does not.

The public interface is:

- everything exported from `fairlane`, `fairlane.brokers`, `fairlane.errors`, `fairlane.sqlite` and
  `fairlane.sqlserver`;
- the `fairlane` command: its options, exit codes and `--json` documents, which may gain fields;
- the `FAIRLANE_` variables and the names of metrics.

Other modules and the tables themselves are internal.

## Tables

Each release knows one schema version, and each change to the tables stores the oldest version whose
releases can still work with the result. A release accepts newer tables when every change it does not
know allows it, so its workers go on beside newer ones. Otherwise its workers refuse to start, and
the message says to upgrade Fairlane. A release whose tables are too old asks for `fairlane migrate`.

A change that only adds something, such as a column that may be empty, allows the releases before it.
A change that does not is named in the [changelog](../CHANGELOG.md). Stop the workers before you run
`fairlane migrate` for it, because a running worker does not check the tables again. Releases 0.1.x
accept only their own tables, so stop their workers for any change.

Upgrades add to what is stored and have no automatic way back.

**To go back to an earlier release**, restore the backup that was taken before `migrate`. Jobs
submitted since then are lost with it, so decide quickly. When the earlier release accepts the
tables, which its `fairlane check` tells, installing it is enough.

## Prepare a release

1. Set the version in `pyproject.toml` and the heading in [CHANGELOG.md](../CHANGELOG.md).
2. Set the `FAIRLANE_TEST_*` variables to servers that are set aside for tests.
3. Run `uv run --locked --all-extras python checks.py release`. It ends with `every check passed`,
   or names what has no proof. Do not release without the first answer.
4. Run `uv run --locked python -m tools.distribution`. It builds both archives and installs them
   outside the repository.
5. Compare the status in the [README](../README.md) and the [database guide](databases.md) with the
   evidence.
6. Push the tag of the version, such as `v0.1.0`. The workflow `publish.yml` builds the archives from
   it, repeats step 4 and uploads them to PyPI, and the web component to npm.

## Withdraw a release

Published files cannot be replaced. Yank the version on the package index, which keeps existing
installations working and hides it from new ones, and publish a corrected patch version.
