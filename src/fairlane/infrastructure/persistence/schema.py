"""The tables every adapter creates, and values shared by their rows.

Each statement is written once. An adapter supplies the names its database gives to the types.
"""

from dataclasses import asdict, dataclass
from datetime import UTC, datetime, timedelta
from typing import Final

_EPOCH: Final = datetime(1970, 1, 1, tzinfo=UTC)
_MICROSECOND: Final = timedelta(microseconds=1)


@dataclass(frozen=True, slots=True, kw_only=True)
class TypeNames:
    """What one database calls the column types and table options the schema uses."""

    sequence: str
    """A primary key that grows with every row."""
    code: str
    """A job id, state, lane or event: short text that Fairlane chose."""
    name: str
    """Text of up to 100 characters, compared exactly."""
    key: str
    """Text of up to 200 characters, compared exactly."""
    text: str
    """Text of any length, never compared."""
    number: str
    instant: str
    """Microseconds since 1970, which need 64 bits."""
    keyed_table: str = ""
    """Options of a table that is only read through its primary key."""
    table: str = ""
    """Options of every other table."""
    where_active: str = ""
    """Limits a unique index to rows with a value, where the database does not do so itself."""
    where_owned: str = ""
    """Limits an index to jobs with an owner, where the database can do so."""
    of_jobs: str = ""
    """Names the table of an index that is dropped, where the database asks for it."""
    extra: tuple[str, ...] = ()
    """Statements for tables that only this database needs."""


MIGRATIONS: Final[dict[int, tuple[str, ...]]] = {
    1: (
        """
        CREATE TABLE fairlane_jobs (
            sequence {sequence},
            id {code} NOT NULL,
            tenant {name} NOT NULL,
            kind {name} NOT NULL,
            payload_version {number} NOT NULL,
            payload {text} NOT NULL,
            lane {code} NOT NULL,
            priority {number} NOT NULL,
            cpu_millicores {number} NOT NULL,
            memory_mib {number} NOT NULL,
            processes {number} NOT NULL,
            max_attempts {number} NOT NULL,
            ordering_key {key} NULL,
            idempotency_key {key} NULL,
            correlation_id {key} NULL,
            scheduled_for {instant} NULL,
            state {code} NOT NULL,
            due_at {instant} NOT NULL,
            created_at {instant} NOT NULL,
            attempts {number} DEFAULT 0 NOT NULL,
            attempt_limit {number} NOT NULL,
            generation {number} DEFAULT 0 NOT NULL,
            revision {number} DEFAULT 0 NOT NULL,
            lease_owner {key} NULL,
            lease_expires_at {instant} NULL,
            cancel_requested {number} DEFAULT 0 NOT NULL,
            started_at {instant} NULL,
            finished_at {instant} NULL,
            active_key {key} NULL,
            result {text} NULL,
            error {text} NULL
        ) {table}
        """,
        "CREATE UNIQUE INDEX fairlane_jobs_id ON fairlane_jobs (id)",
        # One unfinished, started job per tenant and ordering key.
        "CREATE UNIQUE INDEX fairlane_jobs_active"
        " ON fairlane_jobs (tenant, active_key) {where_active}",
        "CREATE INDEX fairlane_jobs_urgent"
        " ON fairlane_jobs (state, lane, tenant, priority DESC, sequence)",
        "CREATE INDEX fairlane_jobs_oldest ON fairlane_jobs (state, lane, tenant, sequence)",
        "CREATE INDEX fairlane_jobs_ordered"
        " ON fairlane_jobs (tenant, ordering_key, state, sequence)",
        "CREATE INDEX fairlane_jobs_due ON fairlane_jobs (state, due_at, sequence)",
        "CREATE INDEX fairlane_jobs_leased ON fairlane_jobs (state, lease_expires_at, sequence)",
        "CREATE INDEX fairlane_jobs_listed ON fairlane_jobs (tenant, state, sequence)",
        "CREATE INDEX fairlane_jobs_finished ON fairlane_jobs (state, finished_at)",
        """
        CREATE TABLE fairlane_history (
            sequence {sequence},
            job_id {code} NOT NULL,
            tenant {name} NOT NULL,
            at {instant} NOT NULL,
            event {code} NOT NULL,
            generation {number} NOT NULL,
            attempt {number} NOT NULL,
            actor {key} NOT NULL,
            note {text} NULL,
            started_at {instant} NULL
        ) {table}
        """,
        "CREATE INDEX fairlane_history_age ON fairlane_history (at, sequence)",
        "CREATE INDEX fairlane_history_job ON fairlane_history (job_id, sequence)",
        """
        CREATE TABLE fairlane_steps (
            job_id {code} NOT NULL,
            name {name} NOT NULL,
            started_at {instant} NOT NULL,
            finished_at {instant} NULL,
            result {text} NULL,
            PRIMARY KEY (job_id, name)
        ) {keyed_table}
        """,
        """
        CREATE TABLE fairlane_schedules (
            tenant {name} NOT NULL,
            name {name} NOT NULL,
            cron_rule {key} NOT NULL,
            zone {name} NOT NULL,
            missed {code} NOT NULL,
            kind {name} NOT NULL,
            payload_version {number} NOT NULL,
            payload {text} NOT NULL,
            lane {code} NOT NULL,
            priority {number} NOT NULL,
            cpu_millicores {number} NOT NULL,
            memory_mib {number} NOT NULL,
            processes {number} NOT NULL,
            max_attempts {number} NOT NULL,
            ordering_key {key} NULL,
            paused {number} DEFAULT 0 NOT NULL,
            next_run_at {instant} NOT NULL,
            revision {number} DEFAULT 0 NOT NULL,
            PRIMARY KEY (tenant, name)
        ) {keyed_table}
        """,
        "CREATE INDEX fairlane_schedules_due ON fairlane_schedules (paused, next_run_at)",
        """
        CREATE TABLE fairlane_tenants (
            tenant {name} NOT NULL,
            lane {code} NOT NULL,
            last_started_at {instant} DEFAULT 0 NOT NULL,
            PRIMARY KEY (tenant, lane)
        ) {keyed_table}
        """,
        "CREATE INDEX fairlane_tenants_turn ON fairlane_tenants (lane, last_started_at, tenant)",
        """
        CREATE TABLE fairlane_workers (
            name {key} NOT NULL,
            started_at {instant} NOT NULL,
            seen_at {instant} NOT NULL,
            expected_at {instant} NOT NULL,
            report {text} NOT NULL,
            PRIMARY KEY (name)
        ) {keyed_table}
        """,
        """
        CREATE TABLE fairlane_idempotency_keys (
            tenant {name} NOT NULL,
            kind {name} NOT NULL,
            idempotency_key {key} NOT NULL,
            fingerprint {code} NOT NULL,
            job_id {code} NOT NULL,
            created_at {instant} NOT NULL,
            PRIMARY KEY (tenant, kind, idempotency_key)
        ) {keyed_table}
        """,
        "CREATE INDEX fairlane_keys_age ON fairlane_idempotency_keys (created_at)",
    ),
    2: (
        "ALTER TABLE fairlane_jobs ADD owner {name} NULL",
        "CREATE INDEX fairlane_jobs_owned"
        " ON fairlane_jobs (owner, tenant, state, sequence) {where_owned}",
        "CREATE INDEX fairlane_jobs_newest ON fairlane_jobs (state, sequence)",
        # The index above finds the running jobs, and there are never many of them.
        "DROP INDEX fairlane_jobs_leased{of_jobs}",
        "ALTER TABLE fairlane_schedules ADD owner {name} NULL",
        # The application's own rule and zone, while an operator's are in force.
        "ALTER TABLE fairlane_schedules ADD app_rule {key} NULL",
        "ALTER TABLE fairlane_schedules ADD app_zone {name} NULL",
        "ALTER TABLE fairlane_schedules ADD copy_of {name} NULL",
        "ALTER TABLE fairlane_jobs ADD progress {text} NULL",
    ),
    3: (
        "ALTER TABLE fairlane_schema ADD works_with {number} NULL",
        "ALTER TABLE fairlane_history ADD message {text} NULL",
        "ALTER TABLE fairlane_jobs ADD error_code {key} NULL",
        "CREATE INDEX fairlane_jobs_first"
        " ON fairlane_jobs (state, lane, priority DESC, due_at, sequence, tenant)",
        # Apart from the reports, because every user of the database may read those.
        """
        CREATE TABLE fairlane_worker_tenants (
            worker {key} NOT NULL,
            tenant {name} NOT NULL,
            tenant_rule {text} NULL,
            PRIMARY KEY (worker, tenant)
        ) {keyed_table}
        """,
    ),
    4: (
        "ALTER TABLE fairlane_jobs ADD publish {code} NULL",
        "ALTER TABLE fairlane_schedules ADD publish {code} NULL",
        # What a broker is to be told. A relay claims an event by moving its due time.
        """
        CREATE TABLE fairlane_events (
            sequence {sequence},
            id {code} NOT NULL,
            tenant {name} NOT NULL,
            job_id {code} NOT NULL,
            kind {name} NOT NULL,
            outcome {code} NOT NULL,
            order_key {key} NOT NULL,
            correlation_id {key} NULL,
            data {text} NOT NULL,
            state {code} NOT NULL,
            created_at {instant} NOT NULL,
            due_at {instant} NOT NULL,
            settled_at {instant} NULL,
            tries {number} DEFAULT 0 NOT NULL,
            claim {code} NULL,
            detail {text} NULL
        ) {table}
        """,
        "CREATE UNIQUE INDEX fairlane_events_id ON fairlane_events (id)",
        "CREATE INDEX fairlane_events_waiting ON fairlane_events (state, sequence)",
        "CREATE INDEX fairlane_events_ordered"
        " ON fairlane_events (state, tenant, order_key, sequence)",
        "CREATE INDEX fairlane_events_settled ON fairlane_events (state, settled_at)",
        """
        CREATE TABLE fairlane_refused_messages (
            sequence {sequence},
            id {code} NOT NULL,
            intake {name} NOT NULL,
            tenant {name} NOT NULL,
            position {text} NOT NULL,
            reason {code} NOT NULL,
            detail {text} NOT NULL,
            headers {text} NOT NULL,
            body {text} NULL,
            refused_at {instant} NOT NULL,
            try_again {number} DEFAULT 0 NOT NULL
        ) {table}
        """,
        "CREATE UNIQUE INDEX fairlane_refused_id ON fairlane_refused_messages (id)",
        "CREATE INDEX fairlane_refused_again"
        " ON fairlane_refused_messages (intake, try_again, sequence)",
        "CREATE INDEX fairlane_refused_age ON fairlane_refused_messages (refused_at)",
    ),
}

TABLES_WITH_TENANT: Final = (
    "fairlane_jobs",
    "fairlane_history",
    "fairlane_schedules",
    "fairlane_tenants",
    "fairlane_idempotency_keys",
    "fairlane_worker_tenants",
    "fairlane_events",
    "fairlane_refused_messages",
)
"""Tables whose rows name their tenant in the column ``tenant``."""
TABLES_OF_JOBS: Final = ("fairlane_steps",)
"""Tables whose rows belong to the tenant of the job in the column ``job_id``."""
SHARED_TABLES: Final = ("fairlane_schema", "fairlane_workers")
"""Tables that hold nothing of a tenant. Every table of PostgreSQL, SQLite and SQL Server is in
one of these three lists. MySQL also has ``fairlane_ordering_locks``.
"""

WORKS_WITH: Final[dict[int, int]] = {
    3: 3,
    4: 3,
}
"""For each version, the oldest one whose releases can still work with the tables it leaves.

Every version from 3 on has an entry, and ``migrate`` stores it beside the version. Releases that
know only earlier versions accept no tables but their own.

Name an earlier version when the change only adds what its releases can leave out: a table, an
index that is not unique, or a column that may be empty or has a default. Any other change, such as
a new meaning of a stored value, names itself.
"""
SCHEMA_VERSION: Final = max(MIGRATIONS)
"""The newest schema this release knows. It also works with later ones that allow it."""


def statements(version: int, types: TypeNames) -> list[str]:
    """Return the statements that lead to ``version``, in one database's words."""
    names = asdict(types)
    shared = [statement.format_map(names).strip() for statement in MIGRATIONS[version]]
    return shared + list(types.extra if version == 1 else ())


def to_micros(instant: datetime) -> int:
    """Count microseconds since 1970 in UTC, which every database stores exactly."""
    return (instant - _EPOCH) // _MICROSECOND


def from_micros(value: int) -> datetime:
    return _EPOCH + timedelta(microseconds=value)
