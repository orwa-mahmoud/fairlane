"""The statements that lock rows before a change, and those that choose what to lock.

They are the same on every database but for the hints and the words that lock. SQLite needs none,
because it has one writer at a time.
"""

from typing import Final

FREE_ROWS: Final = " FOR UPDATE SKIP LOCKED"
"""Lock the rows that are free and leave out the others, on PostgreSQL and MySQL."""

ORDERING_KEY_TURN: Final = (
    " AND (j.ordering_key IS NULL OR j.active_key IS NOT NULL OR ("
    "NOT EXISTS (SELECT 1 FROM fairlane_jobs a"
    " WHERE a.tenant = j.tenant AND a.active_key = j.ordering_key)"
    " AND NOT EXISTS (SELECT 1 FROM fairlane_jobs e WHERE e.tenant = j.tenant"
    " AND e.ordering_key = j.ordering_key AND e.state = 'waiting'"
    " AND e.sequence < j.sequence)))"
)
"""A job with an ordering key starts once no earlier one is waiting and none is unfinished."""


def claimable_jobs(*, hint: str = "", state: str = "j.state", lock: str = "") -> str:
    """Build the query for those of some jobs whose turn it is, with a database's lock words.

    It finds at most one job of an ordering key, and takes the time where ``{time}`` stands.
    ``state`` is for a database that would otherwise read every waiting job through an index on
    the state, instead of the chosen ones by their ids.
    """
    chosen = f" WHERE j.id IN (?) AND {state} = 'waiting'"
    return "".join(
        ("SELECT j.*, {time} AS now FROM fairlane_jobs j", hint, chosen, ORDERING_KEY_TURN, lock)
    )


def held_jobs(*, hint: str = "", lock: str = "") -> str:
    """Build the query that locks running jobs. Every write to several of them starts with it.

    Locking them in one order keeps two such writes from waiting for each other. A job that no
    longer runs has no lease.
    """
    parts = (
        "SELECT id, lease_owner, generation, lease_expires_at, cancel_requested FROM fairlane_jobs",
        hint,
        " WHERE id IN (?) ORDER BY sequence",
        lock,
    )
    return "".join(parts)


def due_jobs(*, hint: str = "", lock: str = "") -> str:
    """Build the query that locks delayed jobs whose time has come.

    Databases with row locks pass over a job that another transaction holds, because an
    application may be cancelling it in a transaction that stays open for long.
    """
    parts = (
        "SELECT sequence FROM fairlane_jobs",
        hint,
        " WHERE sequence IN (?) AND state IN ('scheduled', 'retrying') AND due_at <= ?",
        lock,
    )
    return "".join(parts)


def lost_job(*, hint: str = "", lock: str = "") -> str:
    """Build the query that locks one attempt whose lease has expired.

    Databases with row locks pass over a job that another transaction holds. Its worker may hang in
    the middle of a renewal, and whoever waited for that could start no other job meanwhile.
    """
    parts = (
        "SELECT sequence FROM fairlane_jobs",
        hint,
        " WHERE id = ? AND state = 'running' AND lease_owner = ? AND generation = ?"
        " AND lease_expires_at <= ?",
        lock,
    )
    return "".join(parts)


def limited_tenants(*, hint: str = "", lock: str = "") -> str:
    """Build the query that locks tenants, so that claims count their running jobs in turn.

    It locks a tenant's rows of all lanes, because its limits are about all of them together.
    """
    parts = (
        "SELECT tenant, lane FROM fairlane_tenants",
        hint,
        " WHERE tenant IN (?) ORDER BY tenant, lane",
        lock,
    )
    return "".join(parts)


def waiting_tenants(*, hint: str = "", index: str = "") -> str:
    """Build the query for the tenants of a lane with waiting jobs, longest without a start first.

    The hint and the index are for a database that would otherwise read every waiting job to
    answer it.
    """
    parts = (
        "SELECT t.tenant, t.lane, t.last_started_at FROM fairlane_tenants t"
        " WHERE t.lane = ? AND EXISTS (SELECT ",
        hint,
        " 1 FROM fairlane_jobs j",
        index,
        " WHERE j.state = 'waiting' AND j.lane = t.lane AND j.tenant = t.tenant)"
        " ORDER BY t.last_started_at, t.tenant LIMIT ?",
    )
    return "".join(parts)
