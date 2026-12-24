"""Row rules that keep the tenants of a guarded PostgreSQL user apart.

Every guarded table gets one rule for each guarded user. Its comment holds the options, so that a
later ``migrate`` can add the rule to new tables and a client can see how its user is guarded.
"""

import json
from hashlib import sha256
from typing import Any, Final

from fairlane.domain.tenant_guard import TenantGuard
from fairlane.errors import ConfigurationError
from fairlane.infrastructure.persistence.schema import TABLES_OF_JOBS, TABLES_WITH_TENANT
from fairlane.infrastructure.persistence.sql_base import Session

GUARDED_TABLES: Final = (*TABLES_WITH_TENANT, *TABLES_OF_JOBS)
_RULE: Final = "fairlane_guard_"
"""How the name of every rule for a guarded user begins."""
_OPEN_RULE: Final = "fairlane_everyone"
"""Lets all users see all rows, as without rules. The rule of a guarded user takes away from it."""

_RULES: Final = "".join(
    (
        "SELECT p.polrelid, p.polname, r.id AS user_id,"
        " obj_description(p.oid, 'pg_policy') AS options"
        " FROM pg_policy p CROSS JOIN LATERAL unnest(p.polroles) AS r (id)"
        " WHERE starts_with(p.polname::text, '",
        _RULE,
        "')",
    )
)
_FIND_RULES: Final = "".join(
    (
        "SELECT t.name AS table_name, g.polname, pg_get_userbyid(g.user_id)::text AS username,"
        " g.options FROM unnest(CAST(? AS TEXT[])) AS t (name) JOIN (",
        _RULES,
        ") g ON g.polrelid = to_regclass(t.name)",
    )
)
_FIND_OWN: Final = "".join(
    (
        "SELECT jobs.id IS NOT NULL AS has_tables, g.polname, g.options"
        " FROM (SELECT to_regclass('fairlane_jobs')::oid AS id) jobs LEFT JOIN (",
        _RULES,
        ") g ON g.polrelid = jobs.id AND row_security_active(jobs.id)"
        " AND pg_has_role(g.user_id, 'USAGE')",
    )
)
_FIND_USER: Final = (
    "SELECT r.rolsuper OR r.rolbypassrls OR EXISTS (SELECT 1 FROM pg_class c"
    " JOIN unnest(CAST(? AS TEXT[])) AS t (name) ON c.oid = to_regclass(t.name)"
    " WHERE pg_has_role(r.oid, c.relowner, 'USAGE')) AS sees_all"
    " FROM pg_roles r WHERE r.rolname = ?"
)
_OF_ITS_JOB: Final = (
    "EXISTS (SELECT 1 FROM fairlane_jobs j WHERE j.id = {table}.job_id AND j.tenant = {named})"
)
_WITHOUT_ROW_RULES: Final = (
    "SELECT t.name FROM unnest(CAST(? AS TEXT[])) AS t (name)"
    " JOIN pg_class c ON c.oid = to_regclass(t.name) WHERE NOT c.relrowsecurity"
)


async def keep_guards(session: Session, wanted: TenantGuard | None) -> None:
    """Add what is missing from the rules of every guarded user, and those of a new one."""
    tables = list(GUARDED_TABLES)
    found = await session.rows(_FIND_RULES, tables)
    guards = {row["username"]: _guard(row) for row in found}
    if wanted is not None:
        await _require_guardable(session, wanted.user, tables)
        guards[wanted.user] = wanted
    if not guards:
        return
    for row in await session.rows(_WITHOUT_ROW_RULES, tables):
        await _turn_on(session, row["name"])
    for guard in guards.values():
        for table in GUARDED_TABLES:
            old = [
                row for row in found if (row["table_name"], row["username"]) == (table, guard.user)
            ]
            if [row["options"] for row in old] != [_options(guard)]:
                await _replace(session, table, [row["polname"] for row in old], guard)


async def settings_to_name(session: Session) -> tuple[str, ...] | None:
    """Return the settings without which the present user sees no rows.

    None means that there are no tables yet, so nobody can know.
    """
    rows = await session.rows(_FIND_OWN)
    if not rows[0]["has_tables"]:
        return None
    options = [_stored(row) for row in rows if row["polname"] is not None]
    return tuple(dict.fromkeys(e["setting"] for e in options if not e["unset_means_all"]))


async def _require_guardable(session: Session, user: str, tables: list[str]) -> None:
    rows = await session.rows(_FIND_USER, tables, user)
    if not rows:
        raise ConfigurationError(
            f"PostgreSQL has no user {user!r} to guard. Create it first and give it its rights."
        )
    if rows[0]["sees_all"]:
        raise ConfigurationError(
            f"PostgreSQL would not guard the user {user!r}, because row rules do not hold for the "
            "owner of the tables, a superuser or a user with BYPASSRLS. Use another user."
        )


async def _turn_on(session: Session, table: str) -> None:
    """Let row rules decide about a table, and let everybody pass who has no rule."""
    await session.run(f"DROP POLICY IF EXISTS {_OPEN_RULE} ON {table}")
    await session.run(f"CREATE POLICY {_OPEN_RULE} ON {table} TO PUBLIC USING (true)")
    await session.run(f"ALTER TABLE {table} ENABLE ROW LEVEL SECURITY")


async def _replace(session: Session, table: str, old: list[str], guard: TenantGuard) -> None:
    for name in old:
        await session.run(f"DROP POLICY {_quoted(name)} ON {table}")
    # A name is cut after 63 characters, so a long name of a user does not fit into it.
    name = _RULE + sha256(guard.user.encode()).hexdigest()[:12]
    await session.run(
        f"CREATE POLICY {name} ON {table} AS RESTRICTIVE TO {_quoted(guard.user)}"
        f" USING ({_condition(table, guard)})"
    )
    await session.run(f"COMMENT ON POLICY {name} ON {table} IS '{_options(guard)}'")


def _condition(table: str, guard: TenantGuard) -> str:
    # In a query of its own, the setting is read once and not for every row.
    named = f"(SELECT NULLIF(current_setting('{guard.setting}', true), ''))"
    if table in TABLES_OF_JOBS:
        condition = _OF_ITS_JOB.format(table=table, named=named)
    else:
        condition = f"tenant = {named}"
    return f"{named} IS NULL OR {condition}" if guard.unset_means_all else condition


def _options(guard: TenantGuard) -> str:
    return json.dumps({"setting": guard.setting, "unset_means_all": guard.unset_means_all})


def _guard(row: Any) -> TenantGuard:
    return TenantGuard(user=row["username"], **_stored(row))


def _stored(row: Any) -> dict[str, Any]:
    if row["options"] is None:
        raise ConfigurationError(
            f"The row rule {row['polname']} has lost its comment, which holds its options. "
            "Drop the rule and run 'fairlane migrate' with the options of the guard again."
        )
    options: dict[str, Any] = json.loads(row["options"])
    return options


def _quoted(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'
