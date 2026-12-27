"""Backup and restore of a throwaway database with the tool its vendor names."""

import os
import shutil
import sqlite3
import subprocess
from pathlib import Path
from urllib.parse import parse_qs, unquote, urlsplit

from support.databases import Database

MISSING = {
    "sqlite": "This restore rehearsal needs sqlite3, or Python's SQLite, to copy the database.",
    "postgres": (
        "This restore rehearsal needs pg_dump and pg_restore. Install the PostgreSQL client tools, "
        "or run it where a container of the test server has them."
    ),
    "mysql": (
        "This restore rehearsal needs mysqldump and mysql. Install the MySQL client tools, "
        "or run it where a container of the test server has them."
    ),
    "sqlserver": (
        "This restore rehearsal needs sqlcmd. Install the SQL Server command-line tools, "
        "or run it where a container of the test server has them."
    ),
}


def backup(database: Database, target: Path) -> None:
    """Write a consistent copy of this test's database to ``target``."""
    match _backend(database.url):
        case "sqlite":
            _sqlite_backup(_sqlite_path(database.url), target)
        case "postgres":
            _postgres_backup(database.url, target)
        case "mysql":
            _mysql_backup(database.url, target)
        case "sqlserver":
            _sqlserver_backup(database.url, target)
        case other:
            raise AssertionError(f"No backup tool is named for {other}.")


def restore(database: Database, source: Path) -> None:
    """Replace this test's database with the copy in ``source``."""
    match _backend(database.url):
        case "sqlite":
            _sqlite_restore(_sqlite_path(database.url), source)
        case "postgres":
            _postgres_restore(database.url, source)
        case "mysql":
            _mysql_restore(database.url, source)
        case "sqlserver":
            _sqlserver_restore(database.url, source)
        case other:
            raise AssertionError(f"No restore tool is named for {other}.")


def _backend(url: str) -> str:
    scheme = urlsplit(url).scheme
    return {"postgresql": "postgres", "mssql": "sqlserver"}.get(scheme, scheme)


def _sqlite_path(url: str) -> Path:
    return Path(unquote(urlsplit(url).path.removeprefix("/")))


def _sqlite_backup(source: Path, target: Path) -> None:
    if target.exists():
        target.unlink()
    tool = shutil.which("sqlite3")
    if tool is not None:
        _run([tool, str(source), f".backup {target}"])
        return
    with sqlite3.connect(source) as connection:
        connection.execute("VACUUM INTO ?", (str(target),))


def _sqlite_restore(destination: Path, source: Path) -> None:
    for suffix in ("", "-wal", "-shm"):
        Path(f"{destination}{suffix}").unlink(missing_ok=True)
    shutil.copyfile(source, destination)


def _postgres_backup(url: str, target: Path) -> None:
    tool = _host_tool("pg_dump")
    if tool is not None:
        target.write_bytes(_run([tool, "--format=custom", *_postgres_args(url)], env=_pg_env(url)))
        return
    container = _container(url, "postgres")
    target.write_bytes(
        _run(
            [
                _docker(),
                "exec",
                "-e",
                "PGPASSWORD",
                container,
                "pg_dump",
                "--format=custom",
                *_postgres_args(url, inside=True),
            ],
            env=_pg_env(url),
        )
    )


def _postgres_restore(url: str, source: Path) -> None:
    schema = _postgres_schema(url)
    if schema is not None:
        _postgres_drop_schema(url, schema)
    tool = _host_tool("pg_restore")
    dump = source.read_bytes()
    args = ["--clean", "--if-exists", "--exit-on-error", *_postgres_restore_args(url)]
    if tool is not None:
        _run([tool, *args], env=_pg_env(url), incoming=dump)
        return
    container = _container(url, "postgres")
    _run(
        [
            _docker(),
            "exec",
            "-i",
            "-e",
            "PGPASSWORD",
            container,
            "pg_restore",
            *[
                "--clean",
                "--if-exists",
                "--exit-on-error",
                *_postgres_restore_args(url, inside=True),
            ],
        ],
        env=_pg_env(url),
        incoming=dump,
    )


def _postgres_drop_schema(url: str, schema: str) -> None:
    sql = f'DROP SCHEMA IF EXISTS "{schema}" CASCADE'
    tool = _host_tool("psql")
    if tool is not None:
        _run([tool, *_postgres_restore_args(url), "-c", sql], env=_pg_env(url))
        return
    container = _container(url, "postgres")
    _run(
        [
            _docker(),
            "exec",
            "-e",
            "PGPASSWORD",
            container,
            "psql",
            *_postgres_restore_args(url, inside=True),
            "-c",
            sql,
        ],
        env=_pg_env(url),
    )


def _postgres_args(url: str, *, inside: bool = False) -> list[str]:
    parts = urlsplit(url)
    args = [
        "--host",
        "127.0.0.1" if inside else (parts.hostname or "127.0.0.1"),
        "--port",
        "5432" if inside else str(parts.port or 5432),
        "--username",
        unquote(parts.username or ""),
        "--dbname",
        unquote(parts.path.removeprefix("/")),
    ]
    schema = _postgres_schema(url)
    if schema is not None:
        args.extend(["--schema", schema])
    return args


def _postgres_restore_args(url: str, *, inside: bool = False) -> list[str]:
    parts = urlsplit(url)
    return [
        "--host",
        "127.0.0.1" if inside else (parts.hostname or "127.0.0.1"),
        "--port",
        "5432" if inside else str(parts.port or 5432),
        "--username",
        unquote(parts.username or ""),
        "--dbname",
        unquote(parts.path.removeprefix("/")),
    ]


def _postgres_schema(url: str) -> str | None:
    values = parse_qs(urlsplit(url).query).get("search_path")
    return values[0] if values else None


def _pg_env(url: str) -> dict[str, str]:
    password = unquote(urlsplit(url).password or "")
    return {"PGPASSWORD": password} if password else {}


def _mysql_backup(url: str, target: Path) -> None:
    target.write_bytes(
        _mysql_run(url, "mysqldump", ["--single-transaction", "--databases", _mysql_name(url)])
    )


def _mysql_restore(url: str, source: Path) -> None:
    _mysql_run(url, "mysql", [_mysql_name(url)], incoming=source.read_bytes())


def _mysql_run(url: str, program: str, extra: list[str], *, incoming: bytes | None = None) -> bytes:
    parts = urlsplit(url)
    args = [
        "--host",
        parts.hostname or "127.0.0.1",
        "--port",
        str(parts.port or 3306),
        "--user",
        unquote(parts.username or ""),
        "--protocol=TCP",
        *extra,
    ]
    env = {"MYSQL_PWD": unquote(parts.password or "")}
    tool = _host_tool(program)
    if tool is not None:
        return _run([tool, *args], env=env, incoming=incoming)
    container = _container(url, "mysql")
    inside = [
        "--host",
        "127.0.0.1",
        "--port",
        "3306",
        "--user",
        unquote(parts.username or ""),
        "--protocol=TCP",
        *extra,
    ]
    return _run(
        [_docker(), "exec", "-i", "-e", "MYSQL_PWD", container, program, *inside],
        env=env,
        incoming=incoming,
    )


def _mysql_name(url: str) -> str:
    return unquote(urlsplit(url).path.removeprefix("/"))


def _sqlserver_backup(url: str, target: Path) -> None:
    name = _sqlserver_name(url)
    disk = _sqlserver_disk(url, name)
    _sqlserver_sql(url, f"BACKUP DATABASE [{name}] TO DISK = N'{disk}' WITH INIT;")
    _sqlserver_fetch(url, disk, target)


def _sqlserver_restore(url: str, source: Path) -> None:
    name = _sqlserver_name(url)
    disk = _sqlserver_disk(url, name)
    _sqlserver_place(url, source, disk)
    _sqlserver_sql(
        url,
        f"ALTER DATABASE [{name}] SET SINGLE_USER WITH ROLLBACK IMMEDIATE;"
        f"RESTORE DATABASE [{name}] FROM DISK = N'{disk}' WITH REPLACE;"
        f"ALTER DATABASE [{name}] SET MULTI_USER;",
        database="master",
    )


def _sqlserver_sql(url: str, sql: str, *, database: str | None = None) -> None:
    parts = urlsplit(url)
    chosen = database or _sqlserver_name(url)
    args = [
        "-S",
        f"{parts.hostname or '127.0.0.1'},{parts.port or 1433}",
        "-U",
        unquote(parts.username or ""),
        "-C",
        "-d",
        chosen,
        "-Q",
        sql,
    ]
    env = {"SQLCMDPASSWORD": unquote(parts.password or "")}
    tool = _host_tool("sqlcmd")
    if tool is not None and _published_container(url) is None:
        _run([tool, *args], env=env)
        return
    container = _container(url, "sqlserver")
    inside = [
        "-S",
        "localhost",
        "-U",
        unquote(parts.username or ""),
        "-C",
        "-d",
        chosen,
        "-Q",
        sql,
    ]
    _run(
        [_docker(), "exec", "-e", "SQLCMDPASSWORD", container, _sqlcmd_in(container), *inside],
        env=env,
    )


def _sqlserver_disk(url: str, name: str) -> str:
    if _published_container(url) is not None:
        return f"/var/opt/mssql/data/{name}.bak"
    return str(Path.cwd() / f"{name}.bak")


def _sqlserver_fetch(url: str, disk: str, target: Path) -> None:
    container = _published_container(url)
    if container is None:
        shutil.copyfile(disk, target)
        Path(disk).unlink(missing_ok=True)
        return
    target.write_bytes(_run([_docker(), "exec", container, "cat", disk]))
    _run([_docker(), "exec", container, "rm", "-f", disk])


def _sqlserver_place(url: str, source: Path, disk: str) -> None:
    container = _published_container(url)
    if container is None:
        shutil.copyfile(source, disk)
        return
    _run(
        [_docker(), "exec", "-i", container, "sh", "-c", f"cat > {disk}"],
        incoming=source.read_bytes(),
    )


def _sqlserver_name(url: str) -> str:
    return unquote(urlsplit(url).path.removeprefix("/"))


def _sqlcmd_in(container: str) -> str:
    docker = _docker()
    for candidate in ("/opt/mssql-tools18/bin/sqlcmd", "/opt/mssql-tools/bin/sqlcmd"):
        found = subprocess.run(
            [docker, "exec", container, "test", "-x", candidate],
            capture_output=True,
            check=False,
        )
        if found.returncode == 0:
            return candidate
    raise AssertionError(MISSING["sqlserver"])


def _host_tool(name: str) -> str | None:
    return shutil.which(name)


def _container(url: str, backend: str) -> str:
    found = _published_container(url)
    if found is None:
        raise AssertionError(MISSING[backend])
    return found


def _docker() -> str:
    found = shutil.which("docker")
    if found is None:
        raise AssertionError(
            "This restore rehearsal needs the database client tools on the PATH, "
            "or Docker to reach the tools inside the test server."
        )
    return found


def _published_container(url: str) -> str | None:
    docker = shutil.which("docker")
    port = urlsplit(url).port
    if docker is None or port is None:
        return None
    listed = subprocess.run(
        [docker, "ps", "--format", "{{.Names}}\t{{.Ports}}"],
        capture_output=True,
        text=True,
        check=False,
    )
    if listed.returncode != 0:
        return None
    needle = f":{port}->"
    for line in listed.stdout.splitlines():
        name, _, ports = line.partition("\t")
        if needle in ports:
            return name
    return None


def _run(
    command: list[str],
    *,
    env: dict[str, str] | None = None,
    incoming: bytes | None = None,
) -> bytes:
    finished = subprocess.run(
        command,
        input=incoming,
        capture_output=True,
        check=False,
        env={**os.environ, **(env or {})},
    )
    if finished.returncode != 0:
        detail = (
            finished.stderr.decode("utf-8", "replace").strip()
            or finished.stdout.decode("utf-8", "replace").strip()
        )
        raise AssertionError(f"{command[0]} failed. {detail}")
    return finished.stdout
