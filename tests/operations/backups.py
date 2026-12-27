"""Backup and restore of a throwaway database with the tool its vendor names."""

import os
import shutil
import sqlite3
import subprocess
from pathlib import Path
from urllib.parse import parse_qs, unquote, urlsplit

from support.databases import Database


def backup(database: Database, target: Path) -> None:
    """Write a consistent copy of this test's database to ``target``."""
    url = database.url
    match urlsplit(url).scheme:
        case "sqlite":
            target.unlink(missing_ok=True)
            connection = sqlite3.connect(_name(url))
            try:
                connection.execute("VACUUM INTO ?", (str(target),))
            finally:
                connection.close()
        case "postgres":
            command = ["pg_dump", "--format=custom", *_postgres(url)]
            if schema := _schema(url):  # Tests keep each queue in its own schema.
                command.extend(["--schema", schema])
            target.write_bytes(_run_in(url, "PGPASSWORD", command))
        case "mysql":
            dump = ["mysqldump", *_mysql(url), "--single-transaction", _name(url)]
            target.write_bytes(_run_in(url, "MYSQL_PWD", dump))
        case "sqlserver":
            disk = _disk(url)
            _sqlserver(url, f"BACKUP DATABASE [{_name(url)}] TO DISK = N'{disk}' WITH INIT;")
            target.write_bytes(_exec(_container(url), ["cat", disk]))
            _exec(_container(url), ["rm", "-f", disk])
        case other:
            raise AssertionError(f"No backup tool is named for {other}.")


def restore(database: Database, source: Path) -> None:
    """Replace this test's database with the copy in ``source``."""
    url = database.url
    match urlsplit(url).scheme:
        case "sqlite":
            path = Path(_name(url))
            for suffix in ("", "-wal", "-shm"):
                Path(f"{path}{suffix}").unlink(missing_ok=True)
            shutil.copyfile(source, path)
        case "postgres":
            if schema := _schema(url):
                drop = f'DROP SCHEMA IF EXISTS "{schema}" CASCADE'
                _run_in(url, "PGPASSWORD", ["psql", *_postgres(url), "-c", drop])
            restore_pg = ["pg_restore", "--exit-on-error", *_postgres(url)]
            _run_in(url, "PGPASSWORD", restore_pg, incoming=source.read_bytes())
        case "mysql":
            name = _name(url)
            empty = f"DROP DATABASE IF EXISTS `{name}`; CREATE DATABASE `{name}`"
            _run_in(url, "MYSQL_PWD", ["mysql", *_mysql(url), "-e", empty])
            _run_in(url, "MYSQL_PWD", ["mysql", *_mysql(url), name], incoming=source.read_bytes())
        case "sqlserver":
            name, disk = _name(url), _disk(url)
            _exec(_container(url), ["sh", "-c", f"cat > {disk}"], incoming=source.read_bytes())
            _sqlserver(
                url,
                f"ALTER DATABASE [{name}] SET SINGLE_USER WITH ROLLBACK IMMEDIATE;"
                f"RESTORE DATABASE [{name}] FROM DISK = N'{disk}' WITH REPLACE;"
                f"ALTER DATABASE [{name}] SET MULTI_USER;",
                database="master",
            )
            _exec(_container(url), ["rm", "-f", disk])
        case other:
            raise AssertionError(f"No restore tool is named for {other}.")


def _name(url: str) -> str:
    return unquote(urlsplit(url).path.removeprefix("/"))


def _schema(url: str) -> str | None:
    values = parse_qs(urlsplit(url).query).get("search_path")
    return values[0] if values else None


def _postgres(url: str) -> list[str]:
    user = unquote(urlsplit(url).username or "")
    return ["--host", "127.0.0.1", "--port", "5432", "--username", user, "--dbname", _name(url)]


def _mysql(url: str) -> list[str]:
    user = unquote(urlsplit(url).username or "")
    return ["--host", "127.0.0.1", "--port", "3306", "--user", user, "--protocol=TCP"]


def _disk(url: str) -> str:
    return f"/var/opt/mssql/data/{_name(url)}.bak"


def _sqlserver(url: str, sql: str, *, database: str | None = None) -> None:
    user = unquote(urlsplit(url).username or "")
    sqlcmd = _sqlcmd(_container(url))
    chosen = database or _name(url)
    command = [sqlcmd, "-S", "localhost", "-U", user, "-C", "-d", chosen, "-Q", sql]
    _run_in(url, "SQLCMDPASSWORD", command)


def _sqlcmd(container: str) -> str:
    for candidate in ("/opt/mssql-tools18/bin/sqlcmd", "/opt/mssql-tools/bin/sqlcmd"):
        found = subprocess.run(
            [_docker(), "exec", container, "test", "-x", candidate],
            capture_output=True,
            check=False,
        )
        if found.returncode == 0:
            return candidate
    raise AssertionError("This restore rehearsal needs sqlcmd in the SQL Server container.")


def _container(url: str) -> str:
    """Return the container that publishes this test server's port."""
    port = urlsplit(url).port
    listed = subprocess.run(
        [_docker(), "ps", "--format", "{{.Names}}\t{{.Ports}}"],
        capture_output=True,
        text=True,
        check=False,
    )
    if port is None or listed.returncode != 0:
        raise AssertionError("This restore rehearsal needs the container of the test server.")
    needle = f":{port}->"
    for line in listed.stdout.splitlines():
        name, _, ports = line.partition("\t")
        if needle in ports:
            return name
    raise AssertionError("No container publishes the port of this test server.")


def _run_in(
    url: str, password_name: str, command: list[str], *, incoming: bytes | None = None
) -> bytes:
    """Run ``command`` in the test server's container, with the password in its environment."""
    password = unquote(urlsplit(url).password or "")
    return _exec(
        _container(url),
        command,
        password_name=password_name if password else None,
        password=password,
        incoming=incoming,
    )


def _exec(
    container: str,
    command: list[str],
    *,
    password_name: str | None = None,
    password: str = "",
    incoming: bytes | None = None,
) -> bytes:
    args = [_docker(), "exec", *(["-i"] if incoming is not None else [])]
    if password_name is not None:
        args.extend(["-e", password_name])
    finished = subprocess.run(
        [*args, container, *command],
        input=incoming,
        capture_output=True,
        check=False,
        env={**os.environ, **({password_name: password} if password_name else {})},
    )
    if finished.returncode != 0:
        detail = (
            finished.stderr.decode("utf-8", "replace").strip()
            or finished.stdout.decode("utf-8", "replace").strip()
        )
        raise AssertionError(f"{command[0]} failed. {detail}")
    return finished.stdout


def _docker() -> str:
    found = shutil.which("docker")
    if found is None:
        raise AssertionError("This restore rehearsal needs Docker to reach the test server.")
    return found
