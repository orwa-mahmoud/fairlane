"""Credentials in a database URL reach the driver unchanged and cannot add options."""

import asyncio
import ssl
from pathlib import Path

import pytest

from fairlane import Client, Settings
from fairlane.bootstrap.stores import open_store
from fairlane.bootstrap.wakeups import open_redis
from fairlane.errors import ConfigurationError

mysql = pytest.importorskip("fairlane.infrastructure.persistence.mysql", exc_type=ImportError)
sqlserver = pytest.importorskip(
    "fairlane.infrastructure.persistence.sqlserver", exc_type=ImportError
)


def test_address_of_another_library_says_what_to_leave_out() -> None:
    with pytest.raises(ConfigurationError, match=r"without \+asyncpg"):
        open_store("postgresql+asyncpg://app:word@db.example/jobs", Settings())


def test_sqlserver_password_cannot_add_options() -> None:
    text = sqlserver.connection_string(
        "sqlserver://app:p%7D%3BEncrypt%3Dno%40@db.example/jobs?encrypt=yes"
    )
    assert text == (
        "Server={tcp:db.example,1433};Database={jobs};UID={app};PWD={p}};Encrypt=no@};Encrypt={yes};"
    )


def test_mysql_password_is_decoded() -> None:
    options = mysql.connection_options("mysql://app:p%40ss%2Fword@db.example:3307/jobs")
    assert (options["password"], options["port"]) == ("p@ss/word", 3307)


def test_encrypted_mysql_connection_checks_who_the_server_is() -> None:
    context = mysql.connection_options("mysql://app:word@db.example/jobs?encrypt=yes")["ssl"]
    assert (context.verify_mode, context.check_hostname) == (ssl.CERT_REQUIRED, True)


@pytest.mark.parametrize(
    "url",
    [
        "mysql://app:secret@db.example",
        "mysql://app:secret@db.example/jobs?ssl=on",
        "mysql://app:secret@db.example/jobs?encrypt=maybe",
        "mysql://app:secret@db.example/jobs?encrypt=yes&ca_file=/missing/ca.pem",
        "mysql://app:secret@db.example/jobs?ca_file=/etc/ssl/ca.pem",
        "sqlserver://app:secret@db.example/jobs?timeout=5",
        "oracle://app:secret@db.example/jobs",
        "postgres://app:sec[ret@db.example/jobs",
        "postgres://app:sec@ret@db.example/jobs",
        "postgres://app:1/secret@db.example/jobs",
        "mysql://app:secret#2@db.example/jobs",
        "sqlserver://app:secret?2@db.example/jobs",
        "mysql://app:secret@db.example:port/jobs",
        "postgres://app:secret@db.example:70000/jobs",
        "jobs.sqlite3",
    ],
)
def test_bad_url_is_refused_without_repeating_the_password(url: str) -> None:
    with pytest.raises(ConfigurationError) as caught:
        open_store(url, Settings())
    assert "sec" not in str(caught.value)


@pytest.mark.parametrize(
    "url",
    [
        "postgres://app:p%40ss@one.example:5432,two.example:5433/jobs",
        "postgresql:///jobs?host=/var/run/postgresql&user=a@b",
        "mysql://app@tenant:p@ss@db.example/jobs",
        "sqlserver://app:word@[::1]:1433/jobs",
    ],
)
def test_url_that_a_driver_understands_is_accepted(url: str) -> None:
    open_store(url, Settings())


@pytest.mark.parametrize("url", ["localhost:6379", "redis://:sec/ret@localhost:6379"])
def test_bad_redis_url_is_refused_without_repeating_the_password(url: str) -> None:
    pytest.importorskip("redis")
    with pytest.raises(ConfigurationError, match="redis://") as caught:
        open_redis(url, namespace="default")
    assert "sec" not in str(caught.value)


@pytest.mark.parametrize("around", ["{} ", " {}", "{}\r\n"])
def test_spaces_around_a_url_do_not_belong_to_it(tmp_path: Path, around: str) -> None:
    pytest.importorskip("redis")
    open_redis(around.format("redis://localhost:6379"), namespace="default")
    file = tmp_path / "jobs.sqlite3"

    async def migrate() -> None:
        async with Client.connect(around.format(f"sqlite:///{file}")) as client:
            await client.migrate()

    asyncio.run(migrate())
    assert file.exists()
