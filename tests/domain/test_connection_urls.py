"""Credentials in a database URL reach the driver unchanged and cannot add options."""

import ssl

import pytest

from fairlane import Settings
from fairlane.bootstrap.stores import open_store
from fairlane.errors import ConfigurationError

mysql = pytest.importorskip("fairlane.infrastructure.persistence.mysql", exc_type=ImportError)
sqlserver = pytest.importorskip(
    "fairlane.infrastructure.persistence.sqlserver", exc_type=ImportError
)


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


def test_mysql_checks_the_server_unless_told_to_trust_it() -> None:
    url = "mysql://app:word@db.example/jobs?encrypt=yes"
    assert mysql.connection_options(url)["ssl"].verify_mode is ssl.CERT_REQUIRED
    trusting = mysql.connection_options(url + "&trust_server_certificate=yes")
    assert trusting["ssl"].verify_mode is ssl.CERT_NONE
    assert "ssl" not in mysql.connection_options("mysql://app:word@db.example/jobs")


@pytest.mark.parametrize(
    "url",
    [
        "mysql://app:secret@db.example",
        "mysql://app:secret@db.example/jobs?ssl=on",
        "mysql://app:secret@db.example/jobs?encrypt=maybe",
        "sqlserver://app:secret@db.example/jobs?timeout=5",
        "oracle://app:secret@db.example/jobs",
        "jobs.sqlite3",
    ],
)
def test_bad_url_is_refused_without_repeating_the_password(url: str) -> None:
    with pytest.raises(ConfigurationError) as caught:
        open_store(url, Settings())
    assert "secret" not in str(caught.value)
