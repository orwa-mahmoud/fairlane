"""The admin page and its server, on their own."""

import base64
import re
import secrets
from typing import Any
from urllib.parse import urlsplit

import pytest

from fairlane import Client
from fairlane.cli.main import main
from fairlane.errors import ConfigurationError
from fairlane.ui.alone import Admin, address_of, open_socket, protected_page
from support.jobs import Message, reply

PASSWORD = secrets.token_hex()
LOGIN = f"admin:{PASSWORD}"
ADMIN = Admin(name="admin", password=PASSWORD)
PRIVATE = "a private text"


async def fetch(
    application: Any,
    path: str,
    login: str | None,
    raw_path: bytes | None = None,
    method: str = "GET",
    **headers: str,
) -> tuple[Any, str]:
    """Send a request and return the start of the answer and its text."""
    sent: list[Any] = []
    if login is not None:
        headers["authorization"] = f"Basic {base64.b64encode(login.encode()).decode()}"
    address, _, query = path.partition("?")
    scope = {
        "type": "http",
        "method": method,
        "path": address,
        "raw_path": raw_path,
        "query_string": query.encode(),
        "headers": [(name.encode(), value.encode()) for name, value in headers.items()],
    }

    async def receive() -> dict[str, Any]:
        return {"type": "http.request", "body": b"", "more_body": False}

    async def keep(message: Any) -> None:
        sent.append(message)

    await application(scope, receive, keep)
    start, end = sent
    return start, end["body"].decode()


async def test_nothing_is_shown_without_the_right_password(client: Client) -> None:
    await client.enqueue(reply, Message(PRIVATE), tenant="acme")
    page = protected_page(client, ADMIN)
    jobs = "/api/jobs?all_tenants=true"
    for path in ("/", "/page/fairlane-ui.js", jobs):
        for login in (None, "admin:", "admin:wrong", f"other:{PASSWORD}", f"{LOGIN} "):
            start, text = await fetch(page, path, login)
            assert (start["status"], "acme" in text) == (401, False)
            assert dict(start["headers"])[b"www-authenticate"].startswith(b"Basic ")
    start, text = await fetch(page, jobs, LOGIN)
    assert (start["status"], "acme" in text) == (200, True)


async def test_the_page_brings_every_file_it_names(client: Client) -> None:
    page = protected_page(client, ADMIN)
    _, text = await fetch(page, "/", LOGIN)
    names = set(re.findall(r'(?:src|href)="(page/[^"]+)"', text))
    seen: set[str] = set()
    while names:
        name = names.pop()
        seen.add(name)
        start, text = await fetch(page, f"/{name}", LOGIN)
        assert start["status"] == 200, name
        names |= {f"page/{found}" for found in re.findall(r'from "\./([^"]+)"', text)} - seen
    assert len(seen) > 2
    tag = dict(start["headers"])[b"etag"].decode()
    again, text = await fetch(page, f"/{name}", LOGIN, **{"if-none-match": tag})
    assert (again["status"], text) == (304, "")
    start, _ = await fetch(page, "/page/../app.py", LOGIN)
    assert start["status"] == 404
    start, text = await fetch(page, "/page/fairlane-ui.js", LOGIN, method="POST")
    assert start["status"] == 405
    assert "GET and HEAD" in text


async def test_hidden_data_is_in_no_answer(client: Client) -> None:
    job = await client.enqueue(reply, Message(PRIVATE))
    addresses = (
        "/api/jobs?all_tenants=true",
        *(f"/api/{x}?id={job.job_id}" for x in ("job", "job/data")),
    )
    for sees_data in (True, False):
        admin = Admin(name="admin", password=PASSWORD, sees_data=sees_data)
        page = protected_page(client, admin)
        answers = [(await fetch(page, address, LOGIN))[1] for address in addresses]
        assert any(PRIVATE in answer for answer in answers) == sees_data
        assert job.job_id in answers[0]


def test_the_server_does_not_start_without_a_password(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], tmp_path: Any
) -> None:
    monkeypatch.delenv("FAIRLANE_UI_PASSWORD", raising=False)
    assert main(["--database", f"sqlite:///{tmp_path}/jobs.sqlite3", "ui"]) == 2
    assert "FAIRLANE_UI_PASSWORD" in capsys.readouterr().err


def test_the_printed_address_opens_the_page() -> None:
    with open_socket("127.0.0.1", 0) as listening:
        port = listening.getsockname()[1]
        assert address_of("127.0.0.1", listening) == f"http://127.0.0.1:{port}/"
        assert urlsplit(address_of("::1", listening)).hostname == "::1"


def test_an_empty_host_does_not_open_the_page_to_the_network() -> None:
    """An unset variable in ``--host "$HOST"`` arrives as an empty text."""
    with pytest.raises(ConfigurationError), open_socket("", 0):
        pass


@pytest.mark.parametrize(
    ("asked", "path", "status"),
    [
        ("/admin/jobs", "/", 307),
        ("/admin/jobs/", "/", 200),
        ("/admin/jobs/page/index.css", "/page/index.css/", 200),
        ("/admin/jobs/api/workers", "/api/workers/", 200),
    ],
)
async def test_the_page_works_below_a_framework_that_ends_every_path_with_a_slash(
    client: Client, asked: str, path: str, status: int
) -> None:
    start, _ = await fetch(protected_page(client, ADMIN), path, LOGIN, raw_path=asked.encode())
    assert start["status"] == status
    if status == 307:
        assert dict(start["headers"])[b"location"] == b"jobs/"
