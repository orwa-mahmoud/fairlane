"""Operating a queue with the installed command."""

import asyncio
import json
import os
import signal
import subprocess
import sys
from asyncio import StreamReader, StreamWriter
from asyncio.subprocess import Process
from base64 import b64encode
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit
from uuid import uuid4

import pytest
import pytest_asyncio

from fairlane import Client, JobState
from fairlane.cli.main import main
from fairlane.domain.jobs.ports import Settlement
from support.claims import claim_one, settle_one
from support.databases import Database
from support.jobs import Message, export, reply
from support.processes import OWN_GROUP, STOP_SIGNAL
from support.workers import DEADLINE_SECONDS, until

TESTS = Path(__file__).parents[1]
COMMAND = Path(sys.executable).with_name("fairlane")
JOBS = "support.operated_jobs:jobs"
TENANT = ("--tenant", "acme")
ORLA = ("--actor", "orla", "--reason", "checked by phone")


@dataclass
class Result:
    code: int
    out: str
    err: str

    @property
    def document(self) -> Any:
        return json.loads(self.out)


class Operator:
    """Runs the installed ``fairlane`` command against one database."""

    def __init__(self, url: str, **variables: str) -> None:
        self._environment = {
            **os.environ,
            "FAIRLANE_DATABASE_URL": url,
            "FAIRLANE_POLL_SECONDS": "0.05",
            **variables,
        }

    async def start(self, *arguments: str) -> asyncio.subprocess.Process:
        return await asyncio.create_subprocess_exec(
            COMMAND,
            *arguments,
            cwd=TESTS,
            env=self._environment,
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            creationflags=OWN_GROUP,
        )

    async def run(self, *arguments: str) -> Result:
        process = await self.start("--json", *arguments)
        try:
            async with asyncio.timeout(DEADLINE_SECONDS):
                out, err = await process.communicate()
        except TimeoutError:
            process.kill()
            _, err = await process.communicate()
            pytest.fail(f"{arguments} did not end in time. It said: {err.decode()}")
        assert process.returncode is not None
        return Result(process.returncode, out.decode(), err.decode())

    async def ok(self, *arguments: str) -> Any:
        result = await self.run(*arguments)
        assert result.code == 0, result.err
        return result.document


@pytest_asyncio.fixture
async def operator(database: Database) -> Operator:
    chosen = Operator(database.url)
    await chosen.ok("migrate")
    return chosen


@pytest_asyncio.fixture
async def worker(operator: Operator) -> AsyncIterator[asyncio.subprocess.Process]:
    process = await operator.start(
        "worker", JOBS, "--name", "worker-1", "--lanes", "replies:10-20,heavy:0-0"
    )
    assert process.stderr is not None
    async with asyncio.timeout(DEADLINE_SECONDS):
        assert b"worker-1 is running" in await process.stderr.readline()
    yield process
    if process.returncode is None:
        process.kill()
    await process.communicate()


async def test_failed_job_is_found_retried_and_traced(
    operator: Operator, worker: asyncio.subprocess.Process, tmp_path: Path
) -> None:
    flag = tmp_path / "open"
    payload = json.dumps({"flag": str(flag)})
    job_id = (
        await operator.ok(
            "enqueue", JOBS, "deliver", payload, *TENANT, "--correlation-id", "request-7"
        )
    )["job_id"]
    waited = await operator.run("wait", job_id, *TENANT, "--timeout", "10")
    assert waited.code == 1
    (failed,) = (await operator.ok("list", "--state", "failed", *TENANT))["jobs"]
    assert (failed["id"], failed["error"], failed["error_code"]) == (
        job_id,
        "JobFailedError: the courier is closed",
        "COURIER_CLOSED",
    )
    for code, found in (("COURIER_CLOSED", [failed]), ("COURIER", [])):
        assert (await operator.ok("list", "--error-code", code, *TENANT))["jobs"] == found
    flag.touch()
    version = ("--generation", str(failed["generation"]))
    await operator.ok("retry", job_id, *TENANT, *version, *ORLA)
    assert (await operator.run("wait", job_id, *TENANT, "--timeout", "10")).code == 0

    shown = await operator.ok("show", job_id, *TENANT)
    assert (shown["state"], shown["correlation_id"]) == ("succeeded", "request-7")
    assert [(entry["event"], entry["actor"]) for entry in shown["history"]] == [
        ("failed", "worker-1"),
        ("retried", "orla"),
        ("succeeded", "worker-1"),
    ]
    assert "private-text" not in json.dumps(shown)
    with_content = await operator.ok("show", job_id, "--content", *TENANT)
    assert with_content["result"] == "delivered private-text"

    stale = await operator.run("retry", job_id, *TENANT, *version, *ORLA)
    assert (stale.code, json.loads(stale.err)["error"]["type"]) == (4, "StaleJobError")


async def test_message_of_an_error_is_shown_only_with_the_content(
    operator: Operator, client: Client
) -> None:
    submitted = await client.enqueue(reply, Message("a"), tenant="acme")
    job = await claim_one(client.store, submitted.job_id, owner="worker-1", lease_seconds=60)
    assert job is not None
    said = "no mailbox\nfor private-text"
    ended = Settlement(state=JobState.FAILED, error="ValueError", message=said)
    await settle_one(client.store, job, ended)
    assert "private-text" not in json.dumps(await operator.ok("show", job.id, *TENANT))
    shown = await operator.ok("show", job.id, "--content", *TENANT)
    assert [each["message"] for each in shown["error_messages"]] == [said]
    process = await operator.start("show", job.id, "--content", *TENANT)
    out, _ = await process.communicate()
    assert f"Error message of attempt 1:\n{said}" in out.decode().replace("\r\n", "\n")


async def test_uncertain_job_is_resolved(
    operator: Operator, worker: asyncio.subprocess.Process
) -> None:
    submitted = await operator.ok("enqueue", JOBS, "post", '{"flag": ""}', *TENANT)
    job_id = submitted["job_id"]
    assert (await operator.run("wait", job_id, *TENANT, "--timeout", "10")).code == 1
    shown = await operator.ok("show", job_id, *TENANT)
    assert shown["state"] == "uncertain"
    resolved = await operator.ok(
        "resolve", job_id, "succeeded", *TENANT, "--generation", str(shown["generation"]), *ORLA
    )
    assert resolved["state"] == "succeeded"


async def test_delayed_job_is_run_now(
    operator: Operator, worker: asyncio.subprocess.Process, tmp_path: Path
) -> None:
    flag = tmp_path / "open"
    flag.touch()
    payload = json.dumps({"flag": str(flag)})
    late = ("--due-at", "2100-01-01T21:00+00:00")
    job_id = (await operator.ok("enqueue", JOBS, "deliver", payload, *late, *TENANT))["job_id"]
    assert (await operator.ok("run-now", job_id, *TENANT, *ORLA))["changed"]
    assert (await operator.run("wait", job_id, *TENANT, "--timeout", "10")).code == 0
    again = await operator.ok("run-now", job_id, *TENANT, *ORLA)
    assert (again["changed"], again["state"]) == (False, "succeeded")
    history = (await operator.ok("show", job_id, *TENANT))["history"]
    assert [entry["actor"] for entry in history] == ["orla", "worker-1"]


async def test_worker_is_listed_and_stops_on_a_signal(
    operator: Operator, worker: asyncio.subprocess.Process
) -> None:
    listed: list[dict[str, Any]] = []

    async def is_listed() -> bool:
        listed[:] = (await operator.ok("workers"))["workers"]
        return bool(listed)

    await until(is_listed)
    (shown,) = listed
    assert (shown["name"], shown["mode"], shown["health"]) == ("worker-1", "fifo", "running")
    assert (shown["used"], shown["usable"]) == ({"tasks": 0}, {"tasks": 50})
    replies = {
        "name": "replies",
        "used": {"tasks": 0},
        "kept": {"tasks": 10},
        "most": {"tasks": 20},
    }
    assert [lane["name"] for lane in shown["lanes"]] == ["interactive", "replies", "standard"]
    assert replies in shown["lanes"]
    worker.send_signal(STOP_SIGNAL)
    async with asyncio.timeout(DEADLINE_SECONDS):
        out, _ = await worker.communicate()
    assert (worker.returncode, out.decode().split()) == (0, ["Worker", "worker-1", "stopped."])
    assert (await operator.ok("workers"))["workers"] == []


@asynccontextmanager
async def served_page(operator: Operator, *options: str) -> AsyncIterator[tuple[Process, str]]:
    """Run the admin page on a free port, and return its process with its host and port."""
    pytest.importorskip("uvicorn")
    server = await operator.start("ui", "--port", "0", *options)
    assert server.stderr is not None
    try:
        async with asyncio.timeout(DEADLINE_SECONDS):
            address = (await server.stderr.readline()).decode().split()[-1]
            yield server, urlsplit(address).netloc
    finally:
        if server.returncode is None:
            server.kill()
            await server.communicate()


async def ask_page(address: str, path: str, password: str) -> tuple[StreamReader, StreamWriter]:
    """Send a request as the admin, and return the open connection."""
    host, _, port = address.partition(":")
    answer, request = await asyncio.open_connection(host, int(port))
    login = b64encode(f"admin:{password}".encode()).decode()
    request.write(
        f"GET {path} HTTP/1.1\r\nHost: {address}\r\nAuthorization: Basic {login}\r\n\r\n".encode()
    )
    return answer, request


async def test_served_page_ends_its_open_connections_on_a_signal(
    operator: Operator, database: Database
) -> None:
    password = uuid4().hex
    serving = Operator(database.url, FAIRLANE_UI_PASSWORD=password)
    async with served_page(serving, "--live", "sse") as (server, address):
        answer, request = await ask_page(address, "/api/changes?all_tenants=true", password)
        await answer.readuntil(b"data: changed")
        server.send_signal(STOP_SIGNAL)
        rest = await answer.read()
        await server.communicate()
        request.close()
    assert server.returncode == 0
    assert rest.endswith(b"0\r\n\r\n")  # The stream has its end, so nothing cut it off.


async def test_served_page_leaves_out_what_the_operator_switched_off(
    operator: Operator, database: Database
) -> None:
    password = uuid4().hex
    limits = {"FAIRLANE_UI_PASSWORD": password, "FAIRLANE_UI_DISABLED": "cancel, clean_up"}
    async with served_page(Operator(database.url, **limits), "--hide-data") as (_, address):
        answer, request = await ask_page(address, "/api/actions?all_tenants=true", password)
        await answer.readuntil(b"\r\n\r\n")
        actions = json.loads(await answer.readuntil(b"}"))["actions"]
        request.close()
    assert "retry" in actions
    assert not {"view_data", "cancel", "clean_up"} & set(actions)


async def test_options_of_a_worker_fit_the_lanes_of_its_environment(
    operator: Operator, database: Database
) -> None:
    configured = Operator(database.url, FAIRLANE_LANES="replies:20%-100%")
    room = ("--cpu-millicores", "1000", "--memory-mib", "1000")
    process = await configured.start("worker", "support.operated_jobs:jobs", *room)
    assert process.stderr is not None
    try:
        async with asyncio.timeout(DEADLINE_SECONDS):
            said = await process.stderr.readline()
    finally:
        process.kill()
        await process.communicate()
    assert b"1000 millicores" in said
    assert b"replies:20%-100%" in said


@pytest.mark.skipif(sys.platform == "win32", reason="Ctrl-C reaches no process of another group")
async def test_interrupted_command_ends_without_a_traceback(operator: Operator) -> None:
    await operator.ok("enqueue", JOBS, "post", '{"flag": ""}', *TENANT)
    process = await operator.start("delete-tenant", "acme", "--delete", *ORLA)
    assert process.stderr is not None
    async with asyncio.timeout(DEADLINE_SECONDS):
        await process.stderr.readuntil(b"again: ")
        process.send_signal(signal.SIGINT)
        _, err = await process.communicate()
    assert (process.returncode, b"Traceback" in err) == (130, False)
    assert len((await operator.ok("list", *TENANT))["jobs"]) == 1


async def test_error_of_several_lines_stays_in_its_row(operator: Operator, client: Client) -> None:
    submitted = await client.enqueue(reply, Message("a"), tenant="acme")
    job = await claim_one(client.store, submitted.job_id, owner="worker-1", lease_seconds=60)
    assert job is not None
    failed = Settlement(state=JobState.FAILED, error="JobFailedError: closed\nuntil Monday")
    await settle_one(client.store, job, failed)
    process = await operator.start("list", *TENANT)
    out, _ = await process.communicate()
    assert len(out.decode().splitlines()) == 2


async def test_text_that_the_terminal_cannot_write_is_escaped(
    database: Database, client: Client
) -> None:
    tenant = "Müller 😀 شركة"
    submitted = await client.enqueue(reply, Message("a"), tenant=tenant)
    terminal = Operator(database.url, PYTHONIOENCODING="ascii")
    (job,) = (await terminal.ok("list", "--all-tenants"))["jobs"]
    assert (job["id"], job["tenant"]) == (submitted.job_id, tenant)


async def test_listing_pages_through_every_job_once(operator: Operator, client: Client) -> None:
    for number in range(7):
        await client.enqueue(reply if number % 2 else export, Message("a"), tenant="acme")
    await client.enqueue(reply, Message("a"), tenant="globex")
    seen: list[int] = []
    before: tuple[str, ...] = ()
    while True:
        page = await operator.ok("list", "--limit", "3", *before, *TENANT)
        seen += [job["sequence"] for job in page["jobs"]]
        if page["next_before"] is None:
            break
        before = ("--before", str(page["next_before"]))
    assert len(seen) == 7
    assert seen == sorted(set(seen), reverse=True)
    replies = await operator.ok("list", "--kind", "reply", *TENANT)
    assert len(replies["jobs"]) == 3


async def test_cleanup_counts_first_and_deletes_on_request(operator: Operator) -> None:
    job = await operator.ok("enqueue", JOBS, "post", '{"flag": ""}', *TENANT)
    await operator.ok("cancel", job["job_id"], *TENANT, *ORLA)
    days = ("--failed-days", "0")
    assert (await operator.ok("cleanup", *TENANT, *days))["failed"] == 1
    assert (await operator.ok("cleanup", *TENANT, *days, "--delete"))["failed"] == 1
    assert (await operator.ok("cleanup", *TENANT, *days))["failed"] == 0


async def test_tenant_is_deleted_only_when_its_name_is_repeated(operator: Operator) -> None:
    await operator.ok("enqueue", JOBS, "post", '{"flag": ""}', *TENANT)
    other = await operator.ok("enqueue", JOBS, "post", '{"flag": ""}', "--tenant", "globex")
    assert (await operator.ok("delete-tenant", "acme"))["jobs"] == 1
    delete = ("delete-tenant", "acme", "--delete", *ORLA)

    async def typed(answer: bytes) -> tuple[int | None, bytes]:
        process = await operator.start(*delete)
        async with asyncio.timeout(DEADLINE_SECONDS):
            _, err = await process.communicate(answer)
        return process.returncode, err

    for wrong in (b"globex\n", b""):
        code, err = await typed(wrong)
        assert (code, b"Nothing was deleted" in err) == (2, True)
    assert (await operator.run(*delete, "--confirm", "Acme")).code == 2
    assert len((await operator.ok("list", *TENANT))["jobs"]) == 1
    code, err = await typed(b"acme\n")
    assert (code, b"1 jobs" in err) == (0, True)
    assert (await operator.ok("list", *TENANT))["jobs"] == []
    assert (await operator.ok(*delete, "--confirm", "acme"))["jobs"] == 0
    assert (await operator.run("show", other["job_id"], "--tenant", "globex")).code == 0


async def test_jobs_without_a_tenant_are_operated_apart(operator: Operator) -> None:
    system = await operator.ok("enqueue", JOBS, "post", '{"flag": ""}')
    await operator.ok("cancel", system["job_id"], *ORLA)
    job = await operator.ok("enqueue", JOBS, "post", '{"flag": ""}', *TENANT)
    await operator.ok("cancel", job["job_id"], *TENANT, *ORLA)
    missing = await operator.run("show", job["job_id"])
    assert (missing.code, "give the tenant" in missing.err) == (3, True)
    assert (await operator.run("list", "--tenant", "")).code != 0
    everyone = await operator.run("list", "--all-tenants")
    assert (system["job_id"] in everyone.out, "acme" in everyone.out) == (True, True)
    cleanup = ("cleanup", "--failed-days", "0", "--delete")
    assert (await operator.ok(*cleanup))["failed"] == 1
    assert (await operator.ok(*cleanup, "--all-tenants"))["failed"] == 1


async def test_empty_answer_says_that_the_work_of_tenants_was_left_out(operator: Operator) -> None:
    job = await operator.ok("enqueue", JOBS, "post", '{"flag": ""}', *TENANT)
    await operator.ok("cancel", job["job_id"], *TENANT, *ORLA)

    async def says(*command: str) -> bool:
        process = await operator.start(*command)
        async with asyncio.timeout(DEADLINE_SECONDS):
            out, _ = await process.communicate()
        assert process.returncode == 0
        return b"--all-tenants" in out

    for command in (("list",), ("schedules", "list"), ("cleanup", "--failed-days", "0")):
        assert await says(*command)
        assert not await says(*command, "--tenant", "globex")
        assert not await says(*command, "--all-tenants")


async def test_schedules_are_managed_by_name(operator: Operator, client: Client) -> None:
    await client.schedule(
        reply, Message("a"), name="daily", tenant="acme", rule="0 9 * * *", zone="Asia/Dubai"
    )
    assert (await operator.ok("schedules", "pause", "daily", *TENANT))["paused"]
    assert not (await operator.ok("schedules", "resume", "daily", *TENANT))["paused"]
    late = ("0 17 * * *", "Asia/Dubai")
    changed = await operator.ok("schedules", "change", "daily", *late, *TENANT)
    assert (changed["rule"], changed["app_rule"]) == ("0 17 * * *", "0 9 * * *")
    assert (await operator.ok("schedules", "restore", "daily", *TENANT))["rule"] == "0 9 * * *"
    second = ("schedules", "add", "second", "--copy-of", "daily", *late, *TENANT)
    assert (await operator.ok(*second))["copy_of"] == "daily"
    assert (await operator.run(*second)).code == 4
    ran = await operator.ok("schedules", "run", "second", *TENANT, *ORLA)
    assert (await operator.ok("show", ran["job_id"], *TENANT))["kind"] == "reply"
    await operator.ok("schedules", "delete", "second", *TENANT)
    await operator.ok("schedules", "delete", "daily", *TENANT)
    assert (await operator.ok("schedules", "list", *TENANT))["schedules"] == []
    assert (await operator.run("schedules", "delete", "daily", *TENANT)).code == 3
    runs = await operator.ok("schedules", "preview", "0 9 * * *", "Asia/Dubai", "--count", "2")
    assert len(runs["runs"]) == 2


async def test_paused_schedule_is_not_said_to_run_next(operator: Operator, client: Client) -> None:
    await client.schedule(reply, Message("a"), name="daily", rule="0 9 * * *", zone="UTC")
    await operator.ok("schedules", "pause", "daily")
    process = await operator.start("schedules", "change", "daily", "0 17 * * *", "UTC")
    out, _ = await process.communicate()
    assert b"paused" in out
    assert b"Next run" not in out


async def test_refusals_have_distinct_codes_and_no_private_data(
    operator: Operator, tmp_path: Path
) -> None:
    job = await operator.ok("enqueue", JOBS, "post", '{"flag": ""}', *TENANT)
    job_id = job["job_id"]
    explained = await operator.ok("explain", job_id, *TENANT)
    assert explained["reason"] == "no_worker"
    cases = {
        ("show", job_id, "--tenant", "globex"): 3,
        ("cancel", job_id, "--tenant", "globex", *ORLA): 3,
        ("retry", job_id, *TENANT, "--generation", "0", *ORLA): 4,
        ("cancel", job_id, *TENANT, "--generation", "7", *ORLA): 4,
        ("wait", job_id, *TENANT, "--timeout", "0.05"): 6,
        ("enqueue", JOBS, "post", '{"flag": 5, "note": "hidden"}', *TENANT): 2,
        ("enqueue", JOBS, "unknown", "{}", *TENANT): 2,
        ("enqueue", "support.missing:jobs", "post", "{}", *TENANT): 2,
        ("--database", f"sqlite:///{tmp_path}/empty.sqlite3", "check"): 5,
        ("--database", "oracle://user:hidden@host/db", "check"): 2,
        ("list", *TENANT, "--limit", "100000"): 2,
        ("cleanup", "--failed-days", "1e300"): 2,
        ("worker", "app"): 2,
        ("worker", ".app:jobs"): 2,
    }
    for arguments, code in cases.items():
        result = await operator.run(*arguments)
        assert result.code == code, (arguments, result.err)
        assert result.out == ""
        assert json.loads(result.err)["error"]["message"]
        assert "hidden" not in result.err
        assert "Traceback" not in result.err


@pytest.mark.parametrize(
    "command", [("list",), ("workers",), ("enqueue", JOBS, "post", '{"flag": ""}')]
)
async def test_missing_tables_are_named_with_the_command_that_makes_them(
    database: Database, command: tuple[str, ...]
) -> None:
    result = await Operator(database.url).run(*command)
    assert (result.code, "fairlane migrate" in result.err) == (5, True)


@pytest.mark.engine("sqlite")
def test_command_in_another_folder_names_the_file_that_it_opened(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.chdir(tmp_path)
    assert main(["--database", "sqlite:///jobs.sqlite3", "list"]) == 5
    assert str(tmp_path / "jobs.sqlite3") in capsys.readouterr().err


@pytest.mark.engine("sqlite")
def test_database_that_is_a_folder_is_named(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    assert main(["--database", f"sqlite:///{tmp_path}", "list"]) == 5
    assert str(tmp_path) in capsys.readouterr().err


async def test_part_of_an_id_is_told_from_a_job_that_does_not_exist(operator: Operator) -> None:
    job_id = (await operator.ok("enqueue", JOBS, "post", '{"flag": ""}', *TENANT))["job_id"]
    part = await operator.run("show", job_id[:8], *TENANT)
    other = await operator.run("show", str(uuid4()), *TENANT)
    assert (part.code, other.code) == (3, 3)
    assert "whole id" in part.err
    assert "whole id" not in other.err


@pytest.mark.engine("sqlite")
@pytest.mark.parametrize("option", [["--json"], ["--database=sqlite:///x"]])
def test_general_option_after_the_command_is_sent_before_it(
    option: list[str], capsys: pytest.CaptureFixture[str]
) -> None:
    with pytest.raises(SystemExit) as refused:
        main(["list", *option])
    assert refused.value.code == 2
    assert "before the command" in capsys.readouterr().err


async def test_module_that_starts_the_program_on_import_is_named(
    database: Database, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    program = "import asyncio\n\nasync def main(): ...\n\nasyncio.run(main())\n"
    (tmp_path / "started_on_import.py").write_text(program)
    monkeypatch.setenv("PYTHONPATH", str(tmp_path))
    result = await Operator(database.url).run("worker", "started_on_import:jobs")
    assert (result.code, "If started_on_import starts" in result.err) == (1, True)


async def test_package_that_the_module_needs_is_told_from_the_module(
    database: Database, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fairlane may be installed apart from the application, as pipx does it."""
    (tmp_path / "shop_jobs.py").write_text("import package_of_the_shop\n")
    monkeypatch.setenv("PYTHONPATH", str(tmp_path))
    result = await Operator(database.url).run("worker", "shop_jobs:jobs")
    assert result.code == 2
    assert "shop_jobs needs 'package_of_the_shop'" in result.err
    assert sys.prefix in json.loads(result.err)["error"]["message"]


async def test_registry_of_another_name_is_suggested(database: Database) -> None:
    result = await Operator(database.url).run("worker", "support.operated_jobs:app")
    assert (result.code, "support.operated_jobs:jobs" in result.err) == (2, True)


@pytest.mark.engine("sqlite")
def test_command_with_closed_output_still_succeeds(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr("sys.stdout", None)
    assert main(["--database", f"sqlite:///{tmp_path}/jobs.sqlite3", "migrate"]) == 0


@pytest.mark.engine("sqlite")
@pytest.mark.skipif(sys.platform == "win32", reason="Windows cannot limit the size of a file")
def test_answer_that_the_disk_has_no_room_for_is_reported_in_one_line(tmp_path: Path) -> None:
    """A limit for the size of a file ends the write as a full disk does."""
    command = f"ulimit -f 0; exec '{COMMAND}' doctor > '{tmp_path / 'answer.txt'}'"
    result = subprocess.run(["/bin/sh", "-c", command], capture_output=True, text=True, check=False)
    assert result.returncode == 1
    assert result.stderr.startswith("fairlane: ")
    assert result.stderr.count("\n") == 1


@pytest.mark.parametrize(
    "set_up",
    [
        "logging.basicConfig(level='INFO', format='app: %(message)s')",
        """logging.config.dictConfig({
            "version": 1,
            "formatters": {"app": {"format": "app: %(message)s"}},
            "handlers": {"app": {"class": "logging.StreamHandler", "formatter": "app"}},
            "root": {"level": "INFO", "handlers": ["app"]},
        })""",
    ],
    ids=["basicConfig", "dictConfig"],
)
async def test_worker_writes_the_log_as_the_application_has_set_it_up(
    database: Database, tmp_path: Path, set_up: str
) -> None:
    (tmp_path / "with_a_log.py").write_text(
        f"import logging.config\nfrom support.operated_jobs import jobs\n{set_up}\n"
    )
    paths = os.pathsep.join((str(tmp_path), str(TESTS)))
    operator = Operator(database.url, PYTHONPATH=paths)
    await operator.ok("migrate")
    process = await operator.start("worker", "with_a_log:jobs", "--name", "worker-1")
    assert process.stderr is not None
    try:
        async with asyncio.timeout(DEADLINE_SECONDS):
            await process.stderr.readuntil(b"app: Worker worker-1 serves")
    finally:
        process.kill()
        await process.communicate()


@pytest.mark.engine("sqlite")
def test_name_that_is_no_text_is_refused(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    database = ("--database", f"sqlite:///{tmp_path}/jobs.sqlite3")
    name = "M\udcfcller"  # How Python passes on a byte that is no UTF-8.
    assert main([*database, "migrate"]) == 0
    assert main([*database, "list", "--tenant", name]) == 2
    assert "tenant is not valid" in capsys.readouterr().err


async def test_malformed_setting_is_named(
    database: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("FAIRLANE_POOL_SIZE", "many")
    result = await Operator(database.url).run("check")
    assert result.code == 2
    assert "FAIRLANE_POOL_SIZE" in result.err


async def test_guard_of_the_tenants_needs_its_user_and_setting(
    operator: Operator, engine_name: str
) -> None:
    half = await operator.run("migrate", "--guard-user", "app")
    assert (half.code, "--guard-setting together" in half.err) == (2, True)
    asked = await operator.run("migrate", "--guard-user", "nobody", "--guard-setting", "app.tenant")
    reason = "has no user 'nobody'" if engine_name == "postgres" else "Only PostgreSQL"
    assert (asked.code, reason in asked.err) == (2, True)
