"""What the admin API lets a user of the application see and change."""

import json
import logging
from collections.abc import Callable, Mapping
from dataclasses import asdict, dataclass
from datetime import UTC, datetime, timedelta
from itertools import count
from typing import Any
from urllib.parse import urlencode

import pytest

from fairlane import ALL, Client, Job, JobState, Publish, Retention
from fairlane.domain.bridges.brokers import Delivery
from fairlane.domain.bridges.refusals import MessageRefusedError, RefusalReason
from fairlane.domain.jobs.entities import All, JobSubmission, Progress
from fairlane.domain.jobs.ports import Settlement
from fairlane.domain.jobs.retention import LONGEST_DAYS
from fairlane.errors import ConfigurationError, StoreBusyError
from fairlane.ui import Action, Guard, Request, api, fairlane_ui
from support.claims import claim_one, settle_one
from support.databases import Database
from support.jobs import Message, export, reply

type Whose = str | All | None
type Asked = tuple[Action, Whose, Whose]

PRIVATE = "a private text"
HANDLER = "handler-wrote-this-unique-text"
TIMES = {"rule": "0 14 * * *", "zone": "UTC"}


@dataclass
class Answer:
    status: int
    text: str

    @property
    def document(self) -> Any:
        return json.loads(self.text)


@dataclass
class Browser:
    """Sends requests to the API as a web server passes them on."""

    client: Client
    guard: Guard
    origins: tuple[str, ...] = ()
    mounted_at: str = ""
    disabled: tuple[str, ...] = ()

    async def send(
        self,
        method: str,
        path: str,
        body: object = None,
        *,
        headers: Mapping[str, str] | None = None,
        **query: Any,
    ) -> Answer:
        sent: list[Any] = []
        given = {"host": "jobs.example.com", **(headers or {})}
        scope = {
            "type": "http",
            "method": method,
            "path": self.mounted_at + path,
            "root_path": self.mounted_at,
            "query_string": urlencode(query, doseq=True).encode(),
            "headers": [(name.encode(), value.encode()) for name, value in given.items()],
        }
        if not isinstance(body, bytes):
            body = b"" if body is None else json.dumps(body).encode()

        async def receive() -> dict[str, Any]:
            return {"type": "http.request", "body": body, "more_body": False}

        async def keep(message: Any) -> None:
            sent.append(message)

        page = fairlane_ui(
            self.client, guard=self.guard, disabled=self.disabled, origins=self.origins
        )
        await page(scope, receive, keep)
        start, end = sent
        return Answer(start["status"], end["body"].decode())

    async def get(self, path: str, **query: Any) -> Answer:
        return await self.send("GET", path, **query)

    async def post(self, path: str, body: object = None, **query: Any) -> Answer:
        return await self.send("POST", path, body, **query)


class Rules:
    """A guard that allows what a test says, and remembers what it was asked."""

    def __init__(self, allows: Callable[[Action, Whose, Whose], bool]) -> None:
        self.allows = allows
        self.asked: list[Asked] = []

    async def __call__(
        self, request: Request, action: Action, tenant: Whose, owner: Whose
    ) -> str | None:
        self.asked.append((action, tenant, owner))
        return "orla" if self.allows(action, tenant, owner) else None


def everything(_action: Action, _tenant: Whose, _owner: Whose) -> bool:
    return True


async def failed_job(
    client: Client, *, state: JobState = JobState.FAILED, **submission: Any
) -> Job:
    """Store a job whose only attempt failed, or ended in another state."""
    submitted = await client.enqueue(reply, Message(PRIVATE), **submission)
    return await fail(client, submitted.job_id, submission.get("tenant"), state=state)


async def fail(
    client: Client, job_id: str, tenant: str | None, *, state: JobState = JobState.FAILED
) -> Job:
    """Let the next attempt of a waiting job fail, or end in another state."""
    job = await claim_one(client.store, job_id, owner="worker", lease_seconds=60)
    assert job is not None
    await settle_one(client.store, job, Settlement(state=state, error="Broken", message=PRIVATE))
    failed = await client.get(job_id, tenant=tenant)
    assert failed is not None
    return failed


async def failed_with(client: Client, error: str) -> str:
    """Store a failed job whose latest error is this text, and return its id."""
    submitted = await client.enqueue(reply, Message("a"))
    job = await claim_one(client.store, submitted.job_id, owner="worker", lease_seconds=60)
    assert job is not None
    await settle_one(client.store, job, Settlement(state=JobState.FAILED, error=error))
    return submitted.job_id


async def test_retry_is_recorded_under_the_name_the_guard_returned(client: Client) -> None:
    job = await failed_job(client, tenant="acme")
    browser = Browser(client, Rules(everything), mounted_at="/admin/jobs")
    named = {"id": job.id, "tenant": "acme"}
    body = {"generation": job.generation, "reason": "The mail server is back"}
    stale = await browser.post("/api/job/retry", {**body, "generation": 0}, **named)
    assert stale.status == 409
    retried = await browser.post("/api/job/retry", body, **named)
    assert retried.document["job"]["state"] == "waiting"
    shown = (await browser.get("/api/job", **named)).document
    assert shown["history"][-1]["actor"] == "orla"
    assert shown["history"][-1]["note"] == "The mail server is back"
    assert shown["explanation"]["reason"] == "no_worker"


async def test_job_of_a_lost_worker_is_shown_as_such_and_can_be_ended(client: Client) -> None:
    submitted = await client.enqueue(reply, Message(PRIVATE), tenant="acme")
    await claim_one(client.store, submitted.job_id, lease_seconds=0)
    browser = Browser(client, Rules(everything))
    named = {"id": submitted.job_id, "tenant": "acme"}
    (listed,) = (await browser.get("/api/jobs/page", tenant="acme")).document["jobs"]
    assert (listed["state"], listed["worker_lost_at"] is None) == ("running", False)
    shown = (await browser.get("/api/job", **named)).document
    assert shown["explanation"]["reason"] == "worker_lost"
    cancelled = (await browser.post("/api/job/cancel", {}, **named)).document["job"]
    assert (cancelled["state"], cancelled["worker_lost_at"]) == ("cancelled", None)


async def test_many_jobs_are_retried_together_and_each_one_says_how_it_ended(
    client: Client,
) -> None:
    failed = [await failed_job(client, tenant="acme") for _ in range(3)]
    changed = await failed_job(client, tenant="acme")
    await client.retry(changed, actor="ada")
    await fail(client, changed.id, "acme")
    waiting = await client.enqueue(reply, Message("a"), tenant="acme")
    refused = await failed_job(client, tenant="other")
    chosen = [
        *({"id": job.id, "tenant": "acme", "generation": job.generation} for job in failed),
        {"id": changed.id, "tenant": "acme", "generation": changed.generation},
        {"id": waiting.job_id, "tenant": "acme", "generation": 0},
        {"id": refused.id, "tenant": "other", "generation": refused.generation},
        {"id": "gone", "tenant": "acme", "generation": 1},
    ]
    guard = Rules(lambda _action, tenant, _owner: tenant == "acme")
    answer = await Browser(client, guard).post(
        "/api/jobs/retry", {"jobs": chosen, "reason": "The mail server is back"}
    )
    ended = answer.document["jobs"]
    assert [each["id"] for each in ended] == [each["id"] for each in chosen]
    assert [each["state"] for each in ended] == ["waiting"] * 3 + [None] * 4
    assert [bool(each["error"]) for each in ended] == [False] * 3 + [True] * 4
    history = await client.history(failed[2].id, tenant="acme")
    assert (history[-1].actor, history[-1].note) == ("orla", "The mail server is back")
    assert await client.get(refused.id, tenant="other") == refused


async def test_an_outage_half_way_through_many_jobs_tells_which_ones_are_done(
    client: Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    failed = [await failed_job(client) for _ in range(3)]
    chosen = [{"id": job.id, "tenant": None, "generation": job.generation} for job in failed]
    browser, retry, calls = Browser(client, Rules(everything)), client.store.retry, count(1)

    async def retry_until_the_outage(*args: Any, **named: Any) -> Job:
        if next(calls) in (2, 3):
            raise StoreBusyError("The database was away.")
        return await retry(*args, **named)

    monkeypatch.setattr(client.store, "retry", retry_until_the_outage)
    first = await browser.post("/api/jobs/retry", {"jobs": chosen})
    assert [each["id"] for each in first.document["jobs"]] == [failed[0].id]
    assert (await browser.post("/api/jobs/retry", {"jobs": chosen[1:]})).status == 503
    last = await browser.post("/api/jobs/retry", {"jobs": chosen[1:]})
    assert [each["state"] for each in last.document["jobs"]] == ["waiting", "waiting"]


async def test_many_jobs_are_cancelled_together(client: Client) -> None:
    ids = [(await client.enqueue(reply, Message("a"))).job_id for _ in range(3)]
    chosen = [{"id": job_id, "tenant": None, "generation": 0} for job_id in ids]
    seen = Rules(lambda action, *_: action is Action.VIEW)
    refused = await Browser(client, seen).post("/api/jobs/cancel", {"jobs": chosen})
    assert {each["state"] for each in refused.document["jobs"]} == {None}
    answer = await Browser(client, Rules(everything)).post("/api/jobs/cancel", {"jobs": chosen})
    assert {each["state"] for each in answer.document["jobs"]} == {"cancelled"}


async def test_failed_jobs_are_put_together_by_their_reason(client: Client) -> None:
    async def fail(error: str) -> None:
        job = await claim_one(
            client.store,
            (await client.enqueue(reply, Message("a"), tenant="acme")).job_id,
            owner="worker",
            lease_seconds=60,
        )
        assert job is not None
        await settle_one(client.store, job, Settlement(state=JobState.FAILED, error=error))

    for number in range(5):
        await fail(f"NoSuchFile: {number}.pdf")
    await fail("CardError: declined")
    await fail("CardError: expired")
    browser = Browser(client, Rules(everything))
    found = (await browser.get("/api/reasons", tenant="acme", state="failed")).document
    assert [(each["error"], each["jobs"]) for each in found["reasons"]] == [
        ("NoSuchFile", 5),
        ("CardError: declined", 1),
        ("CardError: expired", 1),
    ]
    assert (found["looked_at"], found["more"]) == (7, False)
    listed = await browser.get("/api/jobs", tenant="acme", error="NoSuchFile")
    assert len(listed.document["jobs"]) == 5
    activity = (await browser.get("/api/activity", tenant="acme")).document["periods"]
    assert sum(period["failed"] for period in activity) == 7


@pytest.mark.parametrize("path", ["/api/jobs", "/api/jobs/page"])
async def test_failed_job_is_found_by_exactly_its_error_code(client: Client, path: str) -> None:
    submitted = await client.enqueue(reply, Message("a"), tenant="acme")
    job = await claim_one(client.store, submitted.job_id, owner="worker", lease_seconds=60)
    assert job is not None
    ended = Settlement(
        state=JobState.FAILED, error="JobFailedError: old", error_code="CARD_EXPIRED"
    )
    await settle_one(client.store, job, ended)
    browser = Browser(client, Rules(everything))
    (found,) = (await browser.get(path, tenant="acme", error_code="CARD_EXPIRED")).document["jobs"]
    assert (found["error"], found["error_code"]) == ("JobFailedError: old", "CARD_EXPIRED")
    assert (await browser.get(path, tenant="acme", error_code="CARD")).document["jobs"] == []


async def test_whole_list_is_read_in_steps_without_a_gap_or_a_repeated_job(client: Client) -> None:
    submitted = [(await client.enqueue(reply, Message("a"))).job_id for _ in range(5)]
    browser = Browser(client, Rules(everything))
    first = (await browser.get("/api/jobs", limit=2)).document
    second = (await browser.get("/api/jobs", limit=2, before=first["next_before"])).document
    last = (await browser.get("/api/jobs", limit=2, before=second["next_before"])).document
    read = [job["id"] for page in (first, second, last) for job in page["jobs"]]
    assert (read, last["next_before"]) == (submitted[::-1], None)


async def test_rare_job_in_a_long_queue_is_found_step_by_step(
    client: Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    rare = [await client.enqueue(export, Message("a")) for _ in range(2)]
    for _ in range(9):
        await client.enqueue(reply, Message("a"))
    monkeypatch.setattr(api, "JOBS_SEARCHED_AT_ONCE", 3)
    monkeypatch.setattr(api, "SEARCH_SECONDS", 0)
    browser = Browser(client, Rules(everything))
    found: list[str] = []
    steps = 0
    more: dict[str, int] | None = {}
    while more is not None:
        page = (await browser.get("/api/jobs", kind="export", limit=1, **more)).document
        found += [job["id"] for job in page["jobs"]]
        steps += 1
        more = None if page["next_before"] is None else {"before": page["next_before"]}
    assert found == [rare[1].job_id, rare[0].job_id]
    assert steps > 3


async def test_list_has_pages_in_the_order_and_for_the_time_that_the_user_chose(
    client: Client,
) -> None:
    submitted = [
        (await client.enqueue(definition, Message("a"), tenant="acme")).job_id
        for definition in (reply, export, reply)
    ]
    browser = Browser(client, Rules(everything))

    async def page(**query: Any) -> tuple[list[int], int, bool, object]:
        answer = (await browser.get("/api/jobs/page", tenant="acme", **query)).document
        listed = [submitted.index(job["id"]) for job in answer["jobs"]]
        return listed, answer["total"], answer["more"], answer["searched_to"]

    assert await page(page=2, limit=2) == ([0], 3, False, None)
    assert await page(sort="kind", order="asc") == ([1, 2, 0], 3, False, None)
    assert (await page(since="2000-01-01T00:00:00Z", until="2001-01-01T00:00:00Z"))[1] == 0
    assert (await page(since="2000-01-01T04:00:00+04:00"))[1] == 3
    old = await browser.get("/api/counts", tenant="acme", until="2001-01-01T00:00:00Z")
    assert set(old.document["counts"].values()) == {0}
    for wrong in ({"since": "yesterday"}, {"until": "2001-01-01"}, {"sort": "payload"}):
        assert (await browser.get("/api/jobs/page", tenant="acme", **wrong)).status == 400


async def test_uncertain_job_is_resolved_as_the_user_says(client: Client) -> None:
    job = await failed_job(client, state=JobState.UNCERTAIN)
    browser = Browser(client, Rules(everything))
    body = {"generation": job.generation, "outcome": "succeeded"}
    resolved = await browser.post("/api/job/resolve", body, id=job.id)
    assert resolved.document["job"]["state"] == "succeeded"


async def test_refused_or_broken_guard_leaves_everything_unread_and_unchanged(
    client: Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    job = await failed_job(client, tenant="acme")
    await client.schedule(reply, Message(PRIVATE), name="a/b", rule="0 9 * * *", zone="UTC")

    async def broken(_request: Request, _action: Action, _tenant: Whose, _owner: Whose) -> str:
        raise PermissionError("The login service is away.")

    async def careless(_request: Request, _action: Action, _tenant: Whose, _owner: Whose) -> Any:
        return True

    def plain(_request: Request, _action: Action, _tenant: Whose, _owner: Whose) -> Any:
        return "ada"

    refused = Browser(client, Rules(lambda *_: False))
    named = {"id": job.id, "tenant": "acme"}
    requests: list[tuple[str, str, object, dict[str, Any]]] = [
        ("GET", "/api/job", None, named),
        ("POST", "/api/job/retry", {"generation": job.generation}, named),
        ("POST", "/api/job/run-now", None, named),
        ("POST", "/api/job/cancel", None, named),
        ("DELETE", "/api/schedule", None, {"name": "a/b"}),
        ("POST", "/api/schedule/pause", None, {"name": "a/b"}),
        ("POST", "/api/schedule/change", TIMES, {"name": "a/b"}),
        ("POST", "/api/schedule/restore", None, {"name": "a/b"}),
        ("POST", "/api/schedule/add", {"name": "c", **TIMES}, {"name": "a/b"}),
        ("POST", "/api/schedule/run", None, {"name": "a/b"}),
        ("GET", "/api/schedule/preview", None, {"name": "a/b", **TIMES}),
        ("GET", "/api/clean-up", None, {"all_tenants": "true"}),
        ("POST", "/api/clean-up", {"failed_days": 0}, {"all_tenants": "true"}),
        ("POST", "/api/clean-up/preview", {"failed_days": 0}, {"all_tenants": "true"}),
        ("GET", "/api/jobs", None, {"tenant": "acme"}),
        ("GET", "/api/jobs/page", None, {"tenant": "acme"}),
        ("GET", "/api/counts", None, {"tenant": "acme"}),
        ("GET", "/api/schedules", None, {}),
        ("GET", "/api/workers", None, {}),
        ("GET", "/api/actions", None, {}),
        ("GET", "/api/reasons", None, {"tenant": "acme"}),
        ("GET", "/api/activity", None, {"tenant": "acme"}),
    ]
    for method, path, body, query in requests:
        answer = await refused.send(method, path, body, **query)
        assert (path, answer.status, list(answer.document)) == (path, 403, ["error"])
        with pytest.raises(PermissionError):
            await Browser(client, broken).send(method, path, body, **query)
        with pytest.raises(ConfigurationError, match="guard"):
            await Browser(client, careless).send(method, path, body, **query)
        with pytest.raises(ConfigurationError, match="async"):
            await Browser(client, plain).send(method, path, body, **query)
    assert await client.get(job.id, tenant="acme") == job
    (schedule,) = await client.schedules()
    assert not schedule.schedule.paused

    async def read(*_: object, **__: object) -> None:
        raise AssertionError("The database was read before the guard allowed it.")

    reads = ("jobs", "page", "span", "counts", "schedules", "workers", "activity")
    for name in (*reads, "clean_up", "preview_cleanup"):
        monkeypatch.setattr(client.store, name, read)
    for method, path, body, query in requests[11:]:
        assert (await refused.send(method, path, body, **query)).status == 403


async def test_no_answer_holds_the_data_of_a_job_when_view_data_is_refused(client: Client) -> None:
    job = await failed_job(client)
    named = {"id": job.id}
    browser = Browser(client, Rules(lambda action, *_: action is not Action.VIEW_DATA))
    answers = [
        await browser.get("/api/job", **named),
        await browser.get("/api/job/data", **named),
        await browser.get("/api/jobs", all_tenants="true"),
        await browser.get("/api/jobs/page"),
        await browser.get("/api/reasons"),
        await browser.post("/api/job/retry", {"generation": job.generation}, **named),
        await browser.post("/api/job/cancel", **named),
    ]
    assert [answer.status for answer in answers] == [200, 403, 200, 200, 200, 200, 200]
    assert not [answer for answer in answers if PRIVATE in answer.text]
    assert "view_data" not in answers[0].document["actions"]
    data = await Browser(client, Rules(everything)).get("/api/job/data", **named)
    (failed, *_) = await client.history(job.id, tenant=None)
    assert data.document == {
        "payload": {"text": PRIVATE},
        "result": None,
        "error_messages": [{"attempt": 1, "at": failed.at.isoformat(), "message": PRIVATE}],
    }


async def test_message_of_an_error_cannot_be_guessed_through_the_search(client: Client) -> None:
    await failed_job(client)
    browser = Browser(client, Rules(lambda action, *_: action is not Action.VIEW_DATA))
    assert len((await browser.get("/api/jobs", error="Broken")).document["jobs"]) == 1
    assert (await browser.get("/api/jobs", error=PRIVATE)).document["jobs"] == []


async def test_hidden_error_text_cannot_be_told_apart_by_a_search(client: Client) -> None:
    real = "the card of this person expired"
    wanted = await failed_with(client, f"JobFailedError: {real}")
    others = [
        await failed_with(client, "JobFailedError: the courier is closed"),
        await failed_with(client, "JobFailedError: the printer is empty"),
    ]
    hidden = Browser(client, Rules(lambda action, *_: action is not Action.VIEW_DATA))
    seen = Browser(client, Rules(everything))
    real_start = f"JobFailedError: {real[:8]}"
    guessed = "JobFailedError: something else"

    async def found(browser: Browser, error: str, **query: Any) -> tuple[list[str], int, bool]:
        listed = (await browser.get("/api/jobs", error=error, **query)).document["jobs"]
        page = (await browser.get("/api/jobs/page", error=error, **query)).document
        ids = [job["id"] for job in listed]
        assert [job["id"] for job in page["jobs"]] == ids
        return ids, page["total"], page["more"]

    hidden_real = await found(hidden, real_start, limit=2)
    hidden_guess = await found(hidden, guessed, limit=2)
    assert hidden_real == hidden_guess
    ids, total, more = hidden_real
    stored = await client.page(error="JobFailedError", limit=2)
    assert (len(ids), total, more) == (2, stored.total, stored.more)
    assert total == 3
    assert set(ids) <= {wanted, *others}
    rest = (await hidden.get("/api/jobs/page", error=real_start, page=2, limit=2)).document
    stored_rest = await client.page(2, error="JobFailedError", limit=2)
    assert [job["id"] for job in rest["jobs"]] == [job.id for job in stored_rest.jobs]
    assert (len(rest["jobs"]), rest["total"], rest["more"]) == (1, 3, False)

    assert await found(seen, real_start) == ([wanted], 1, False)
    assert await found(seen, guessed) == ([], 0, False)


async def test_hidden_data_leaves_handler_texts_out_of_every_answer(client: Client) -> None:
    """A unique progress text and JobFailedError text must not appear in any answer."""
    running = await client.enqueue(reply, Message("a"))
    claimed = await claim_one(client.store, running.job_id, owner="worker", lease_seconds=60)
    assert claimed is not None
    await client.store.save_progress([(claimed, Progress(percent=40, text=HANDLER))])
    failed = await client.enqueue(reply, Message("b"))
    ended = await claim_one(client.store, failed.job_id, owner="worker", lease_seconds=60)
    assert ended is not None
    await settle_one(
        client.store,
        ended,
        Settlement(
            state=JobState.FAILED,
            error=f"JobFailedError: {HANDLER}",
            error_code="CARD_EXPIRED",
        ),
    )
    failed_job_now = await client.get(failed.job_id)
    assert failed_job_now is not None
    named = {"id": failed.job_id}
    browser = Browser(client, Rules(lambda action, *_: action is not Action.VIEW_DATA))
    answers = [
        await browser.get("/api/jobs", all_tenants="true"),
        await browser.get("/api/jobs/page"),
        await browser.get("/api/jobs", error=HANDLER),
        await browser.get("/api/jobs/page", error=HANDLER),
        await browser.get("/api/reasons"),
        await browser.get("/api/job", id=running.job_id),
        await browser.get("/api/job", **named),
        await browser.get("/api/job/data", **named),
        await browser.post("/api/job/retry", {"generation": failed_job_now.generation}, **named),
        await browser.post(
            "/api/jobs/retry",
            {
                "jobs": [
                    {
                        "id": failed.job_id,
                        "tenant": None,
                        "generation": failed_job_now.generation,
                    }
                ]
            },
        ),
        await browser.post("/api/job/cancel", id=running.job_id),
        await browser.get("/api/actions", all_tenants="true"),
        await browser.get("/api/counts"),
        await browser.get("/api/activity"),
        await browser.get("/api/workers"),
        await browser.get("/api/schedules"),
    ]
    leaked = [answer.text for answer in answers if HANDLER in answer.text]
    assert leaked == []
    listed = {job["id"]: job for job in answers[0].document["jobs"]}
    assert listed[running.job_id]["progress"]["percent"] == 40
    assert listed[running.job_id]["progress"]["text"] is None
    assert listed[running.job_id]["progress"]["text_hidden"] is True
    assert listed[failed.job_id]["error"] == "JobFailedError"
    assert listed[failed.job_id]["error_code"] == "CARD_EXPIRED"
    assert listed[failed.job_id]["error_hidden"] is True
    shown = answers[6].document
    assert shown["job"]["error"] == "JobFailedError"
    assert shown["history"][-1]["note"] == "JobFailedError"
    assert shown["history"][-1]["note_hidden"] is True
    reasons = answers[4].document["reasons"]
    assert reasons[0]["error"] == "JobFailedError"
    assert (await browser.get("/api/jobs", error="JobFailedError")).document["jobs"]
    seen = await Browser(client, Rules(everything)).get("/api/job", **named)
    assert HANDLER in seen.text
    progress = await Browser(client, Rules(everything)).get("/api/job", id=running.job_id)
    assert HANDLER in progress.text
    assert "text_hidden" not in progress.document["job"]["progress"]
    assert "error_hidden" not in seen.document["job"]


async def test_user_who_may_only_look_repairs_nothing(client: Client) -> None:
    failed = await failed_job(client)
    uncertain = await failed_job(client, state=JobState.UNCERTAIN)
    browser = Browser(client, Rules(lambda action, *_: action is Action.VIEW))
    chosen = {"jobs": [{"id": failed.id, "tenant": None, "generation": failed.generation}]}
    many = [await browser.post(f"/api/jobs/{action}", chosen) for action in ("retry", "cancel")]
    single = [
        await browser.post("/api/job/retry", {"generation": failed.generation}, id=failed.id),
        await browser.post(
            "/api/job/resolve",
            {"generation": uncertain.generation, "outcome": "succeeded"},
            id=uncertain.id,
        ),
    ]
    assert [answer.document["jobs"][0]["state"] for answer in many] == [None, None]
    assert [answer.status for answer in single] == [403, 403]
    assert [await client.get(job.id) for job in (failed, uncertain)] == [failed, uncertain]


async def test_user_who_may_retry_cannot_cancel(client: Client) -> None:
    job = await failed_job(client, tenant="acme")
    named = {"id": job.id, "tenant": "acme"}
    browser = Browser(client, Rules(lambda action, *_: action in (Action.VIEW, Action.RETRY)))
    assert (await browser.get("/api/job", **named)).document["actions"] == ["retry"]
    retry = await browser.post("/api/job/retry", {"generation": job.generation}, **named)
    cancel = await browser.post("/api/job/cancel", **named)
    assert (retry.status, cancel.status) == (200, 403)
    waiting = await client.get(job.id, tenant="acme")
    assert waiting is not None
    assert waiting.state is JobState.WAITING


async def test_delayed_job_is_run_now_by_who_may(client: Client) -> None:
    submitted = await client.enqueue(
        reply, Message("a"), tenant="acme", due_at=datetime.now(UTC) + timedelta(days=1)
    )
    named = {"id": submitted.job_id, "tenant": "acme"}
    refused = Browser(client, Rules(lambda action, *_: action is not Action.RUN_NOW))
    assert "run_now" not in (await refused.get("/api/job", **named)).document["actions"]
    assert (await refused.post("/api/job/run-now", **named)).status == 403
    untouched = await client.get(submitted.job_id, tenant="acme")
    assert untouched is not None
    assert untouched.state is JobState.SCHEDULED
    browser = Browser(client, Rules(everything))
    assert "run_now" in (await browser.get("/api/job", **named)).document["actions"]
    first = await browser.post("/api/job/run-now", {"reason": "They called"}, **named)
    assert (first.document["job"]["state"], first.document["changed"]) == ("waiting", True)
    second = await browser.post("/api/job/run-now", **named)
    assert (second.status, second.document["changed"]) == (200, False)
    assert second.document["summary"] != first.document["summary"]
    (entry,) = await client.history(submitted.job_id, tenant="acme")
    assert (entry.event, entry.actor, entry.note) == ("run_now", "orla", "They called")


async def test_user_of_one_tenant_sees_nothing_of_another(client: Client) -> None:
    ours = await client.enqueue(reply, Message("a"), tenant="acme")
    theirs = await client.enqueue(reply, Message("b"), tenant="other")
    browser = Browser(client, Rules(lambda _action, tenant, _owner: tenant == "acme"))
    listed = await browser.get("/api/jobs", tenant="acme")
    assert [job["id"] for job in listed.document["jobs"]] == [ours.job_id]
    for query in ({"tenant": "other"}, {"all_tenants": "true"}, {}):
        assert (await browser.get("/api/jobs", **query)).status == 403
        assert (await browser.get("/api/counts", **query)).status == 403
    assert (await browser.get("/api/job", id=theirs.job_id, tenant="other")).status == 403
    # The request names a tenant the user may see, and the job belongs to another one.
    for path in ("/api/job/cancel", "/api/job/retry"):
        body = {"generation": 0} if path.endswith("retry") else None
        assert (await browser.post(path, body, id=theirs.job_id, tenant="acme")).status == 404
    untouched = await client.get(theirs.job_id, tenant="other")
    assert untouched is not None
    assert untouched.state is JobState.WAITING


async def test_user_sees_only_their_own_jobs(client: Client) -> None:
    own = await client.enqueue(reply, Message("a"), tenant="acme", owner="u1", ordering_key="k")
    someone = await client.enqueue(reply, Message("b"), tenant="acme", owner="u2")
    nobody = await client.enqueue(reply, Message("c"), tenant="acme")
    browser = Browser(
        client, Rules(lambda _action, tenant, owner: (tenant, owner) == ("acme", "u1"))
    )
    listed = await browser.get("/api/jobs", tenant="acme", owner="u1")
    assert [job["id"] for job in listed.document["jobs"]] == [own.job_id]
    assert (await browser.get("/api/jobs", tenant="acme")).status == 403
    assert (await browser.get("/api/jobs", tenant="acme", owner="u2")).status == 403
    assert (await browser.get("/api/job", id=own.job_id, tenant="acme")).status == 200
    # A job of somebody else and one that does not exist cannot be told apart.
    hidden = [
        await browser.get("/api/job", id=job_id, tenant="acme")
        for job_id in (someone.job_id, nobody.job_id, "no-such-job")
    ]
    assert [answer.status for answer in hidden] == [403] * 3
    assert len({answer.text for answer in hidden}) == 1


async def test_the_job_that_blocks_another_is_named_only_to_who_may_see_it(client: Client) -> None:
    first = await client.enqueue(reply, Message("a"), owner="u2", ordering_key="k")
    second = await client.enqueue(reply, Message("b"), owner="u1", ordering_key="k")

    async def blocked_by(guard: Guard) -> object:
        answer = await Browser(client, guard).get("/api/job", id=second.job_id)
        assert answer.document["explanation"]["reason"] == "ordering"
        return answer.document["explanation"]["blocked_by"]

    assert await blocked_by(Rules(everything)) == first.job_id
    assert await blocked_by(Rules(lambda _action, _tenant, owner: owner == "u1")) is None


async def test_guard_of_a_project_without_tenants_and_owners(client: Client) -> None:
    submitted = await client.enqueue(export, Message("a"))
    guard = Rules(everything)
    browser = Browser(client, guard)
    await browser.get("/api/jobs", all_tenants="true")
    assert guard.asked == [(Action.VIEW, ALL, ALL), (Action.VIEW_DATA, None, None)]
    guard.asked.clear()
    await browser.post("/api/job/cancel", id=submitted.job_id)
    assert guard.asked == [
        (Action.VIEW, None, None),
        (Action.CANCEL, None, None),
        (Action.VIEW_DATA, None, None),
    ]


async def test_list_asks_view_data_once_for_jobs_of_the_same_tenant_and_owner(
    client: Client,
) -> None:
    await client.enqueue(reply, Message("a"), tenant="acme", owner="u1")
    await client.enqueue(reply, Message("b"), tenant="acme", owner="u1")
    guard = Rules(everything)
    await Browser(client, guard).get("/api/jobs", tenant="acme", owner="u1")
    assert guard.asked.count((Action.VIEW_DATA, "acme", "u1")) == 1


@pytest.mark.parametrize(
    ("headers", "accepted"),
    [
        ({"sec-fetch-site": "cross-site"}, False),
        ({"sec-fetch-site": "same-site", "origin": "https://evil.example.com"}, False),
        ({"origin": "https://evil.example.org"}, False),
        ({"origin": "null"}, False),
        ({"sec-fetch-site": "same-origin", "origin": "https://jobs.example.com"}, True),
        ({"origin": "http://jobs.example.com"}, True),
        ({"sec-fetch-site": "same-site", "origin": "https://app.example.com"}, True),
        ({}, True),
    ],
)
async def test_request_that_another_website_sends_is_refused(
    client: Client, headers: dict[str, str], accepted: bool, caplog: pytest.LogCaptureFixture
) -> None:
    submitted = await client.enqueue(reply, Message("a"))
    browser = Browser(client, Rules(everything), origins=("https://app.example.com",))
    answer = await browser.send("POST", "/api/job/cancel", headers=headers, id=submitted.job_id)
    assert answer.status == (200 if accepted else 403)
    job = await client.get(submitted.job_id)
    assert job is not None
    assert job.state is (JobState.CANCELLED if accepted else JobState.WAITING)
    # Behind a proxy that changes the Host header, the operator finds both addresses in the log.
    assert ("jobs.example.com" in caplog.text) is not accepted


@pytest.mark.parametrize(
    "options", [{"origins": ["app.example.com"]}, {"origins": ["https://a.com/"]}, {"live": "yes"}]
)
async def test_option_that_would_never_work_is_refused_at_once(
    client: Client, options: dict[str, Any]
) -> None:
    with pytest.raises(ConfigurationError):
        fairlane_ui(client, guard=Rules(everything), **options)


async def test_schedule_that_somebody_deleted_is_not_found(client: Client) -> None:
    browser = Browser(client, Rules(everything))
    for answer in (
        await browser.get("/api/schedule", name="gone"),
        await browser.post("/api/schedule/pause", name="gone"),
    ):
        assert (answer.status, "gone" in answer.document["error"]) == (404, True)


async def test_schedule_is_changed_added_and_run_as_the_guard_allows(client: Client) -> None:
    await client.schedule(reply, Message("a"), name="a/b", rule="0 13 * * *", zone="UTC")
    browser = Browser(client, Rules(everything))
    preview = await browser.get("/api/schedule/preview", name="a/b", **TIMES)
    assert [run[10:16] for run in preview.document["runs"]] == ["T14:00"] * 3
    added = await browser.post("/api/schedule/add", {"name": "c", **TIMES}, name="a/b")
    assert added.document["schedule"]["copy_of"] == "a/b"
    twice = await browser.post("/api/schedule/change", TIMES, name="a/b")
    assert (twice.status, "same times" in twice.document["error"]) == (409, True)
    changed = await browser.post("/api/schedule/change", {**TIMES, "rule": "0 9 * * *"}, name="a/b")
    assert changed.document["schedule"]["app_rule"] == "0 13 * * *"
    restored = await browser.post("/api/schedule/restore", name="a/b")
    assert restored.document["schedule"]["rule"] == "0 13 * * *"
    ran = await browser.post("/api/schedule/run", {"reason": "Now"}, name="c")
    job = await browser.get("/api/job", id=ran.document["job_id"])
    assert [entry["actor"] for entry in job.document["history"]] == ["orla"]
    for wrong in ({"rule": "0 25 * * *"}, {"zone": "Mars/Base"}, {"rule": ""}):
        assert (
            await browser.post("/api/schedule/change", {**TIMES, **wrong}, name="c")
        ).status == 400


async def test_list_of_schedules_holds_only_those_of_the_named_tenant_and_owner(
    client: Client,
) -> None:
    whose = (("acme", "ada"), ("acme", "bob"), ("globex", "ada"), (None, None))
    for tenant, owner in whose:
        name = f"{tenant} {owner}"
        await client.schedule(
            reply,
            Message("a"),
            name=name,
            tenant=tenant,
            owner=owner,
            rule="0 14 * * *",
            zone="UTC",
        )

    def ada_of_acme(_action: Action, tenant: Whose, owner: Whose) -> bool:
        return (tenant, owner) == ("acme", "ada")

    async def names(guard: Guard, **query: str) -> list[str] | int:
        answer = await Browser(client, guard).get("/api/schedules", **query)
        listed = answer.document.get("schedules")
        return answer.status if listed is None else sorted(each["name"] for each in listed)

    ada, admin = Rules(ada_of_acme), Rules(everything)
    assert await names(ada, tenant="acme", owner="ada") == ["acme ada"]
    assert await names(ada, tenant="acme") == 403
    assert await names(ada, tenant="globex", owner="ada") == 403
    assert await names(admin, tenant="acme") == ["acme ada", "acme bob"]
    assert await names(admin, all_tenants="true", owner="ada") == ["acme ada", "globex ada"]
    assert await names(admin) == ["None None"]


async def test_disabled_action_is_refused_and_not_offered(client: Client) -> None:
    await client.schedule(reply, Message("a"), name="files", rule="0 13 * * *", zone="UTC")
    browser = Browser(client, Rules(everything), disabled=("change_schedule", "add_schedule"))
    shown = await browser.get("/api/schedule", name="files")
    assert shown.document["actions"] == ["run_schedule", "pause_schedule", "delete_schedule"]
    assert "change_schedule" not in (await browser.get("/api/actions")).document["actions"]
    assert (await browser.post("/api/schedule/change", TIMES, name="files")).status == 403
    assert (await browser.post("/api/schedule/restore", name="files")).status == 403
    with pytest.raises(ConfigurationError, match="edit_schedule"):
        fairlane_ui(client, guard=Rules(everything), disabled=["edit_schedule"])


async def test_schedule_that_the_server_cannot_read_is_named_to_who_may_see_it(
    client: Client, database: Database, caplog: pytest.LogCaptureFixture
) -> None:
    for name in ("daily", "weekly"):
        await client.schedule(
            reply, Message("a"), name=name, tenant="acme", rule="0 9 * * *", zone="UTC"
        )
    transaction = await database.begin()
    await transaction.run(
        "UPDATE fairlane_schedules SET zone = 'Mars/Olympus' WHERE name = 'weekly'"
    )
    await transaction.commit()
    await transaction.close()
    browser = Browser(client, Rules(everything))
    for answer in (
        await browser.get("/api/schedules", tenant="acme"),
        await browser.get("/api/schedule", tenant="acme", name="daily"),
    ):
        assert answer.status == 503
        assert "'weekly'" in answer.document["error"]
        assert "Mars/Olympus" in answer.document["error"]
    assert "Mars/Olympus" in caplog.text
    stranger = Browser(client, Rules(lambda _action, _tenant, _owner: False))
    for answer in (
        await stranger.get("/api/schedules", tenant="acme"),
        await stranger.get("/api/schedule", tenant="acme", name="daily"),
    ):
        assert answer.status == 403
        assert "weekly" not in answer.document["error"]


async def test_schedule_with_a_slash_is_paused_resumed_and_deleted_by_name(
    client: Client, caplog: pytest.LogCaptureFixture
) -> None:
    await client.schedule(reply, Message("a"), name="a/b", rule="0 9 * * *", zone="UTC")
    browser = Browser(client, Rules(everything))
    with caplog.at_level(logging.INFO, "fairlane.audit"):
        paused = await browser.post("/api/schedule/pause", name="a/b")
        resumed = await browser.post("/api/schedule/resume", name="a/b")
        deleted = await browser.send("DELETE", "/api/schedule", name="a/b")
    assert paused.document["schedule"]["paused"]
    assert not resumed.document["schedule"]["paused"]
    assert deleted.status == 200
    assert await client.schedules() == []
    assert [record.getMessage().split(":")[0] for record in caplog.records] == [
        "pause by orla",
        "resume by orla",
        "delete by orla",
    ]


async def test_cleanup_without_a_tenant_leaves_the_jobs_of_every_tenant(client: Client) -> None:
    kept = await failed_job(client, tenant="acme")
    await failed_job(client)
    browser = Browser(client, Rules(everything))
    ages = {"failed_days": 0, "succeeded_days": None}
    assert (await browser.post("/api/clean-up/preview", ages)).document["failed"] == 1
    assert (await browser.post("/api/clean-up", ages)).document["failed"] == 1
    assert await client.get(kept.id, tenant="acme") is not None


async def test_cleanup_defaults_are_those_of_retention(client: Client) -> None:
    answer = await Browser(client, Rules(everything)).get("/api/clean-up", all_tenants="true")
    assert answer.status == 200
    assert answer.document == {"ages": asdict(Retention()), "longest_days": LONGEST_DAYS}


async def test_cleanup_counts_only_old_broker_rows(client: Client) -> None:
    kept = await failed_job(client)
    submitted = await client.store.enqueue(
        JobSubmission(kind="reply", payload="{}", publish=Publish.OUTCOME)
    )
    job = await claim_one(client.store, submitted.job_id)
    assert job is not None
    await settle_one(client.store, job, Settlement(state=JobState.SUCCEEDED))
    claimed = await client.store.claim_events(limit=1, seconds=60)
    await client.store.settle_events(
        claimed, sent=[claimed.events[0].id], set_aside={}, again_in={}
    )
    refusal = MessageRefusedError(RefusalReason.INVALID_DATA, "No text.")
    await client.store.refuse(
        "orders", Delivery(body=b"x", position="orders/1"), refusal, keep_content=False
    )
    ages = {
        "succeeded_days": None,
        "failed_days": None,
        "history_days": None,
        "key_days": None,
        "event_days": 0,
        "refused_days": 0,
    }
    preview = (
        await Browser(client, Rules(everything)).post("/api/clean-up/preview", ages)
    ).document
    assert (preview["events"], preview["refused"], preview["failed"]) == (1, 1, 0)
    assert await client.get(kept.id) is not None


async def test_cleanup_accepts_the_longest_age_that_retention_allows(client: Client) -> None:
    browser = Browser(client, Rules(everything))
    allowed = await browser.post("/api/clean-up/preview", {"failed_days": 36_501})
    refused = await browser.post("/api/clean-up/preview", {"failed_days": LONGEST_DAYS + 1})
    assert allowed.status == 200
    assert refused.status == 400


@pytest.mark.parametrize(
    ("path", "body", "query"),
    [
        ("/api/jobs", None, {"tenat": "acme"}),
        ("/api/jobs", None, {"tenant": ""}),
        ("/api/jobs", None, {"tenant": "acme", "all_tenants": "true"}),
        ("/api/jobs", None, {"tenant": ["acme", "other"]}),
        ("/api/jobs", None, {"before": "9" * 5000}),
        ("/api/jobs", None, {"limit": "501"}),
        ("/api/jobs", None, {"state": "lost"}),
        ("/api/jobs", None, {"kind": "a\0b"}),
        ("/api/activity", None, {"stop_at": "0"}),
        ("/api/job", None, {}),
        ("/api/job/retry", {}, {"id": "a"}),
        ("/api/jobs/retry", {"jobs": []}, {}),
        ("/api/jobs/retry", {"jobs": [{"id": "a", "tenant": None, "generation": "1"}]}, {}),
        ("/api/jobs/retry", {"jobs": [{"id": "a", "tenat": "acme", "generation": 1}]}, {}),
        ("/api/jobs/cancel", {"jobs": [{"id": "a", "generation": 1}] * 101}, {}),
        ("/api/job/resolve", {"generation": 1, "outcome": ["repeat"]}, {"id": "a"}),
        ("/api/job/cancel", ["a"], {"id": "a"}),
        ("/api/clean-up", {"failed_days": 1e300}, {}),
        ("/api/clean-up", {"failed_days": True}, {}),
        ("/api/clean-up", {"faild_days": 1}, {}),
    ],
)
async def test_wrong_fields_are_named_and_change_nothing(
    client: Client, path: str, body: object, query: dict[str, Any]
) -> None:
    guard = Rules(everything)
    method = "GET" if body is None else "POST"
    answer = await Browser(client, guard).send(method, path, body, **query)
    assert answer.status == 400
    assert answer.document["error"]


@pytest.mark.parametrize(
    ("method", "content", "status"),
    [
        ("PUT", b"{}", 405),
        ("POST", b'{"reason": "cut o', 400),
        ("POST", b"[" * 60_000, 400),
        ("POST", b'["reason"]', 400),
        ("POST", b'{"reason": "' + b"a" * 70_000 + b'"}', 413),
    ],
)
async def test_request_that_cannot_be_read_is_refused_and_changes_nothing(
    client: Client, method: str, content: bytes, status: int
) -> None:
    job_id = (await client.enqueue(reply, Message("a"))).job_id
    browser = Browser(client, Rules(everything))
    answer = await browser.send(method, "/api/job/cancel", content, id=job_id)
    assert (answer.status, bool(answer.document["error"])) == (status, True)
    job = await client.get(job_id)
    assert job is not None
    assert job.state is JobState.WAITING


async def test_database_that_is_away_is_logged_and_explained(
    client: Client, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    async def away(*_: object, **__: object) -> None:
        raise StoreBusyError("connection to 10.0.0.7 refused")

    monkeypatch.setattr(client.store, "jobs", away)
    answer = await Browser(client, Rules(everything)).get("/api/jobs")
    assert answer.status == 503
    assert "10.0.0.7" not in answer.text
    (record,) = caplog.records
    assert record.exc_info


async def test_page_says_which_command_makes_the_missing_tables(database: Database) -> None:
    async with Client.connect(database.url) as client:
        answer = await Browser(client, Rules(everything)).get("/api/jobs")
    assert (answer.status, "fairlane migrate" in answer.document["error"]) == (503, True)
