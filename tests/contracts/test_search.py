"""Finding jobs by their error, and counting what ended, on every database."""

import pytest

from fairlane import ALL, Client, Job, JobState
from fairlane.domain.jobs.ports import Settlement
from fairlane.errors import InvalidJobError
from support.claims import claim_one, settle_one
from support.jobs import Message, reply


async def ended(
    client: Client, error: str | None, *, code: str | None = None, tenant: str = "acme"
) -> Job:
    """Submit a job and let its only attempt end."""
    submitted = await client.enqueue(reply, Message("hi"), tenant=tenant)
    job = await claim_one(client.store, submitted.job_id, owner="worker-1", lease_seconds=30)
    assert job is not None
    state = JobState.SUCCEEDED if error is None else JobState.FAILED
    await settle_one(client.store, job, Settlement(state=state, error=error, error_code=code))
    return job


async def test_jobs_are_found_by_the_beginning_of_their_error(client: Client) -> None:
    declined = await ended(client, "CardError: 100% declined_[a]")
    await ended(client, "CardError: 1000 declined_[a]")
    await ended(client, None)

    async def found(error: str) -> list[str]:
        return [job.id for job in await client.jobs(tenant=ALL, error=error)]

    assert len(await found("CardError")) == 2
    assert await found("CardError: 100%") == [declined.id]
    assert await found("declined") == []
    assert await found("carderror") == []


async def test_jobs_are_found_by_exactly_their_error_code(client: Client) -> None:
    expired = await ended(client, "JobFailedError: too old", code="CARD_EXPIRED")
    card = await ended(client, "JobFailedError: no card", code="CARD")
    await ended(client, "CARD")

    async def found(code: str) -> list[str]:
        listed = [job.id for job in await client.jobs(tenant=ALL, error_code=code)]
        page = await client.page(tenant=ALL, error_code=code)
        assert ([job.id for job in page.jobs], page.total) == (listed, len(listed))
        return listed

    assert await found("CARD") == [card.id]
    assert await found("CARD_EXPIRED") == [expired.id]
    assert await found("card") == []
    assert await found("CARD%") == []


async def test_search_can_be_limited_to_a_part_of_the_queue(client: Client) -> None:
    first, second, third = [await ended(client, "ValueError") for _ in range(3)]

    async def between(after: int, before: int | None) -> list[str]:
        listed = await client.jobs(tenant=ALL, kind="reply", after=after, before=before)
        return [job.id for job in listed]

    assert await between(first.sequence, None) == [third.id, second.id]
    assert await between(first.sequence, third.sequence) == [second.id]


async def test_activity_counts_what_ended_in_the_last_hour(client: Client) -> None:
    for error in (None, None, "ValueError"):
        await ended(client, error)
    await ended(client, None, tenant="globex")
    await client.enqueue(reply, Message("hi"), tenant="acme")

    async def total(tenant: str, stop_at: int = 100) -> tuple[int, int]:
        periods = await client.activity(tenant=tenant, stop_at=stop_at)
        assert len(periods) == 30
        return sum(p.succeeded for p in periods), sum(p.failed for p in periods)

    assert await total("acme") == (2, 1)
    assert await total("globex") == (1, 0)
    with pytest.raises(InvalidJobError):
        await client.activity(stop_at=0)
