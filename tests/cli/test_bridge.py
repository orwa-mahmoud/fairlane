"""Operating a bridge with the installed command."""

import asyncio

import pytest

from fairlane import ALL, Client, JobRegistry, JobState, Publish
from fairlane.domain.jobs.ports import Settlement
from support.claims import claim_one, settle_one
from support.jobs import Message
from support.operator import Operator
from support.processes import STOP_SIGNAL
from support.workers import DEADLINE_SECONDS, until

BRIDGE = "support.operated_bridge:bridge"


async def test_bridge_runs_until_a_signal_and_a_refused_message_is_handled(
    operator: Operator, client: Client
) -> None:
    process = await operator.start("bridge", BRIDGE)

    async def both_arrived() -> bool:
        return bool(await client.refused_messages(tenant=ALL) and await client.jobs(tenant=ALL))

    await until(both_arrived)
    process.send_signal(STOP_SIGNAL)
    async with asyncio.timeout(DEADLINE_SECONDS):
        _, err = await process.communicate()
    assert process.returncode == 0, err.decode()

    # The shop may not speak for this tenant, so the message is not listed as one of the tenant.
    (listed,) = (await operator.ok("messages", "list"))["messages"]
    assert (listed["intake"], listed["reason"]) == ("orders", "tenant_not_allowed")
    assert "private" not in str(listed)
    with_content = await operator.ok("messages", "list", "--content")
    assert "private" in str(with_content)

    wrong_tenant = await operator.run("messages", "try-again", listed["id"], "--tenant", "acme")
    assert (wrong_tenant.code, listed["id"] in wrong_tenant.err) == (3, True)
    await operator.ok("messages", "try-again", listed["id"])
    (asked,) = await client.refused_messages(tenant=None)
    assert asked.try_again
    await operator.ok("messages", "delete", listed["id"])
    assert not await client.refused_messages(tenant=ALL)


async def test_event_that_was_set_aside_is_found_and_sent_again(
    operator: Operator, client: Client
) -> None:
    told = JobRegistry().describe("reply", Message, publish=Publish.OUTCOME)
    submitted = await client.enqueue(told, Message("a"), tenant="acme")
    job = await claim_one(client.store, submitted.job_id)
    assert job is not None
    await settle_one(client.store, job, Settlement(state=JobState.SUCCEEDED))
    claimed = await client.store.claim_events(limit=1, seconds=60)
    refused = {claimed.events[0].id: "No queue takes it."}
    await client.store.settle_events(claimed, sent=(), set_aside=refused, again_in={})

    (event,) = (await operator.ok("events", "list", "--tenant", "acme"))["events"]
    assert (event["job_id"], event["state"], event["detail"]) == (
        submitted.job_id,
        "set_aside",
        "No queue takes it.",
    )
    await operator.ok("events", "send-again", event["id"], "--tenant", "acme")
    waiting = await operator.ok("events", "list", "--tenant", "acme", "--state", "waiting")
    assert [each["id"] for each in waiting["events"]] == [event["id"]]


@pytest.mark.parametrize("name", ["support.operated_bridge:missing", "support.jobs:registry"])
async def test_name_that_is_no_bridge_is_refused(operator: Operator, name: str) -> None:
    result = await operator.run("bridge", name)
    assert result.code == 2
    assert name in result.err
