"""Commands about brokers: run a bridge, and handle its events and refused messages."""

import asyncio
import sys
from argparse import Namespace

from fairlane.cli import output
from fairlane.cli.commands import (
    Answer,
    columns_for,
    left_out,
    load_named,
    on_stop_signal,
    scope_of,
)
from fairlane.domain.bridges.events import EventState
from fairlane.sdk.bridge import Bridge
from fairlane.sdk.client import Client
from fairlane.sdk.documents import event_document, message_document

EVENT_COLUMNS = ("id", "name", "job_id", "state", "tries", "created_at", "detail")
MESSAGE_COLUMNS = ("id", "intake", "reason", "position", "refused_at", "try_again")


async def carry(client: Client, arguments: Namespace) -> Answer:
    """Run a bridge until the process is told to stop."""
    bridge = load_named(arguments.bridge, Bridge)
    running = asyncio.create_task(bridge.run(client))
    asked = False

    def stop() -> None:
        """Finish what is in hand on the first signal and stop at once on the second."""
        nonlocal asked
        if asked:
            running.cancel()
        asked = True
        bridge.stop()

    on_stop_signal(stop)
    names = ", ".join(intake.name for intake in bridge.intakes) or "none"
    sends = "sends events" if bridge.publish_to is not None else "sends no events"
    print(f"The bridge is running: intakes {names}, {sends}.", file=sys.stderr, flush=True)
    await asyncio.wait([running])
    if not running.cancelled():
        running.result()
    return Answer({"stopped": True}, "The bridge stopped.")


async def list_events(client: Client, arguments: Namespace) -> Answer:
    events = await client.events(
        tenant=scope_of(arguments),
        state=None if arguments.state is None else EventState(arguments.state),
        before=arguments.before,
        limit=arguments.limit,
    )
    documents = [event_document(event) for event in events]
    more = events[-1].sequence if len(events) == arguments.limit else None
    text = output.table(documents, columns_for(arguments, EVENT_COLUMNS))
    return Answer({"events": documents, "next_before": more}, text + _rest(arguments, events, more))


async def send_again(client: Client, arguments: Namespace) -> Answer:
    await client.send_again(arguments.event, tenant=arguments.tenant)
    return Answer({"event": arguments.event}, f"Event {arguments.event} waits to be sent again.")


async def list_messages(client: Client, arguments: Namespace) -> Answer:
    messages = await client.refused_messages(
        tenant=scope_of(arguments),
        intake=arguments.intake,
        before=arguments.before,
        limit=arguments.limit,
    )
    documents = [message_document(each, content=arguments.content) for each in messages]
    more = messages[-1].sequence if len(messages) == arguments.limit else None
    if arguments.content and documents:
        text = "\n\n".join(output.details(document) for document in documents)
    else:
        text = output.table(documents, columns_for(arguments, MESSAGE_COLUMNS))
    return Answer(
        {"messages": documents, "next_before": more}, text + _rest(arguments, messages, more)
    )


async def try_again(client: Client, arguments: Namespace) -> Answer:
    await client.try_message_again(arguments.message, tenant=arguments.tenant)
    text = "The running bridge looks at it again. It leaves the list when it has become a job."
    return Answer({"message": arguments.message}, text)


async def forget(client: Client, arguments: Namespace) -> Answer:
    await client.forget_message(arguments.message, tenant=arguments.tenant)
    return Answer({"deleted": arguments.message}, f"Deleted message {arguments.message}.")


def _rest(arguments: Namespace, found: object, more: int | None) -> str:
    """Say how to go on after a page, or whose rows an empty answer did not look at."""
    if more is not None:
        return f"\n\nMore: --before {more}"
    return "" if found else left_out(arguments)
