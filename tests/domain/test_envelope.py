"""Reading messages that anybody may have sent."""

import json
from typing import Any

import pytest

from fairlane import Envelope
from fairlane.errors import InvalidJobError

GIVEN: dict[str, Any] = {"fairlane": 1, "source": "shop", "id": "7", "event": "order.paid"}


def test_envelope_arrives_as_it_was_sent() -> None:
    sent = Envelope(
        source="shop",
        id="7",
        event="order.paid",
        schema=2,
        tenant="Zürich",
        ordering_key="order-7",
        correlation_id="trace-1",
        data={"total": 12.5, "lines": [{"text": "größe"}]},
    )
    assert Envelope.from_json(sent.to_json()) == sent


def test_field_of_a_later_sender_does_not_stop_an_older_reader() -> None:
    assert Envelope.from_json(json.dumps(GIVEN | {"region": "eu"}).encode()).id == "7"


@pytest.mark.parametrize(
    "body",
    [
        b"",
        b"\xff\xfe",
        b"[" * 100_000,
        b"[]",
        b'{"source":"shop"}',
        *(
            json.dumps(GIVEN | wrong).encode()
            for wrong in (
                {"fairlane": 2},
                {"fairlane": True},
                {"fairlane": 1.0},
                {"source": None},
                {"id": "x" * 500},
                {"schema": True},
                {"schema": 0},
                {"tenant": ""},
                {"tenant": 7},
                {"ordering_key": ["a"]},
                {"data": None},
            )
        ),
    ],
)
def test_broken_message_is_refused_and_never_stops_the_bridge(body: bytes) -> None:
    with pytest.raises(InvalidJobError):
        Envelope.from_json(body)


def test_sources_cannot_take_each_others_ids() -> None:
    """Otherwise the event of one source would hide that of another."""
    with pytest.raises(InvalidJobError):
        Envelope.from_json(json.dumps(GIVEN | {"source": "shop/eu"}).encode())
