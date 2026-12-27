"""A bridge that the installed command runs, with one message for each of its outcomes."""

from fairlane import Bridge, Envelope, Intake, Route
from fairlane.brokers import MemoryBroker, MemoryQueue
from support.jobs import reply

_broker = MemoryBroker()
for _tenant in ("acme", "globex"):
    _order = Envelope(
        source="shop", id=_tenant, event="order.paid", tenant=_tenant, data={"text": "private"}
    )
    _broker.put("orders", _order.to_json())

bridge = Bridge(
    intakes=[
        Intake(
            name="orders",
            queue=MemoryQueue(broker=_broker, name="orders"),
            routes=[Route(source="shop", event="order.paid", job=reply, tenants=["acme"])],
        )
    ]
)
