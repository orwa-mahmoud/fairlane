"""An observer that sends worker events to OpenTelemetry."""

from typing import TYPE_CHECKING

from fairlane.bootstrap.telemetry import open_opentelemetry
from fairlane.domain.events import WorkerEvent

if TYPE_CHECKING:
    from opentelemetry.metrics import MeterProvider
    from opentelemetry.trace import TracerProvider


class OpenTelemetry:
    """Pass an instance to a worker's ``observers``. Needs ``fairlane[opentelemetry]``.

    Spans and metrics go to the tracer and meter of this process. Set those up with the
    OpenTelemetry SDK of your application, which also chooses the exporter, the endpoint and
    the sampling. ``tracer_provider`` and ``meter_provider`` name others when the process has
    more than one.

    A ``correlation_id`` that is a W3C ``traceparent`` joins that trace. Any other value is an
    attribute of the span. Tenant and owner stay off the span unless ``include_tenant`` or
    ``include_owner`` is true, because they can be private. Payloads, results and error texts
    are never recorded.
    """

    def __init__(
        self,
        *,
        include_tenant: bool = False,
        include_owner: bool = False,
        tracer_provider: "TracerProvider | None" = None,
        meter_provider: "MeterProvider | None" = None,
    ) -> None:
        self._observer = open_opentelemetry(
            include_tenant=include_tenant,
            include_owner=include_owner,
            tracer_provider=tracer_provider,
            meter_provider=meter_provider,
        )

    def __call__(self, event: WorkerEvent) -> None:
        self._observer(event)
