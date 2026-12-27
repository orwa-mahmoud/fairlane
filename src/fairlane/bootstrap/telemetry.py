"""Opens the optional OpenTelemetry observer."""

from typing import TYPE_CHECKING

from fairlane.bootstrap.backends import OPENTELEMETRY_DRIVER

if TYPE_CHECKING:
    from opentelemetry.metrics import MeterProvider
    from opentelemetry.trace import TracerProvider

    from fairlane.domain.events import Observer


def open_opentelemetry(
    *,
    include_tenant: bool = False,
    include_owner: bool = False,
    tracer_provider: "TracerProvider | None" = None,
    meter_provider: "MeterProvider | None" = None,
) -> "Observer":
    """Build the OpenTelemetry observer, or name the extra it needs."""
    OPENTELEMETRY_DRIVER.load()
    from fairlane.infrastructure.telemetry.opentelemetry import OpenTelemetry

    return OpenTelemetry(
        include_tenant=include_tenant,
        include_owner=include_owner,
        tracer_provider=tracer_provider,
        meter_provider=meter_provider,
    )
