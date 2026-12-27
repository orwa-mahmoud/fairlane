"""Small OpenTelemetry providers that record what Fairlane emits."""

from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any, override

from opentelemetry.context import Context
from opentelemetry.metrics import (
    CallbackOptions,
    Counter,
    Histogram,
    Meter,
    MeterProvider,
    ObservableCounter,
    ObservableGauge,
    ObservableUpDownCounter,
    Observation,
    UpDownCounter,
)
from opentelemetry.trace import (
    Link,
    Span,
    SpanContext,
    SpanKind,
    Status,
    StatusCode,
    Tracer,
    TracerProvider,
    get_current_span,
)
from opentelemetry.util._decorator import _agnosticcontextmanager
from opentelemetry.util.types import Attributes


@dataclass
class RecordedSpan:
    name: str
    kind: SpanKind
    attributes: dict[str, Any]
    start_time: int | None
    end_time: int | None = None
    parent_trace_id: int | None = None
    parent_span_id: int | None = None
    links: tuple[Link, ...] = ()
    status: StatusCode = StatusCode.UNSET
    trace_id: int = 0
    span_id: int = 0


class FakeSpan(Span):
    def __init__(self, recorded: RecordedSpan, context: SpanContext) -> None:
        self.recorded = recorded
        self._context = context

    def end(self, end_time: int | None = None) -> None:
        self.recorded.end_time = end_time

    def get_span_context(self) -> SpanContext:
        return self._context

    def set_attributes(self, attributes: Mapping[str, Any]) -> None:
        self.recorded.attributes.update(attributes)

    def set_attribute(self, key: str, value: Any) -> None:
        self.recorded.attributes[key] = value

    def add_event(
        self, name: str, attributes: Attributes = None, timestamp: int | None = None
    ) -> None:
        return None

    def update_name(self, name: str) -> None:
        self.recorded.name = name

    def is_recording(self) -> bool:
        return True

    def set_status(self, status: Status | StatusCode, description: str | None = None) -> None:
        self.recorded.status = status.status_code if isinstance(status, Status) else status

    def record_exception(
        self,
        exception: BaseException,
        attributes: Attributes = None,
        timestamp: int | None = None,
        escaped: bool = False,
    ) -> None:
        return None


class FakeTracer(Tracer):
    def __init__(self, spans: list[RecordedSpan], next_id: Callable[[], int]) -> None:
        self._spans = spans
        self._next_id = next_id

    @override
    def start_span(
        self,
        name: str,
        context: Context | None = None,
        kind: SpanKind = SpanKind.INTERNAL,
        attributes: Attributes = None,
        links: Sequence[Link] | None = None,
        start_time: int | None = None,
        record_exception: bool = True,
        set_status_on_exception: bool = True,
        *,
        _type: str | None = None,
        **_kwargs: object,
    ) -> Span:
        parent = get_current_span(context).get_span_context()
        span_id = self._next_id()
        trace_id = parent.trace_id if parent.is_valid else self._next_id()
        recorded = RecordedSpan(
            name=name,
            kind=kind,
            attributes=dict(attributes or {}),
            start_time=start_time,
            parent_trace_id=parent.trace_id if parent.is_valid else None,
            parent_span_id=parent.span_id if parent.is_valid else None,
            links=tuple(links or ()),
            trace_id=trace_id,
            span_id=span_id,
        )
        self._spans.append(recorded)
        return FakeSpan(
            recorded,
            SpanContext(trace_id=trace_id, span_id=span_id, is_remote=False),
        )

    @override
    @_agnosticcontextmanager
    def start_as_current_span(
        self,
        name: str,
        context: Context | None = None,
        kind: SpanKind = SpanKind.INTERNAL,
        attributes: Attributes = None,
        links: Sequence[Link] | None = None,
        start_time: int | None = None,
        record_exception: bool = True,
        set_status_on_exception: bool = True,
        end_on_exit: bool = True,
        *,
        _type: str | None = None,
        **_kwargs: object,
    ) -> Iterator[Span]:
        span = self.start_span(
            name,
            context,
            kind,
            attributes,
            links,
            start_time,
            record_exception,
            set_status_on_exception,
        )
        try:
            yield span
        finally:
            if end_on_exit:
                span.end()


class FakeTracerProvider(TracerProvider):
    def __init__(self) -> None:
        self.spans: list[RecordedSpan] = []
        self._next = 1

    def get_tracer(
        self,
        instrumenting_module_name: str,
        instrumenting_library_version: str | None = None,
        schema_url: str | None = None,
        attributes: Attributes = None,
        **_kwargs: object,
    ) -> Tracer:
        return FakeTracer(self.spans, self._take)

    def _take(self) -> int:
        current = self._next
        self._next += 1
        return current


@dataclass
class RecordedMeasure:
    name: str
    amount: float
    attributes: dict[str, Any] = field(default_factory=dict)


class FakeCounter(Counter):
    def __init__(self, name: str, recorded: list[RecordedMeasure]) -> None:
        self._name = name
        self._recorded = recorded

    def add(
        self, amount: float, attributes: Attributes = None, context: Context | None = None
    ) -> None:
        self._recorded.append(RecordedMeasure(self._name, amount, dict(attributes or {})))


class FakeHistogram(Histogram):
    def __init__(self, name: str, recorded: list[RecordedMeasure]) -> None:
        self._name = name
        self._recorded = recorded

    def record(
        self, amount: float, attributes: Attributes = None, context: Context | None = None
    ) -> None:
        self._recorded.append(RecordedMeasure(self._name, amount, dict(attributes or {})))


class FakeUpDownCounter(UpDownCounter):
    def __init__(self, name: str) -> None:
        self._name = name

    def add(
        self, amount: float, attributes: Attributes = None, context: Context | None = None
    ) -> None:
        return None


class FakeObservable(ObservableCounter, ObservableGauge, ObservableUpDownCounter):
    def __init__(
        self,
        name: str,
        callbacks: Sequence[Callable[[CallbackOptions], Iterable[Observation]]] | None,
        collected: dict[str, list[Observation]],
    ) -> None:
        self._name = name
        self._callbacks = tuple(callbacks or ())
        self._collected = collected

    def collect(self) -> None:
        found: list[Observation] = []
        options = CallbackOptions()
        for callback in self._callbacks:
            found.extend(callback(options))
        self._collected[self._name] = found


class FakeMeter(Meter):
    def __init__(self) -> None:
        super().__init__("fairlane")
        self.measures: list[RecordedMeasure] = []
        self.observables: list[FakeObservable] = []
        self.collected: dict[str, list[Observation]] = {}

    def create_counter(
        self, name: str, unit: str = "", description: str = "", **kwargs: Any
    ) -> Counter:
        return FakeCounter(name, self.measures)

    def create_up_down_counter(
        self, name: str, unit: str = "", description: str = "", **kwargs: Any
    ) -> UpDownCounter:
        return FakeUpDownCounter(name)

    def create_histogram(
        self, name: str, unit: str = "", description: str = "", **kwargs: Any
    ) -> Histogram:
        return FakeHistogram(name, self.measures)

    def create_observable_counter(
        self,
        name: str,
        callbacks: Sequence[Any] | None = None,
        unit: str = "",
        description: str = "",
        **kwargs: Any,
    ) -> ObservableCounter:
        instrument = FakeObservable(name, callbacks, self.collected)
        self.observables.append(instrument)
        return instrument

    def create_observable_gauge(
        self,
        name: str,
        callbacks: Sequence[Any] | None = None,
        unit: str = "",
        description: str = "",
        **kwargs: Any,
    ) -> ObservableGauge:
        instrument = FakeObservable(name, callbacks, self.collected)
        self.observables.append(instrument)
        return instrument

    def create_observable_up_down_counter(
        self,
        name: str,
        callbacks: Sequence[Any] | None = None,
        unit: str = "",
        description: str = "",
        **kwargs: Any,
    ) -> ObservableUpDownCounter:
        instrument = FakeObservable(name, callbacks, self.collected)
        self.observables.append(instrument)
        return instrument

    def collect(self) -> dict[str, list[Observation]]:
        for instrument in self.observables:
            instrument.collect()
        return self.collected


class FakeMeterProvider(MeterProvider):
    def __init__(self) -> None:
        self.meter = FakeMeter()

    def get_meter(
        self,
        name: str,
        version: str | None = None,
        schema_url: str | None = None,
        attributes: Attributes = None,
        **_kwargs: object,
    ) -> Meter:
        return self.meter
