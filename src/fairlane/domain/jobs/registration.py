"""The explicit list of jobs a process knows how to submit and run."""

import inspect
from collections.abc import Awaitable, Callable, Collection, Coroutine
from dataclasses import dataclass, field, is_dataclass
from typing import Any, Concatenate, cast, overload

from fairlane._numbers import is_positive
from fairlane.domain.jobs.codec import Codec, type_hints
from fairlane.domain.jobs.context import ComputeContext, JobContext
from fairlane.domain.jobs.entities import (
    DEFAULT_MAX_ATTEMPTS,
    JobSubmission,
    Lane,
    Profile,
    Publish,
    chosen,
)
from fairlane.domain.jobs.operations import Access, Operation
from fairlane.domain.jobs.policies import RetryPolicy
from fairlane.domain.scheduling.capacity import Capacity
from fairlane.domain.scheduling.resources import Resources
from fairlane.errors import ConfigurationError, InvalidJobError, UnknownJobError

type AsyncHandler[PayloadT, ResultT] = Callable[[JobContext, PayloadT], Awaitable[ResultT]]
type ComputeHandler[PayloadT, ResultT] = Callable[[ComputeContext, PayloadT], ResultT]


DEFAULT_RETRY = RetryPolicy()


@dataclass(frozen=True, slots=True, kw_only=True)
class JobOptions:
    """How a kind of job runs unless a submission says otherwise."""

    kind: str
    """The name jobs are stored under. Keep it when you rename the function."""
    version: int
    """The version of the payload's shape. Register a new one beside the old one."""
    profile: Profile
    """Whether the handler is async or computes in a process of its own."""
    lane: str
    """The lane the job runs in, ``standard`` when nothing is said. Use ``interactive``, ``heavy``
    or a name of your own, such as ``replies``, that the worker's setting ``lanes`` lists."""
    priority: int
    """From -100 to 100, and 0 when nothing is said. A higher number goes first. Waiting raises it
    by one step every 5 seconds. ``enqueue`` can choose another for one job."""
    cpu_millicores: int | None
    """The CPU one job needs, in thousandths of a core: 500 is half a core. A worker with CPU and
    memory requires it on every job, and one that counts jobs does not look at it."""
    memory_mib: int | None
    """The memory one job needs, in MiB. State it together with ``cpu_millicores``."""
    max_attempts: int
    """How often the job may be tried before it counts as failed."""
    retry: RetryPolicy
    """How long to wait between attempts."""
    timeout_seconds: float | None
    """The longest a handler may take in one attempt. None sets no limit.

    The start of a child process is not part of it."""
    publish: Publish | None
    """What a ``Bridge`` tells a broker when the job has ended. None tells nothing."""

    @property
    def demand(self) -> Resources:
        """What one job takes of a worker. CPU and memory are zero when they are not stated."""
        return Resources(
            cpu_millicores=self.cpu_millicores or 0,
            memory_mib=self.memory_mib or 0,
            processes=1 if self.profile is Profile.COMPUTE else 0,
        )

    @property
    def states_resources(self) -> bool:
        """Whether the job says how much CPU and memory it needs."""
        return self.cpu_millicores is not None and self.memory_mib is not None


@dataclass(frozen=True, slots=True, kw_only=True)
class JobKind[PayloadT]:
    """What a process needs to submit a job: its options and its payload type."""

    options: JobOptions
    payloads: Codec[PayloadT] = field(repr=False)


@dataclass(frozen=True, slots=True, kw_only=True)
class JobDefinition[PayloadT, ResultT](JobKind[PayloadT]):
    """A kind of job with its handler and its result type."""

    handler: AsyncHandler[PayloadT, ResultT] | ComputeHandler[PayloadT, ResultT]
    results: Codec[ResultT] = field(repr=False)

    @property
    def compute_handler(self) -> ComputeHandler[PayloadT, ResultT]:
        return cast("ComputeHandler[PayloadT, ResultT]", self.handler)


class JobRegistry:
    """Maps a kind and payload version to one handler.

    Register each payload version a deployment can still meet. A new version is a new handler, so
    queued jobs keep running through a rolling release.
    """

    def __init__(self) -> None:
        self._kinds: dict[tuple[str, int], JobKind[Any]] = {}
        self._operations: dict[str, Operation[..., Any]] = {}

    def job[PayloadT](
        self,
        kind: str,
        payload: type[PayloadT],
        *,
        version: int = 1,
        profile: Profile = Profile.IO,
        lane: str = Lane.STANDARD.value,
        priority: int = 0,
        cpu_millicores: int | None = None,
        memory_mib: int | None = None,
        max_attempts: int = DEFAULT_MAX_ATTEMPTS,
        retry: RetryPolicy = DEFAULT_RETRY,
        timeout_seconds: float | None = None,
        publish: Publish | None = None,
    ) -> "Registration[PayloadT]":
        """Register the decorated handler for ``kind`` and ``version``.

        An I/O handler is ``async def handler(context, payload)``. A compute handler is
        ``def handler(context, payload)`` and runs in a child process. Define compute jobs at
        the top level of an importable module, where the child can find them.
        """
        described = self.describe(
            kind,
            payload,
            version=version,
            profile=profile,
            lane=lane,
            priority=priority,
            cpu_millicores=cpu_millicores,
            memory_mib=memory_mib,
            max_attempts=max_attempts,
            retry=retry,
            timeout_seconds=timeout_seconds,
            publish=publish,
        )
        return self.handles(described)

    def describe[PayloadT](
        self,
        kind: str,
        payload: type[PayloadT],
        *,
        version: int = 1,
        profile: Profile = Profile.IO,
        lane: str = Lane.STANDARD.value,
        priority: int = 0,
        cpu_millicores: int | None = None,
        memory_mib: int | None = None,
        max_attempts: int = DEFAULT_MAX_ATTEMPTS,
        retry: RetryPolicy = DEFAULT_RETRY,
        timeout_seconds: float | None = None,
        publish: Publish | None = None,
    ) -> JobKind[PayloadT]:
        """Describe a kind of job without its handler.

        A process can submit the result without loading the code that runs it. The worker adds
        its handler with ``handles``, so what the job needs is written once. A worker that has no
        handler for a described kind leaves its jobs to others.
        """
        options = JobOptions(
            kind=kind,
            version=version,
            profile=profile,
            lane=lane,
            priority=priority,
            cpu_millicores=cpu_millicores,
            memory_mib=memory_mib,
            max_attempts=max_attempts,
            retry=retry,
            timeout_seconds=timeout_seconds,
            publish=publish,
        )
        _require_valid(options)
        if not is_dataclass(payload):
            raise ConfigurationError(f"The payload of job {kind!r} must be a dataclass.")
        if (kind, version) in self._kinds:
            raise _already_registered(options)
        described: JobKind[PayloadT] = JobKind(
            options=options, payloads=_codec("payload", options, payload)
        )
        self._kinds[kind, version] = described
        return described

    def handles[PayloadT](self, kind: JobKind[PayloadT]) -> "Registration[PayloadT]":
        """Register the decorated handler for a kind that ``describe`` returned.

        The kind may come from another registry. This one then knows it too.
        """
        return Registration(self, kind)

    def kind(self, name: str, version: int) -> JobKind[Any]:
        """Return a kind that this process can submit, with or without a handler."""
        found = self._kinds.get((name, version))
        if found is None:
            raise self._unknown(name, version)
        return found

    def resolve(self, kind: str, version: int) -> JobDefinition[Any, Any]:
        """Return the handler for a stored job, or say what this process knows."""
        found = self.kind(kind, version)
        if not isinstance(found, JobDefinition):
            raise self._unknown(kind, version)
        return found

    def _unknown(self, kind: str, version: int) -> UnknownJobError:
        return UnknownJobError(kind, version, tuple(sorted(v for k, v in self._kinds if k == kind)))

    def kinds_for(self, profiles: Collection[Profile]) -> tuple[tuple[str, int], ...]:
        """Return the kinds and payload versions whose handlers use one of ``profiles``."""
        return tuple(sorted((o.kind, o.version) for o in self.options if o.profile in profiles))

    @property
    def options(self) -> tuple[JobOptions, ...]:
        """The options of every job that has a handler."""
        return tuple(k.options for k in self._kinds.values() if isinstance(k, JobDefinition))

    @property
    def without_handler(self) -> tuple[JobOptions, ...]:
        """The options of every job that is only described."""
        return tuple(k.options for k in self._kinds.values() if not isinstance(k, JobDefinition))

    def runnable(self, capacity: Capacity, profiles: Collection[Profile]) -> tuple[JobOptions, ...]:
        """Return the jobs that a worker could run if it had nothing else to do."""
        return tuple(
            options
            for options in self.options
            if options.profile in profiles
            and options.lane in capacity.served
            and not capacity.never(options.lane, options.demand)
        )

    @property
    def demands(self) -> tuple[tuple[str, str, Resources], ...]:
        """The kind, lane and resources of every registered job, with or without a handler."""
        every = (kind.options for kind in self._kinds.values())
        return tuple((options.kind, options.lane, options.demand) for options in every)

    def reads(self, name: str) -> "OperationRegistration":
        """Register a function that reads through a connection it is lent."""
        return OperationRegistration(self, name, Access.READ)

    def writes(self, name: str) -> "OperationRegistration":
        """Register a function that writes in one short transaction of its own."""
        return OperationRegistration(self, name, Access.WRITE)

    def add_operation(self, operation: Operation[..., Any]) -> None:
        """Accept a database operation under a name that is still free."""
        if operation.name in self._operations:
            raise ConfigurationError(f"Operation {operation.name!r} is already registered.")
        self._operations[operation.name] = operation

    def operation(self, name: str) -> Operation[..., Any]:
        """Return the operation registered under ``name``."""
        if name not in self._operations:
            raise ConfigurationError(f"No operation is registered as {name!r}.")
        return self._operations[name]

    def add(self, definition: JobDefinition[Any, Any], *, to: JobKind[Any]) -> None:
        """Accept the handler of a kind that has none in this registry."""
        options = definition.options
        key = (options.kind, options.version)
        known = self._kinds.get(key)
        if known is not None and (known is not to or isinstance(known, JobDefinition)):
            raise _already_registered(options)
        self._kinds[key] = definition


class Registration[PayloadT]:
    """The decorator returned by ``JobRegistry.job`` and ``JobRegistry.handles``."""

    def __init__(self, registry: JobRegistry, kind: JobKind[PayloadT]) -> None:
        self._registry = registry
        self._kind = kind

    @overload
    def __call__[ResultT](
        self, handler: AsyncHandler[PayloadT, ResultT]
    ) -> JobDefinition[PayloadT, ResultT]: ...

    @overload
    def __call__[ResultT](
        self, handler: ComputeHandler[PayloadT, ResultT]
    ) -> JobDefinition[PayloadT, ResultT]: ...

    def __call__(self, handler: Callable[..., Any]) -> JobDefinition[PayloadT, Any]:
        options = self._kind.options
        if inspect.iscoroutinefunction(handler) != (options.profile is Profile.IO):
            raise ConfigurationError(
                f"Job {options.kind!r} needs an async handler for the io profile "
                "and a plain function for the compute profile."
            )
        hints = type_hints(handler)
        if "return" not in hints:
            raise ConfigurationError(
                f"The handler of job {options.kind!r} must declare its return type."
            )
        _require_two_parameters(handler, options)
        definition: JobDefinition[PayloadT, Any] = JobDefinition(
            options=options,
            handler=handler,
            payloads=self._kind.payloads,
            results=_codec("result", options, hints["return"]),
        )
        self._registry.add(definition, to=self._kind)
        return definition


class OperationRegistration:
    """The decorator returned by ``JobRegistry.reads`` and ``JobRegistry.writes``."""

    def __init__(self, registry: JobRegistry, name: str, access: Access) -> None:
        self._registry = registry
        self._name = name
        self._access = access

    @overload
    def __call__[**P, ResultT](
        self, function: Callable[Concatenate[Any, P], Coroutine[Any, Any, ResultT]]
    ) -> Operation[P, ResultT]: ...

    @overload
    def __call__[**P, ResultT](
        self, function: Callable[Concatenate[Any, P], ResultT]
    ) -> Operation[P, ResultT]: ...

    def __call__(self, function: Callable[..., Any]) -> Operation[..., Any]:
        operation: Operation[..., Any] = Operation(
            name=self._name, access=self._access, function=function
        )
        self._registry.add_operation(operation)
        return operation


def _codec[T](part: str, options: JobOptions, value_type: type[T] | None) -> Codec[T]:
    """Return the codec of a job's payload or result, and name both when there is none."""
    try:
        return Codec(value_type)
    except ConfigurationError as exc:
        raise ConfigurationError(f"The {part} of job {options.kind!r} does not fit: {exc}") from exc


def _require_two_parameters(handler: Callable[..., Any], options: JobOptions) -> None:
    """Refuse a handler that no worker could call, before any job depends on it."""
    if hasattr(handler, "__signature__"):  # It advertises one, and may take other parameters.
        return
    try:
        inspect.signature(handler, follow_wrapped=False).bind("context", "payload")
    except TypeError as exc:
        raise ConfigurationError(
            f"The handler of job {options.kind!r} must take (context, payload): {exc}."
        ) from exc


def _require_valid(options: JobOptions) -> None:
    """Refuse options that could not make a valid submission or that no worker could follow."""
    JobSubmission(
        tenant="registration",
        kind=options.kind,
        payload="",
        payload_version=options.version,
        priority=options.priority,
        lane=options.lane,
        max_attempts=options.max_attempts,
    )
    if options.publish is not None:
        chosen("publish", options.publish, Publish)
    stated = [a for a in (options.cpu_millicores, options.memory_mib) if a is not None]
    if len(stated) == 1 or any(type(amount) is not int or amount < 1 for amount in stated):
        raise ConfigurationError(
            f"Job {options.kind!r} must state cpu_millicores and memory_mib together, "
            "each as a whole number of at least 1."
        )
    if options.timeout_seconds is not None and not is_positive(options.timeout_seconds):
        raise ConfigurationError(f"Job {options.kind!r} needs a timeout greater than zero.")


def require_kind(job: object) -> None:
    """Refuse the name of a job, and a function whose decorator was forgotten."""
    if not isinstance(job, JobKind):
        name = getattr(job, "__name__", repr(job))
        raise InvalidJobError(
            f"{name} is not a registered job. Pass the function below @jobs.job(...), or what "
            "jobs.describe(...) returned."
        )


def _already_registered(options: JobOptions) -> ConfigurationError:
    return ConfigurationError(
        f"Job {options.kind!r} version {options.version} is already registered."
    )
