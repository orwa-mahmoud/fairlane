"""The explicit list of jobs a process knows how to submit and run."""

import inspect
from collections.abc import Awaitable, Callable, Collection, Coroutine
from dataclasses import dataclass, field, is_dataclass
from typing import Any, Concatenate, cast, get_type_hints, overload

from fairlane._numbers import is_positive
from fairlane.domain.jobs.codec import Codec
from fairlane.domain.jobs.context import ComputeContext, JobContext
from fairlane.domain.jobs.entities import DEFAULT_DEMAND, JobSubmission, Lane, Profile
from fairlane.domain.jobs.operations import Access, Operation
from fairlane.domain.jobs.policies import RetryPolicy
from fairlane.domain.scheduling.resources import Resources
from fairlane.errors import ConfigurationError, UnknownJobError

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
    lane: Lane
    """The service class the job runs in."""
    priority: int
    """From -100 to 100. ``enqueue`` can choose another for one job."""
    demand: Resources
    """The CPU, memory and slots one job holds. The default depends on the profile."""
    max_attempts: int
    """How often the job may be tried before it counts as failed."""
    retry: RetryPolicy
    """How long to wait between attempts."""
    timeout_seconds: float | None
    """The longest one attempt may take. None sets no limit."""


@dataclass(frozen=True, slots=True, kw_only=True)
class JobDefinition[PayloadT, ResultT]:
    """A registered job: its options, its handler and its payload and result types."""

    options: JobOptions
    handler: AsyncHandler[PayloadT, ResultT] | ComputeHandler[PayloadT, ResultT]
    payloads: Codec[PayloadT] = field(repr=False)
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
        self._definitions: dict[tuple[str, int], JobDefinition[Any, Any]] = {}
        self._operations: dict[str, Operation[..., Any]] = {}

    def job[PayloadT](
        self,
        kind: str,
        payload: type[PayloadT],
        *,
        version: int = 1,
        profile: Profile = Profile.IO,
        lane: Lane = Lane.STANDARD,
        priority: int = 0,
        demand: Resources | None = None,
        max_attempts: int = 3,
        retry: RetryPolicy = DEFAULT_RETRY,
        timeout_seconds: float | None = None,
    ) -> "Registration[PayloadT]":
        """Register the decorated handler for ``kind`` and ``version``.

        An I/O handler is ``async def handler(context, payload)``. A compute handler is
        ``def handler(context, payload)`` and runs in a child process. Define compute jobs at
        the top level of an importable module, where the child can find them.
        """
        options = JobOptions(
            kind=kind,
            version=version,
            profile=profile,
            lane=lane,
            priority=priority,
            demand=demand or DEFAULT_DEMAND[profile],
            max_attempts=max_attempts,
            retry=retry,
            timeout_seconds=timeout_seconds,
        )
        return Registration(self, payload, options)

    def resolve(self, kind: str, version: int) -> JobDefinition[Any, Any]:
        """Return the handler for a stored job, or say what this process can handle."""
        definition = self._definitions.get((kind, version))
        if definition is None:
            versions = sorted(v for k, v in self._definitions if k == kind)
            raise UnknownJobError(kind, version, tuple(versions))
        return definition

    def kinds_for(self, profiles: Collection[Profile]) -> tuple[tuple[str, int], ...]:
        """Return the kinds and payload versions whose handlers use one of ``profiles``."""
        return tuple(
            sorted(
                key
                for key, definition in self._definitions.items()
                if definition.options.profile in profiles
            )
        )

    @property
    def demands(self) -> tuple[tuple[str, Lane, Resources], ...]:
        """The kind, lane and resources of every registered job."""
        return tuple(
            (options.kind, options.lane, options.demand)
            for options in (definition.options for definition in self._definitions.values())
        )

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

    def add(self, definition: JobDefinition[Any, Any]) -> None:
        """Accept a definition once its options make a valid submission."""
        options = definition.options
        JobSubmission(
            tenant="registration",
            kind=options.kind,
            payload="",
            payload_version=options.version,
            priority=options.priority,
            demand=options.demand,
            max_attempts=options.max_attempts,
        )
        if (options.demand.processes == 1) != (options.profile is Profile.COMPUTE):
            raise ConfigurationError(
                f"Job {options.kind!r} must use one process slot if it is a compute job "
                "and none if it is an I/O job."
            )
        if options.timeout_seconds is not None and not is_positive(options.timeout_seconds):
            raise ConfigurationError(f"Job {options.kind!r} needs a timeout greater than zero.")
        key = (options.kind, options.version)
        if key in self._definitions:
            raise ConfigurationError(
                f"Job {options.kind!r} version {options.version} is already registered."
            )
        self._definitions[key] = definition


class Registration[PayloadT]:
    """The decorator returned by ``JobRegistry.job``."""

    def __init__(self, registry: JobRegistry, payload: type[PayloadT], options: JobOptions) -> None:
        self._registry = registry
        self._payload = payload
        self._options = options

    @overload
    def __call__[ResultT](
        self, handler: AsyncHandler[PayloadT, ResultT]
    ) -> JobDefinition[PayloadT, ResultT]: ...

    @overload
    def __call__[ResultT](
        self, handler: ComputeHandler[PayloadT, ResultT]
    ) -> JobDefinition[PayloadT, ResultT]: ...

    def __call__(self, handler: Callable[..., Any]) -> JobDefinition[PayloadT, Any]:
        options = self._options
        if inspect.iscoroutinefunction(handler) != (options.profile is Profile.IO):
            raise ConfigurationError(
                f"Job {options.kind!r} needs an async handler for the io profile "
                "and a plain function for the compute profile."
            )
        if not is_dataclass(self._payload):
            raise ConfigurationError(f"The payload of job {options.kind!r} must be a dataclass.")
        hints = get_type_hints(handler)
        if "return" not in hints:
            raise ConfigurationError(
                f"The handler of job {options.kind!r} must declare its return type."
            )
        definition: JobDefinition[PayloadT, Any] = JobDefinition(
            options=options,
            handler=handler,
            payloads=Codec(self._payload),
            results=Codec(hints["return"]),
        )
        self._registry.add(definition)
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
