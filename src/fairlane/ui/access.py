"""Asks the application who may do what."""

from collections.abc import Awaitable, Callable, Iterable
from dataclasses import dataclass, field
from enum import StrEnum
from http import HTTPStatus
from inspect import isawaitable
from typing import Final, Self

from fairlane.domain.jobs.entities import ALL, All, JobSubmission, validate_name
from fairlane.errors import ConfigurationError, InvalidJobError
from fairlane.ui.web import Request, RequestError


class Action(StrEnum):
    """What a user wants to do. A guard compares it with what the user may do."""

    VIEW = "view"
    """See jobs with their errors, progress and history, schedules, workers and counts."""
    VIEW_DATA = "view_data"
    """See what a job was given, what it returned and the kept messages of its errors.

    The text of a ``JobFailedError`` and of the progress is for everybody who may ``view``.
    """
    RETRY = "retry"
    """Give a failed job new attempts."""
    RUN_NOW = "run_now"
    """Run a job now whose time has not come."""
    CANCEL = "cancel"
    """Cancel a job, or ask a running one to stop."""
    RESOLVE = "resolve"
    """Say what really happened to an uncertain job."""
    PAUSE_SCHEDULE = "pause_schedule"
    """Pause a schedule or resume it."""
    CHANGE_SCHEDULE = "change_schedule"
    """Give a schedule other times, or go back to the application's."""
    ADD_SCHEDULE = "add_schedule"
    """Run the job of an existing schedule at more times."""
    RUN_SCHEDULE = "run_schedule"
    """Run a schedule's job once, now."""
    DELETE_SCHEDULE = "delete_schedule"
    """End a schedule."""
    CLEAN_UP = "clean_up"
    """Count the finished work that is old enough to delete, and delete it."""


type Guard = Callable[[Request, Action, str | All | None, str | All | None], Awaitable[str | None]]
"""An async function of the application: ``guard(request, action, tenant, owner)``.

It returns the user's name to allow the action, or None to refuse it. ``tenant`` and ``owner`` say
whose work the request is about. None means that the job or schedule has none, and ``ALL`` that the
request asks for every one, so a user who may see only some must be refused.
"""


@dataclass(frozen=True, slots=True)
class Whose:
    """The tenant and the owner of the work that a request is about."""

    tenant: str | All | None
    owner: str | All | None

    @classmethod
    def stored(cls, submission: JobSubmission) -> Self:
        """Take them from a stored job or schedule, never from the request."""
        return cls(submission.tenant, submission.owner)

    def includes(self, tenant: str | None, owner: str | None) -> bool:
        """Tell whether the work of this tenant and owner is part of it."""
        return self.tenant in (ALL, tenant) and self.owner in (ALL, owner)


EVERYONE: Final = Whose(ALL, ALL)


def actions_named(names: Iterable[str]) -> frozenset[Action]:
    """Read the names of actions, so that a wrong one is reported at the start."""
    named = list(names)
    for name in named:
        if name not in tuple(Action):
            raise ConfigurationError(
                f"There is no action {name!r}. Choose from: {', '.join(Action)}."
            )
    return frozenset(map(Action, named))


@dataclass(frozen=True, slots=True)
class Access:
    """What the user behind one request may do."""

    guard: Guard
    request: Request
    disabled: frozenset[Action] = frozenset()
    """What nobody may do. The guard is not asked."""
    answers: dict[tuple[Action, Whose], str | None] = field(default_factory=dict)
    """What the guard has said. A request about many jobs asks once for each tenant and owner."""

    async def user(self, action: Action, whose: Whose) -> str | None:
        """Return the user's name when the guard allows the action, and None when it refuses."""
        if action in self.disabled:
            return None
        if (action, whose) not in self.answers:
            self.answers[action, whose] = await self._ask(action, whose)
        return self.answers[action, whose]

    async def _ask(self, action: Action, whose: Whose) -> str | None:
        asked = self.guard(self.request, action, whose.tenant, whose.owner)
        if not isawaitable(asked):
            raise ConfigurationError("The guard must be an async function.")
        name = await asked
        if name is None:
            return None
        try:
            validate_name("The user's name", name)
        except InvalidJobError as exc:
            raise ConfigurationError(
                f"The guard must return the user's name or None. {exc}"
            ) from exc
        return name

    async def require(self, action: Action, whose: Whose, *, refusal: str | None = None) -> str:
        """Return the user's name, or refuse the request."""
        name = await self.user(action, whose)
        if name is None:
            what = "see" if action in (Action.VIEW, Action.VIEW_DATA) else "do"
            message = refusal or f"You are not allowed to {what} this."
            raise RequestError(HTTPStatus.FORBIDDEN, message)
        return name

    async def allowed(self, actions: Iterable[Action], whose: Whose) -> list[Action]:
        """Return the actions the user may take, so that a page can offer only those."""
        return [action for action in actions if await self.user(action, whose) is not None]
