"""Asks what each tenant gets."""

import logging
from collections.abc import Iterable, Mapping

from fairlane.domain.scheduling.capacity import Mode
from fairlane.domain.scheduling.tenants import TenantRule, TenantRules
from fairlane.errors import ConfigurationError

logger = logging.getLogger("fairlane.worker")


class RuleBook:
    """The rules of the tenants in view, asked for once in each look at the queue.

    A function of the application that fails for a tenant gives it None. Nothing of that tenant
    starts then, because its limit is not known, and the others go on.
    """

    def __init__(self, source: TenantRules, *, mode: Mode, worker: str) -> None:
        self._source = source
        self._mode = mode
        self._worker = worker
        self._known: dict[str | None, TenantRule | None] = {}
        self._known_before: dict[str | None, TenantRule | None] = {}
        """The answers of the look before, for a report in the middle of the next one."""
        self._failing: set[str | None] = set()
        self.fixed = source if isinstance(source, TenantRule) else None
        """The rule of every tenant, unless a function decides."""
        if self.fixed is not None:
            self.fixed.require(mode)

    @property
    def may_limit(self) -> bool:
        """Whether any tenant could have a limit."""
        return self.fixed is None or self.fixed.has_limits

    @property
    def failing(self) -> frozenset[str | None]:
        """The tenants whose rule could not be read when it was last asked for."""
        return frozenset(self._failing)

    @property
    def limits(self) -> Mapping[str | None, TenantRule | None]:
        """What the function last answered, for the tenants that it limits or fails for."""
        return {
            tenant: rule
            for tenant, rule in (self._known_before | self._known).items()
            if self.fixed is None and (rule is None or rule.has_limits)
        }

    def forget(self) -> None:
        """Ask again from now on, because the plan of a tenant may have changed."""
        self._known_before, self._known = self._known, {}

    def of(self, tenants: Iterable[str | None]) -> dict[str | None, TenantRule | None]:
        """Return the rule of each tenant. Called while no connection is held."""
        for tenant in tenants:
            if tenant not in self._known:
                self._known[tenant] = self._ask(tenant)
        return dict(self._known)

    def _ask(self, tenant: str | None) -> TenantRule | None:
        if isinstance(self._source, TenantRule):
            return self._source
        try:
            rule = _checked(self._source(tenant), self._mode)
        except Exception:
            if tenant not in self._failing:  # Once, because a worker asks many times a second.
                logger.exception(
                    "The tenant_rule function of worker %s failed for tenant %r. No job of this"
                    " tenant starts until it works again.",
                    self._worker,
                    tenant,
                )
            self._failing.add(tenant)
            return None
        if tenant in self._failing:
            logger.info(
                "The tenant_rule function of worker %s works again for tenant %r.",
                self._worker,
                tenant,
            )
            self._failing.discard(tenant)
        return rule


def _checked(rule: object, mode: Mode) -> TenantRule:
    if not isinstance(rule, TenantRule):
        raise ConfigurationError(
            f"The tenant_rule function must return a TenantRule, not {type(rule)}."
        )
    rule.require(mode)
    return rule
