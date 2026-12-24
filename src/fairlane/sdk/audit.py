"""The log of what operators did."""

import asyncio
import logging
import time
from dataclasses import dataclass
from typing import Final

from fairlane.domain.jobs.entities import All, HistoryEntry, Job
from fairlane.domain.jobs.ports import JobStore, OperatorAction
from fairlane.errors import StoreBusyError

audit_logger = logging.getLogger("fairlane.audit")
"""Receives one record for every operator action, besides the job's own history."""
logger = logging.getLogger("fairlane.client")

LONGEST_TRANSACTION_SECONDS: Final = 300.0
"""How long an action in a caller's transaction is looked for. One that was undone never appears."""


@dataclass(frozen=True, slots=True, kw_only=True)
class _Unconfirmed:
    """An action in a transaction of the caller, who may still undo it."""

    what: str
    job: Job
    action: OperatorAction
    entry: HistoryEntry
    """What the job's history holds once the transaction is committed."""
    until: float


class AuditLog:
    """Logs actions as done once they are. The job's history tells whether a caller committed."""

    def __init__(self, store: JobStore) -> None:
        self._store = store
        self._unconfirmed: list[_Unconfirmed] = []
        self._wanted = False
        self._task: asyncio.Task[None] | None = None

    async def record(
        self, what: str, job: Job, action: OperatorAction, *, connection: object | None
    ) -> None:
        """Log an action now, or after the commit when it is part of the caller's transaction."""
        if connection is None:
            _log(what, job, action)
            return
        self.confirm()  # Callers who never report a commit do not pile up here.
        history = await self._store.history(
            job.id, tenant=job.submission.tenant, connection=connection
        )
        until = time.monotonic() + LONGEST_TRANSACTION_SECONDS
        self._unconfirmed.append(
            _Unconfirmed(what=what, job=job, action=action, entry=history[-1], until=until)
        )

    def confirm(self) -> None:
        """Log soon what has been committed by now."""
        if not self._unconfirmed:
            return
        self._wanted = True
        if self._task is None or self._task.done():
            self._task = asyncio.create_task(self._confirm(), name="fairlane-audit")

    async def close(self) -> None:
        """Log what has been committed, and wait for it."""
        self.confirm()
        if self._task is not None:
            await self._task

    async def _confirm(self) -> None:
        while self._wanted:
            self._wanted = False
            for each in tuple(self._unconfirmed):
                job = each.job
                try:
                    history = await self._store.history(job.id, tenant=job.submission.tenant)
                except StoreBusyError:
                    continue  # On some databases a read waits for the open transaction.
                except Exception:
                    logger.exception("Could not read whether %s of job %s is done.", *_named(each))
                    return
                if each.entry in history:
                    _log(each.what, job, each.action)
                elif time.monotonic() < each.until:
                    continue
                self._unconfirmed.remove(each)


def _named(each: _Unconfirmed) -> tuple[str, str]:
    return each.what, each.job.id


def _log(what: str, job: Job, action: OperatorAction) -> None:
    audit_logger.info(
        "%s by %s: job %s %s, correlation %s",
        what,
        action.actor,
        job.id,
        whose_work(job.submission.tenant),
        job.submission.correlation_id,
    )


def whose_work(tenant: str | All | None) -> str:
    """Name a tenant, no tenant or every tenant for the audit log."""
    if tenant is None:
        return "without a tenant"
    return "of every tenant" if isinstance(tenant, All) else f"of tenant {tenant}"
