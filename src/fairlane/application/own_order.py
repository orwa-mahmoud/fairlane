"""The application's own rule for which job goes first."""

import logging
from collections.abc import Callable, Iterable, Sequence
from datetime import datetime

from fairlane.domain.scheduling.order import Fixed, Order, OrderFactory
from fairlane.domain.scheduling.ports import Candidate, WaitingJob, WorkerLoad

logger = logging.getLogger("fairlane.worker")

type Pick = Callable[[Sequence[WaitingJob]], Iterable[WaitingJob]]
"""Gets waiting jobs, the oldest first, and returns them in the order they should start."""


class OwnOrder:
    """Makes the order of each round with the application's function.

    Jobs the function leaves out come after the others, the oldest first, so none is forgotten.
    When it fails, the order of the worker's mode is used for that round.
    """

    def __init__(self, pick: Pick, *, otherwise: OrderFactory, worker: str) -> None:
        self._pick = pick
        self._otherwise = otherwise
        self._worker = worker
        self._fails = False

    def __call__(self, candidates: Sequence[Candidate], load: WorkerLoad) -> Order:
        if not candidates:
            return Fixed(())
        try:
            order = Fixed(self._ask(candidates, load.now))
        except Exception:
            if not self._fails:  # Once, because a worker asks many times a second.
                logger.exception(
                    "The pick function of worker %s failed. Jobs start in the usual order until"
                    " it works again.",
                    self._worker,
                )
            self._fails = True
            return self._otherwise(candidates, load)
        if self._fails:
            logger.info("The pick function of worker %s works again.", self._worker)
            self._fails = False
        return order

    def _ask(self, candidates: Sequence[Candidate], now: datetime) -> Sequence[Candidate]:
        left = {c.job_id: c for c in sorted(candidates, key=lambda c: c.sequence)}
        chosen = []
        for job in self._pick(tuple(candidate.facts(now) for candidate in left.values())):
            if not isinstance(job, WaitingJob):
                raise TypeError(
                    f"The pick function must return the jobs it was given, not {type(job)}."
                )
            # A job that is unknown or was returned before is no longer there.
            if (candidate := left.pop(job.id, None)) is not None:
                chosen.append(candidate)
        return [*chosen, *left.values()]
