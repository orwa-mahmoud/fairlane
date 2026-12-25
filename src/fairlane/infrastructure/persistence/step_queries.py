"""The steps that a job has finished or begun, in portable SQL."""

from fairlane.domain.jobs.entities import Job
from fairlane.domain.jobs.ports import Step
from fairlane.errors import LeaseLostError
from fairlane.infrastructure.persistence.sql_base import Session, SqlBase
from fairlane.infrastructure.persistence.stored_jobs import fence


class StepQueries(SqlBase):
    """Remembers steps for later attempts. Only the worker that owns a job may write them."""

    async def step(self, job: Job, name: str) -> Step | None:
        async with self._read() as session:
            rows = await session.rows(
                "SELECT finished_at, result FROM fairlane_steps WHERE job_id = ? AND name = ?",
                job.id,
                name,
            )
        return (
            Step(done=rows[0]["finished_at"] is not None, result=rows[0]["result"])
            if rows
            else None
        )

    async def start_step(self, job: Job, name: str) -> None:
        async def work(session: Session) -> None:
            now = await self._hold_lease(session, job)
            await session.run(
                "INSERT INTO fairlane_steps (job_id, name, started_at) VALUES (?, ?, ?)",
                job.id,
                name,
                now,
            )

        await self._transact(work)

    async def finish_step(self, job: Job, name: str, result: str) -> None:
        async def work(session: Session) -> None:
            now = await self._hold_lease(session, job)
            updated = await session.run(
                "UPDATE fairlane_steps SET finished_at = ?, result = ?"
                " WHERE job_id = ? AND name = ?",
                now,
                result,
                job.id,
                name,
            )
            if not updated:
                await session.run(
                    "INSERT INTO fairlane_steps (job_id, name, started_at, finished_at, result)"
                    " VALUES (?, ?, ?, ?, ?)",
                    job.id,
                    name,
                    now,
                    now,
                    result,
                )

        await self._transact(work)

    async def clear_step(self, job: Job, name: str) -> None:
        async def work(session: Session) -> None:
            await self._hold_lease(session, job)
            await session.run(
                "DELETE FROM fairlane_steps WHERE job_id = ? AND name = ?", job.id, name
            )

        await self._transact(work)

    async def _unfinished_steps(self, session: Session, job_id: str) -> list[str]:
        rows = await session.rows(
            "SELECT name FROM fairlane_steps WHERE job_id = ? AND finished_at IS NULL", job_id
        )
        return [row["name"] for row in rows]

    async def _hold_lease(self, session: Session, job: Job) -> int:
        """Lock the job's row for a worker that still owns it, and return the time."""
        now = await self._now(session)
        held = await session.run(
            "UPDATE fairlane_jobs SET revision = revision + 1 WHERE id = ?"
            " AND state = 'running' AND lease_owner = ? AND generation = ?"
            " AND lease_expires_at > ?",
            *fence(job),
            now,
        )
        if not held:
            raise LeaseLostError(job.id)
        return now
