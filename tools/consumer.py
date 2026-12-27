"""Uses an installed Fairlane the way an application does.

It runs in an environment that has the package and nothing of the repository, against the
database in FAIRLANE_DATABASE_URL.
"""

import asyncio
import json
import os
import subprocess
import sys
from datetime import UTC, datetime
from pathlib import Path

from fairlane import ALL, All
from fairlane.ui import Action, Request

JOBS = "application:jobs"
APPLICATION = """
from dataclasses import dataclass
from pathlib import Path
from fairlane import ComputeContext, JobContext, JobRegistry, Profile
from fairlane.errors import JobFailedError

jobs = JobRegistry()

@dataclass
class Task:
    flag: str

@jobs.job("guarded", Task, max_attempts=1)
async def guarded(context: JobContext, task: Task) -> str:
    if not Path(task.flag).exists():
        raise JobFailedError("not ready")
    return "done"

@jobs.job("compute", Task, profile=Profile.COMPUTE)
def compute(context: ComputeContext, task: Task) -> int:
    return sum(range(1000))
"""


async def guard(
    request: Request,
    action: Action,
    tenant: str | All | None,
    owner: str | All | None,
) -> str | None:
    """Allow the admin every tenant, and anyone else only the jobs of acme."""
    user = request.header("x-user")
    if user is None:
        return None
    if user == "admin":
        return user
    if tenant is ALL or owner is ALL:
        return None
    if tenant == "acme" and action is Action.VIEW:
        return user
    return None


def fairlane(*arguments: str, expect: int = 0) -> dict[str, object]:
    command = [str(Path(sys.executable).with_name("fairlane")), "--json", *arguments]
    result = subprocess.run(command, capture_output=True, text=True, timeout=60)
    if result.returncode != expect:
        raise SystemExit(f"{arguments} ended with {result.returncode}: {result.stderr}")
    document: dict[str, object] = json.loads(result.stdout or result.stderr)
    return document


def with_worker(action: str, job_id: str, *, expect: int = 0) -> None:
    """Start a worker, wait for one job and stop the worker again."""
    command = [str(Path(sys.executable).with_name("fairlane")), "worker", JOBS]
    worker = subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    try:
        fairlane(action, job_id, "--tenant", "acme", "--timeout", "40", expect=expect)
    finally:
        worker.terminate()
        worker.communicate(timeout=40)
    if worker.returncode != 0:
        raise SystemExit(f"the worker ended with {worker.returncode}")


async def check_guard() -> None:
    """Refuse every tenant to a user who may see only some, as a real guard must."""
    request = Request(
        {
            "type": "http",
            "method": "GET",
            "path": "/",
            "headers": [(b"x-user", b"ada")],
        }
    )
    if await guard(request, Action.VIEW, "acme", None) != "ada":
        raise SystemExit("the guard refused a user who may see acme")
    if await guard(request, Action.VIEW, ALL, ALL) is not None:
        raise SystemExit("the guard allowed every tenant to a user who may see only some")


def main() -> None:
    asyncio.run(check_guard())
    Path("application.py").write_text(APPLICATION)
    flag = Path("flag").absolute()
    payload = json.dumps({"flag": str(flag)})
    tenant = ("--tenant", "acme")

    fairlane("check", expect=5)  # An empty database is named before anything runs.
    fairlane("migrate")
    fairlane("migrate")
    fairlane("check")
    runs = fairlane("schedules", "preview", "30 1 * * *", "Europe/London")["runs"]
    if not isinstance(runs, list) or datetime.fromisoformat(runs[0]) <= datetime.now(UTC):
        raise SystemExit("the time zone data does not work")

    job = str(fairlane("enqueue", JOBS, "guarded", payload, *tenant)["job_id"])
    with_worker("wait", job, expect=1)
    failed = fairlane("show", job, *tenant)
    flag.touch()
    generation = ("--generation", str(failed["generation"]))
    fairlane("retry", job, *tenant, *generation, "--actor", "rehearsal")
    with_worker("wait", job)
    shown = fairlane("show", job, "--content", *tenant)
    if (shown["state"], shown["result"]) != ("succeeded", "done"):
        raise SystemExit(f"unexpected job: {shown}")

    computed = fairlane("enqueue", JOBS, "compute", payload, *tenant)
    with_worker("wait", str(computed["job_id"]))
    backend = os.environ["FAIRLANE_DATABASE_URL"].partition(":")[0]
    print(f"round trip, repair and child process work on {backend}")


if __name__ == "__main__":
    main()
