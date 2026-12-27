"""The text of a capacity report."""

from fairlane.domain.scheduling.capacity import Mode
from fairlane.domain.scheduling.queue_limit import limit_text
from fairlane.domain.scheduling.seen import KindSeen, TimeSeen, WorkerSeen, oldest_wait
from fairlane.domain.scheduling.sizing import CapacityReport


def capacity_text(report: CapacityReport) -> str:
    """Say what was observed, what limits the queue, and a size for a worker."""
    demand = report.demand
    lines = [
        (
            f"Window: {demand.window_starts_at.isoformat()} to "
            f"{demand.window_ends_at.isoformat()}. "
            f"{demand.attempts} attempts in {demand.history_rows} history rows."
        )
    ]
    if demand.history_cut:
        lines.append(
            "The history was cut at the row limit. The window really seen starts at "
            f"{demand.window_starts_at.isoformat()}."
        )
    if demand.waiting_cut:
        lines.append("The waiting list was cut at the row limit. Later jobs are left out.")
    lines.append("")
    lines.append("Kinds and lanes. Observed times first. What a job reserves stands beside them.")
    if not demand.kinds:
        lines.append("  Nothing ended in this window.")
    for kind in demand.kinds:
        lines.extend(_kind_lines(kind))
    lines.append("")
    lines.append("Workers")
    if not report.workers:
        lines.append("  No worker is listed.")
    original = {worker.name: worker for worker in demand.workers}
    for worker in report.workers:
        lines.extend(_worker_lines(worker, report, original.get(worker.name)))
    lines.append("")
    lines.append(_queue_line(report))
    lines.append("")
    lines.append(f"What limits the queue: {limit_text(report.limit)}")
    lines.append("")
    lines.extend(_suggestion_lines(report))
    return "\n".join(lines)


def _kind_lines(kind: KindSeen) -> list[str]:
    head = (
        f"  {kind.kind}  lane {kind.lane}  {kind.attempts} attempts, {kind.per_minute:.1f} a minute"
    )
    if kind.too_few:
        head += "  too little seen"
    lines = [head, f"          running {_time_text(kind.running)}"]
    if kind.waiting is not None:
        lines.append(f"          waiting {_time_text(kind.waiting)}")
    if kind.compute:
        cpu = "not measured" if kind.child_cpu is None else _time_text(kind.child_cpu)
        memory = "not measured" if kind.child_memory_mib is None else f"{kind.child_memory_mib} MiB"
        lines.append(
            f"          child CPU {cpu}. child process peak so far {memory} "
            "(a reused child keeps the highest it has needed, including earlier jobs)"
        )
    else:
        lines.append("          CPU of one job: not measured (the job runs on the worker)")
    reserved = kind.reserved
    lines.append(
        f"          reserved: {reserved.cpu_millicores} millicores, {reserved.memory_mib} MiB"
    )
    return lines


def _time_text(seen: TimeSeen) -> str:
    if seen.typical is None:
        return f"{seen.shortest:.2f} s to {seen.longest:.2f} s"
    return f"{seen.typical:.2f} s typical, {seen.longest:.2f} s longest"


def _worker_lines(
    worker: WorkerSeen, report: CapacityReport, original: WorkerSeen | None
) -> list[str]:
    if worker.mode is Mode.FIFO:
        load = f"{worker.used.tasks} of {worker.total.tasks} jobs, {worker.left.tasks} left"
    else:
        load = (
            f"{worker.used.cpu_millicores} of {worker.total.cpu_millicores} millicores, "
            f"{worker.used.memory_mib} of {worker.total.memory_mib} MiB, "
            f"left {worker.left.cpu_millicores} millicores, {worker.left.memory_mib} MiB"
        )
    other = (
        report.asked.given
        and original is not None
        and report.asked.mode is not None
        and original.mode is not report.asked.mode
    )
    counted = "  asked size counts a different resource" if other else ""
    lines = [f"  {worker.name}  {worker.health}  {load}{counted}"]
    peak = worker.peak_used
    if peak is not None:
        lines.append(
            f"          peak held: {peak.tasks} jobs, {peak.cpu_millicores} millicores, "
            f"{peak.memory_mib} MiB"
        )
    cpu = (
        "not reported"
        if worker.process_cpu_seconds is None
        else f"{worker.process_cpu_seconds:.1f} s"
    )
    memory = (
        "not reported" if worker.process_memory_mib is None else f"{worker.process_memory_mib} MiB"
    )
    lines.append(f"          process CPU {cpu}, process memory peak {memory}")
    if worker.connections is None:
        lines.append("          connections: not reported")
    else:
        left = worker.connections.size - worker.connections.in_use
        lines.append(
            f"          connections {worker.connections.in_use} of {worker.connections.size} "
            f"in use, {worker.connections.waiting} waiting, {left} left"
        )
    if worker.paused:
        lines.append("          paused: too much memory is really in use")
    return lines


def _queue_line(report: CapacityReport) -> str:
    demand = report.demand
    if demand.waiting_jobs == 0:
        return "Queue now: no job is waiting."
    oldest = oldest_wait(demand.waiting)
    wait = (
        ""
        if oldest is None
        else (
            f" Oldest wait "
            f"{max(0.0, (demand.window_ends_at - oldest.oldest_due_at).total_seconds()):.1f} s, "
            f"lane {oldest.lane}, kind {oldest.kind}."
        )
    )
    return f"Queue now: {demand.waiting_jobs} jobs waiting.{wait}"


def _weighted_suggestion(cpu: int | None, memory: int | None) -> str:
    if cpu is None and memory is None:
        return "  CPU and memory: not suggested. Jobs reserved none, and async CPU is not measured."
    if cpu is None:
        return f"  CPU and memory: CPU not suggested. Memory {memory} MiB from observed peaks."
    return f"  CPU and memory: {cpu} millicores, {memory} MiB"


def _suggestion_lines(report: CapacityReport) -> list[str]:
    suggestion = report.suggestion
    lines = ["Suggested size for all workers of this queue together. Assumptions:"]
    lines.extend(f"  - {assumption}" for assumption in suggestion.assumptions)
    if suggestion.too_few:
        lines.append("Too little seen for a single size. The ranges above are what was observed.")
    else:
        lines.append(f"  Count jobs: jobs_at_once {suggestion.jobs_at_once}")
        lines.append(_weighted_suggestion(suggestion.cpu_millicores, suggestion.memory_mib))
        if suggestion.lower_limit:
            lines.append(
                "Jobs are waiting, so more arrives than the workers finish. This size is the least."
            )
    if suggestion.role_split:
        lines.append(f"  Role split: {suggestion.role_split}")
    lines.append("Ask what if: --jobs-at-once N, or --cpu-millicores N --memory-mib N.")
    lines.append("Nothing on any worker is changed.")
    return lines
