"""Fits settings to the server that a worker runs on."""

from collections.abc import Callable

from fairlane.application.memory import MemoryWatch
from fairlane.configuration.settings import AUTO, Settings
from fairlane.domain.scheduling.resources import Resources
from fairlane.errors import ConfigurationError
from fairlane.infrastructure.server.size import server_cpu_millicores, server_memory


def fit_to_server(settings: Settings) -> Settings:
    """Put the size of this server in place of ``auto``. Reads nothing that is not asked for."""
    cpu = memory = 0
    if settings.cpu_millicores == AUTO:
        cpu = _ask("the size of the CPU", server_cpu_millicores, "Set cpu_millicores to a number.")
    if settings.memory_mib == AUTO:
        found = _ask("the size of the memory", server_memory, "Set memory_mib to a number.")
        memory = found.total_mib
    return settings.for_server(Resources(cpu_millicores=cpu, memory_mib=memory))


def watch_memory(settings: Settings, *, worker: str) -> MemoryWatch | None:
    """Return what looks at the memory in use, or None when the settings do not ask for it."""
    percent = settings.pause_above_percent
    if percent is None:
        return None
    way_out = "Remove pause_above_memory."
    memory = _ask("the size of the memory", server_memory, way_out)
    _ask("the memory in use", memory.in_use_mib, way_out)
    return MemoryWatch(
        memory.in_use_mib, total_mib=memory.total_mib, pause_above=percent, worker=worker
    )


def _ask[T](what: str, read: Callable[[], T], way_out: str) -> T:
    try:
        return read()
    except (OSError, ValueError) as exc:
        raise ConfigurationError(
            f"The worker does not start, because {what} cannot be read here: {exc}. {way_out}"
        ) from exc
