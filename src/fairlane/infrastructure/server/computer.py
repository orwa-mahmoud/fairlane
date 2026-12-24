"""The CPU and the memory of a whole computer, read from its operating system."""

import os
import sys
from pathlib import Path

if sys.platform == "win32":
    import ctypes
    from ctypes import wintypes
elif sys.platform == "darwin":
    import ctypes

KIBIBYTE = 1024


if sys.platform == "win32":

    class _MemoryStatus(ctypes.Structure):
        """MEMORYSTATUSEX of the Windows API."""

        _fields_ = (
            ("size", wintypes.DWORD),
            ("load", wintypes.DWORD),
            ("total", ctypes.c_ulonglong),
            ("available", ctypes.c_ulonglong),
            ("total_page_file", ctypes.c_ulonglong),
            ("available_page_file", ctypes.c_ulonglong),
            ("total_virtual", ctypes.c_ulonglong),
            ("available_virtual", ctypes.c_ulonglong),
            ("available_extended_virtual", ctypes.c_ulonglong),
        )

    class _Limits(ctypes.Structure):
        """JOBOBJECT_EXTENDED_LIMIT_INFORMATION of the Windows API."""

        _fields_ = (
            ("process_time", ctypes.c_longlong),
            ("job_time", ctypes.c_longlong),
            ("flags", wintypes.DWORD),
            ("least_working_set", ctypes.c_size_t),
            ("most_working_set", ctypes.c_size_t),
            ("processes", wintypes.DWORD),
            ("affinity", ctypes.c_size_t),
            ("priority", wintypes.DWORD),
            ("scheduling", wintypes.DWORD),
            ("transfers", ctypes.c_ulonglong * 6),
            ("process_memory", ctypes.c_size_t),
            ("job_memory", ctypes.c_size_t),
            ("peak_process_memory", ctypes.c_size_t),
            ("peak_job_memory", ctypes.c_size_t),
        )

    class _CpuRate(ctypes.Structure):
        """JOBOBJECT_CPU_RATE_CONTROL_INFORMATION of the Windows API."""

        _fields_ = (("flags", wintypes.DWORD), ("rate", wintypes.DWORD))

    _EXTENDED_LIMITS = 9
    _CPU_RATE = 15
    _MEMORY_IS_LIMITED = 0x100 | 0x200  # Of each process, or of all together.
    _CPU_IS_LIMITED = 0x1

    def _job_says(number: int, answer: _Limits | _CpuRate) -> int:
        """Return the flags of the job object that this process is in, or 0 when it is in none.

        Windows limits a container with a job object.
        """
        kernel = ctypes.WinDLL("kernel32", use_last_error=True)
        kernel.GetCurrentProcess.restype = wintypes.HANDLE
        kernel.IsProcessInJob.argtypes = (
            wintypes.HANDLE,
            wintypes.HANDLE,
            ctypes.POINTER(wintypes.BOOL),
        )
        inside = wintypes.BOOL()
        if not kernel.IsProcessInJob(kernel.GetCurrentProcess(), None, ctypes.byref(inside)):
            raise ctypes.WinError(ctypes.get_last_error())
        if not inside.value:
            return 0
        size = ctypes.sizeof(answer)
        if not kernel.QueryInformationJobObject(None, number, ctypes.byref(answer), size, None):
            raise ctypes.WinError(ctypes.get_last_error())
        return int(answer.flags)

    def _memory_status() -> _MemoryStatus:
        if _job_says(_EXTENDED_LIMITS, _Limits()) & _MEMORY_IS_LIMITED:
            raise OSError("Windows limits the memory of this process, for example in a container")
        kernel = ctypes.WinDLL("kernel32", use_last_error=True)
        status = _MemoryStatus(size=ctypes.sizeof(_MemoryStatus))
        if not kernel.GlobalMemoryStatusEx(ctypes.byref(status)):
            raise ctypes.WinError(ctypes.get_last_error())
        return status

    def cpus() -> int:
        if _job_says(_CPU_RATE, _CpuRate()) & _CPU_IS_LIMITED:
            raise OSError("Windows limits the CPU of this process, for example in a container")
        return _counted(os.cpu_count())

    def memory_total() -> int:
        return int(_memory_status().total)

    def memory_in_use() -> int:
        status = _memory_status()
        return int(status.total - status.available)

elif sys.platform == "darwin":
    _MEMORY_STATISTICS = 4
    """HOST_VM_INFO64 of the Mach API."""

    class _Statistics(ctypes.Structure):
        """The part of vm_statistics64 of the Mach API that every release has."""

        _fields_ = (
            ("free", ctypes.c_uint32),
            ("active", ctypes.c_uint32),
            ("inactive", ctypes.c_uint32),
            ("wired", ctypes.c_uint32),
            ("events", ctypes.c_uint64 * 9),
            ("purgeable", ctypes.c_uint32),
            ("speculative", ctypes.c_uint32),
            ("swaps", ctypes.c_uint64 * 4),
            ("compressed", ctypes.c_uint32),
            ("throttled", ctypes.c_uint32),
            ("of_files", ctypes.c_uint32),
            ("of_programs", ctypes.c_uint32),
            ("before_compression", ctypes.c_uint64),
        )

    _system = ctypes.CDLL(None)
    _host = _system.mach_host_self()  # Asked once, because every answer has to be given back.

    def cpus() -> int:
        return _counted(os.cpu_count())

    def memory_total() -> int:
        return os.sysconf("SC_PHYS_PAGES") * os.sysconf("SC_PAGE_SIZE")

    def memory_in_use() -> int:
        """Count what programs and the system hold, without files that are kept to be quick."""
        found = _Statistics()
        size = ctypes.c_uint32(ctypes.sizeof(found) // ctypes.sizeof(ctypes.c_uint32))
        failed = _system.host_statistics64(
            _host, _MEMORY_STATISTICS, ctypes.byref(found), ctypes.byref(size)
        )
        if failed:
            raise OSError(f"host_statistics64 failed with {failed}")
        pages = found.of_programs - found.purgeable + found.wired + found.compressed
        return int(pages) * os.sysconf("SC_PAGE_SIZE")

else:

    def cpus() -> int:
        """Count those that this process may use, which can be fewer than there are."""
        return len(os.sched_getaffinity(0))

    def memory_total() -> int:
        return _memory("MemTotal")

    def memory_in_use() -> int:
        return _memory("MemTotal") - _memory("MemAvailable")

    def _memory(name: str) -> int:
        for line in Path("/proc/meminfo").read_text().splitlines():
            if line.startswith(f"{name}:"):
                return int(line.split()[1]) * KIBIBYTE
        raise ValueError(f"/proc/meminfo has no line {name}")


def _counted(number: int | None) -> int:
    if number is None:
        raise OSError("the system does not say how many processors it has")
    return number
