"""Starting and watching operating system processes."""

import asyncio
import os
import signal
import subprocess
import sys
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path

if sys.platform == "win32":
    import ctypes

    STOP_SIGNAL = signal.CTRL_BREAK_EVENT
    OWN_GROUP = subprocess.CREATE_NEW_PROCESS_GROUP
    # The python.exe of a virtual environment only starts this one, which would be the process to
    # kill or pause. The variable makes it use the environment.
    PYTHON = getattr(sys, "_base_executable", sys.executable)
    PYTHON_ENVIRONMENT = {"__PYVENV_LAUNCHER__": sys.executable}
else:
    STOP_SIGNAL = signal.SIGTERM
    OWN_GROUP = 0
    PYTHON = sys.executable
    PYTHON_ENVIRONMENT: dict[str, str] = {}

TESTS = Path(__file__).parents[1]


@asynccontextmanager
async def worker_process(
    url: str, *, registry: str = "support.worker_process"
) -> AsyncIterator[asyncio.subprocess.Process]:
    """Run a worker for the ``jobs`` of a test module and kill it at the end of the block."""
    process = await asyncio.create_subprocess_exec(
        sys.executable, "-m", "support.worker_process", url, registry, cwd=TESTS
    )
    try:
        yield process
    finally:
        if process.returncode is None:
            process.kill()
        await process.wait()


if sys.platform == "win32":
    _kernel = ctypes.windll.kernel32

    def is_alive(pid: int) -> bool:
        query, still_active = 0x1000, 259
        handle = _kernel.OpenProcess(query, False, pid)
        code = ctypes.c_ulong()
        found = bool(handle) and bool(_kernel.GetExitCodeProcess(handle, ctypes.byref(code)))
        _kernel.CloseHandle(handle)
        return found and code.value == still_active

    def pause(pid: int) -> None:
        _change("NtSuspendProcess", pid)

    def resume(pid: int) -> None:
        _change("NtResumeProcess", pid)

    def _change(function: str, pid: int) -> None:
        suspend_and_resume = 0x0800
        handle = _kernel.OpenProcess(suspend_and_resume, False, pid)
        getattr(ctypes.windll.ntdll, function)(handle)
        _kernel.CloseHandle(handle)

else:

    def is_alive(pid: int) -> bool:
        try:
            os.kill(pid, 0)
        except ProcessLookupError:
            return False
        return True

    def pause(pid: int) -> None:
        os.kill(pid, signal.SIGSTOP)

    def resume(pid: int) -> None:
        os.kill(pid, signal.SIGCONT)
