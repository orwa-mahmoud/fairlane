"""Leaves it to the worker when its child processes stop.

A terminal and a service manager send their signals to every process of a worker at once. Running
jobs may still finish then, so a child outlasts these signals from its first moment on.
"""

import os
import signal
import sys
from collections.abc import Iterator
from contextlib import contextmanager

if sys.platform == "win32":

    @contextmanager
    def held_back() -> Iterator[None]:
        """Windows has no way to keep signals from a process that starts."""
        yield

    def outlast() -> None:
        """Ignore the signals in this child process."""
        signal.signal(signal.SIGINT, signal.SIG_IGN)
        signal.signal(signal.SIGBREAK, signal.SIG_IGN)

else:
    _STOP = (signal.SIGINT, signal.SIGTERM)

    @contextmanager
    def held_back() -> Iterator[None]:
        """Let a child that starts now receive no signal until it calls ``outlast``."""
        before = signal.pthread_sigmask(signal.SIG_BLOCK, _STOP)
        try:
            yield
        finally:
            signal.pthread_sigmask(signal.SIG_SETMASK, before)

    def outlast() -> None:
        """Ignore the signals in this child process, but not in what a handler starts."""
        signal.signal(signal.SIGINT, signal.SIG_IGN)
        # A program would inherit an ignored signal, and nobody could terminate it. It does not
        # inherit a function.
        signal.signal(signal.SIGTERM, lambda *_: None)
        # A forked process may be terminated before it runs again, so its signal waits for that.
        os.register_at_fork(
            before=lambda: _change(signal.SIG_BLOCK),
            after_in_parent=lambda: _change(signal.SIG_UNBLOCK),
            after_in_child=_end_on_sigterm,
        )
        signal.pthread_sigmask(signal.SIG_UNBLOCK, _STOP)

    def _change(how: int) -> None:
        signal.pthread_sigmask(how, [signal.SIGTERM])

    def _end_on_sigterm() -> None:
        signal.signal(signal.SIGTERM, signal.SIG_DFL)
        _change(signal.SIG_UNBLOCK)
