"""Recognises a program that starts itself again in the child process of a compute job.

A child imports the main module of the program before it takes a job. Without the line
``if __name__ == "__main__":`` that import runs the whole program a second time.
"""

from multiprocessing import current_process
from typing import Final

STARTING: Final = "fairlane-compute-starting"
"""The name of a child process until it is ready for jobs."""
READY: Final = "fairlane-compute"


def is_ready() -> None:
    """Say that this child has imported the program. What it runs from now on are its jobs."""
    current_process().name = READY


def end_starting_child(action: str) -> None:
    """End this child when the program is about to ``action`` only because the child imports it.

    An error would not do. In a background task nobody sees it, and the child would wait on for
    its own job.
    """
    if current_process().name == STARTING:
        raise SystemExit(
            f"The process of a calculation job imports your program, and that would {action} "
            "again. Put the line that starts the program below if __name__ == '__main__':"
        )
