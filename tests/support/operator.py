"""Runs the installed command as an operator does."""

import asyncio
import json
import os
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pytest

from support.processes import OWN_GROUP
from support.workers import DEADLINE_SECONDS

TESTS = Path(__file__).parents[1]
COMMAND = Path(sys.executable).with_name("fairlane")


@dataclass
class Result:
    code: int
    out: str
    err: str

    @property
    def document(self) -> Any:
        return json.loads(self.out)


class Operator:
    """Runs the installed ``fairlane`` command against one database."""

    def __init__(self, url: str, **variables: str) -> None:
        self._environment = {
            **os.environ,
            "FAIRLANE_DATABASE_URL": url,
            "FAIRLANE_POLL_SECONDS": "0.05",
            **variables,
        }

    async def start(self, *arguments: str) -> asyncio.subprocess.Process:
        return await asyncio.create_subprocess_exec(
            COMMAND,
            *arguments,
            cwd=TESTS,
            env=self._environment,
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            creationflags=OWN_GROUP,
        )

    async def run(self, *arguments: str) -> Result:
        process = await self.start("--json", *arguments)
        try:
            async with asyncio.timeout(DEADLINE_SECONDS):
                out, err = await process.communicate()
        except TimeoutError:
            process.kill()
            _, err = await process.communicate()
            pytest.fail(f"{arguments} did not end in time. It said: {err.decode()}")
        assert process.returncode is not None
        return Result(process.returncode, out.decode(), err.decode())

    async def ok(self, *arguments: str) -> Any:
        result = await self.run(*arguments)
        assert result.code == 0, result.err
        return result.document
