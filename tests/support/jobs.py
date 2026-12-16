"""Jobs shared by the tests."""

from dataclasses import dataclass

from fairlane import JobContext, JobRegistry

registry = JobRegistry()


@dataclass(frozen=True)
class Message:
    text: str


@registry.job("reply", Message)
async def reply(context: JobContext, payload: Message) -> Message:
    return Message(payload.text.upper())


@registry.job("export", Message)
async def export(context: JobContext, payload: Message) -> None: ...
