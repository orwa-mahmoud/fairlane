"""Job submissions, payloads and lifecycle rules."""

import math
from dataclasses import InitVar, dataclass, field, make_dataclass, replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from enum import Enum, Flag, StrEnum
from functools import wraps
from inspect import Parameter, Signature, signature
from typing import Any, Literal
from uuid import UUID
from zoneinfo import ZoneInfo

import pytest

from fairlane.configuration.settings import Settings
from fairlane.domain.jobs.codec import Codec
from fairlane.domain.jobs.context import JobContext
from fairlane.domain.jobs.entities import JobState, JobSubmission, Profile, Progress
from fairlane.domain.jobs.policies import RetryPolicy, require_transition
from fairlane.domain.jobs.registration import JobRegistry
from fairlane.domain.scheduling.resources import Resources
from fairlane.errors import (
    ConfigurationError,
    InvalidJobError,
    InvalidPayloadError,
    InvalidResourcesError,
    InvalidTransitionError,
    PayloadTooLargeError,
    UnknownJobError,
)

LIMIT = Settings().max_payload_bytes


class Channel(Enum):
    EMAIL = "email"
    CHAT = "chat"


class Days(Flag):
    SATURDAY = 1
    SUNDAY = 2


@dataclass(frozen=True)
class Attachment:
    id: UUID
    size_mib: float


@dataclass(frozen=True)
class Reply:
    text: str
    channel: Channel
    sent_at: datetime
    cost: Decimal
    attachments: list[Attachment] = field(default_factory=list)
    labels: dict[str, int] = field(default_factory=dict)
    note: str | None = None


REPLY = Reply(
    text="مرحبا 👋",
    channel=Channel.CHAT,
    sent_at=datetime(2026, 5, 1, 9, 30, 0, 123456, tzinfo=ZoneInfo("Asia/Dubai")),
    cost=Decimal("0.10"),
    attachments=[Attachment(UUID(int=7), 1.5)],
    labels={"b": 2, "a": 1},
)


def test_submission_round_trip_keeps_every_value() -> None:
    codec = Codec(Reply)
    due = datetime(2026, 10, 25, 1, 30, fold=1, tzinfo=ZoneInfo("Europe/London"))
    demand = Resources(cpu_millicores=250, memory_mib=128)
    submission = JobSubmission(
        tenant="acme",
        kind="reply",
        payload=codec.encode(REPLY, max_bytes=LIMIT),
        due_at=due,
        demand=demand,
    )
    assert codec.decode(submission.payload) == REPLY
    assert submission.due_at == datetime(2026, 10, 25, 1, 30, tzinfo=UTC)
    assert submission.demand == demand


def test_field_that_allows_one_member_of_an_enum_keeps_it() -> None:
    class Shape(StrEnum):
        ROUND = "round"

    @dataclass
    class Ball:
        shape: Literal[Shape.ROUND]
        sent_by: Literal[Channel.CHAT, None]

    codec = Codec(Ball)
    decoded = codec.decode(codec.encode(Ball(Shape.ROUND, Channel.CHAT), max_bytes=LIMIT))
    assert (decoded.shape, decoded.sent_by) == (Shape.ROUND, Channel.CHAT)
    assert isinstance(decoded.shape, Shape)
    with pytest.raises(InvalidPayloadError, match=r"value\.sent_by"):
        codec.decode('{"shape": "round", "sent_by": "email"}')


@pytest.mark.parametrize("chosen", [Days.SATURDAY, Days.SATURDAY | Days.SUNDAY, Days(0)])
def test_combined_flags_are_kept(chosen: Days) -> None:
    codec = Codec(Days)
    assert codec.decode(codec.encode(chosen, max_bytes=LIMIT)) == chosen


def test_flag_that_is_not_defined_is_refused() -> None:
    with pytest.raises(InvalidPayloadError, match="Days"):
        Codec(Days).decode("4")


def test_payload_that_cannot_be_built_from_its_fields_fails_at_registration() -> None:
    """A worker could never create it, so every such job would fail."""

    @dataclass
    class Price:
        net: int
        rate: InitVar[int]

    async def handle(context: JobContext, payload: Any) -> None: ...

    with pytest.raises(ConfigurationError, match="rate"):
        JobRegistry().job("price", Price)(handle)


def test_payload_may_advertise_other_names_than_its_constructor_takes() -> None:
    """A dataclass of a validation library does so for a field with an alias."""

    @dataclass(init=False)
    class Price:
        __signature__ = Signature([Parameter("netAmount", Parameter.KEYWORD_ONLY)])
        net: int

        def __init__(self, **values: int) -> None:
            self.net = values["net"]

    codec = Codec(Price)
    assert codec.decode(codec.encode(Price(net=5), max_bytes=100)) == Price(net=5)


def test_decorator_may_fill_in_what_the_constructor_of_a_payload_needs() -> None:
    class Price:
        net: int

        def __init__(self, net: int, currency: str) -> None:
            self.net = net

    complete = Price.__init__

    @wraps(complete)
    def in_euro(self: Any, net: int) -> None:
        complete(self, net, "EUR")

    price: Any = Price
    price.__init__ = in_euro
    codec = Codec(dataclass(init=False)(price))
    assert codec.decode(codec.encode(price(net=5), max_bytes=100)).net == 5


def test_equal_payloads_encode_identically() -> None:
    """Replay detection compares encoded payloads."""

    @dataclass
    class Labels:
        values: dict[str, int]

    codec = Codec(Labels)
    first = codec.encode(Labels({"a": 1, "b": 2}), max_bytes=LIMIT)
    assert first == codec.encode(Labels({"b": 2, "a": 1}), max_bytes=LIMIT)


@pytest.mark.parametrize(
    ("text", "path"),
    [
        ("{", "JSON"),
        ("[]", "Reply"),
        ('{"text": "secret-value"}', "channel"),
        (
            '{"text": "secret-value", "channel": "fax", "sent_at": "2026-01-01T00:00:00+00:00",'
            ' "cost": "1"}',
            "value.channel",
        ),
        (
            '{"text": 5, "channel": "chat", "sent_at": "2026-01-01T00:00:00+00:00", "cost": "1",'
            ' "extra": "secret-value"}',
            "Reply",
        ),
    ],
)
def test_malformed_payload_names_the_field_without_its_value(text: str, path: str) -> None:
    with pytest.raises(InvalidPayloadError, match=path) as caught:
        Codec(Reply).decode(text)
    assert "secret-value" not in str(caught.value)


def test_oversized_payload_is_refused_by_encoded_bytes() -> None:
    @dataclass
    class Note:
        text: str

    size = len(Codec(Note).encode(Note("ي" * 10), max_bytes=LIMIT).encode())
    Codec(Note).encode(Note("ي" * 10), max_bytes=size)
    with pytest.raises(PayloadTooLargeError):
        Codec(Note).encode(Note("ي" * 10), max_bytes=size - 1)


def test_id_as_text_is_refused() -> None:
    text: Any = str(UUID(int=7))
    with pytest.raises(InvalidPayloadError, match=r"value\.id must be a UUID, not str"):
        Codec(Attachment).encode(Attachment(text, 1.5), max_bytes=LIMIT)


def test_time_without_a_zone_is_refused_by_the_name_of_its_field() -> None:
    reply = replace(REPLY, sent_at=REPLY.sent_at.replace(tzinfo=None))
    with pytest.raises(InvalidPayloadError, match=r"value\.sent_at .* time zone"):
        Codec(Reply).encode(reply, max_bytes=LIMIT)


def test_time_without_a_zone_is_refused_when_it_is_read() -> None:
    text = Codec(Reply).encode(REPLY, max_bytes=LIMIT)
    naive = text.replace(REPLY.sent_at.isoformat(), "2026-01-01T00:00:00")
    with pytest.raises(InvalidPayloadError, match=r"value\.sent_at .* time zone"):
        Codec(Reply).decode(naive)


@pytest.mark.parametrize(("hint", "named"), [(object, "object"), (Literal[b"raw"], "raw")])
def test_unsupported_payload_type_fails_at_registration(hint: Any, named: str) -> None:
    unsafe = make_dataclass("Unsafe", [("content", hint)])

    async def handle(context: JobContext, payload: Any) -> None: ...

    with pytest.raises(ConfigurationError, match=rf"Unsafe\.content.*{named}"):
        JobRegistry().job("unsafe", unsafe)(handle)


def test_type_hint_that_only_a_type_checker_knows_is_named() -> None:
    async def handle(context: JobContext, payload: Reply) -> None: ...

    handle.__annotations__["context"] = "OnlyForTheTypeChecker"
    with pytest.raises(ConfigurationError, match=r"handle .*'OnlyForTheTypeChecker'"):
        JobRegistry().job("reply", Reply)(handle)


def test_unknown_kind_and_version_say_what_is_handled() -> None:
    jobs = JobRegistry()

    @jobs.job("reply", Reply, version=2)
    async def handle(context: JobContext, payload: Reply) -> None: ...

    with pytest.raises(UnknownJobError, match="version 2"):
        jobs.resolve("reply", 1)
    with pytest.raises(UnknownJobError, match="No version"):
        jobs.resolve("other", 1)

    async def handle_again(context: JobContext, payload: Reply) -> None: ...

    with pytest.raises(ConfigurationError, match="already registered"):
        jobs.job("reply", Reply, version=2)(handle_again)


def test_described_kind_takes_one_handler_and_no_second_description() -> None:
    jobs = JobRegistry()
    described = jobs.describe("reply", Reply)

    async def handler(context: JobContext, payload: Reply) -> None: ...

    with pytest.raises(UnknownJobError, match="No handler"):
        jobs.resolve("reply", 1)
    with pytest.raises(ConfigurationError, match="already registered"):
        jobs.job("reply", Reply)
    with pytest.raises(ConfigurationError, match="already registered"):
        jobs.handles(JobRegistry().describe("reply", Reply))(handler)
    jobs.handles(described)(handler)
    with pytest.raises(ConfigurationError, match="already registered"):
        jobs.handles(described)(handler)


def test_profile_must_match_the_handler() -> None:
    async def handle(context: JobContext, payload: Reply) -> None: ...

    with pytest.raises(ConfigurationError, match="plain function"):
        JobRegistry().job("reply", Reply, profile=Profile.COMPUTE)(handle)


def test_handler_that_cannot_take_what_a_worker_gives_is_refused() -> None:
    async def without_context(payload: Reply) -> None: ...
    async def with_more(context: JobContext, payload: Reply, sender: str) -> None: ...
    async def with_default(context: JobContext, payload: Reply, sender: str = "") -> None: ...

    for handler in (without_context, with_more):
        registration: Any = JobRegistry().job("reply", Reply)
        with pytest.raises(ConfigurationError, match=r"'reply'.*\(context, payload\)"):
            registration(handler)

    @wraps(with_more)
    async def filled_in(context: JobContext, payload: Reply) -> None:
        await with_more(context, payload, "a decorator")

    JobRegistry().job("reply", Reply)(with_default)
    JobRegistry().job("reply", Reply)(filled_in)
    vars(filled_in)["__signature__"] = signature(with_more)  # As some decorators leave it.
    JobRegistry().job("reply", Reply)(filled_in)


def test_type_that_no_job_can_carry_is_named_with_the_job_and_its_place() -> None:
    @dataclass
    class Upload:
        content: bytes

    async def handle(context: JobContext, payload: Reply) -> set[str]:
        return set()

    with pytest.raises(ConfigurationError, match=r"result of job 'reply'.*set"):
        JobRegistry().job("reply", Reply)(handle)
    with pytest.raises(ConfigurationError, match=r"payload of job 'upload'.*bytes"):
        JobRegistry().job("upload", Upload)


@pytest.mark.parametrize(
    "change",
    [
        {"tenant": ""},
        {"tenant": "acme "},
        {"tenant": "a\x00b"},
        {"kind": "k" * 101},
        {"kind": "👋" * 51},
        {"kind": "\ud800"},
        {"ordering_key": "k" * 201},
        {"priority": 101},
        {"max_attempts": 0},
        {"payload_version": True},
        {"lane": "two words"},
        {"due_at": datetime.fromisoformat("2026-01-01T00:00:00")},
        {"due_at": timedelta(hours=1)},
        {"due_at": datetime.max.replace(tzinfo=ZoneInfo("America/New_York"))},
        {"due_at": datetime(2026, 3, 29, 1, 30, tzinfo=ZoneInfo("Europe/London"))},
    ],
)
def test_impossible_submission_is_rejected(change: dict[str, Any]) -> None:
    valid = {"tenant": "acme", "kind": "reply", "payload": "{}"}
    with pytest.raises(InvalidJobError):
        JobSubmission(**(valid | change))


@pytest.mark.parametrize("name", ["first_delay_seconds", "multiplier", "longest_delay_seconds"])
def test_retry_policy_without_a_usable_number_is_refused(name: str) -> None:
    """It would otherwise break when a job fails, and leave that job running."""
    with pytest.raises(ConfigurationError):
        RetryPolicy(**{name: math.nan})


@pytest.mark.parametrize("amount", [-1, 1.5, True])
def test_impossible_resource_amount_is_rejected(amount: Any) -> None:
    with pytest.raises(InvalidResourcesError, match="memory_mib"):
        Resources(memory_mib=amount)


class LibraryNumber(float):
    """A number as numeric libraries return it: a float by inheritance, not by type."""


@pytest.mark.parametrize(
    ("reported", "shown"), [(100.00000000000001, 100), (LibraryNumber(42.9), 42), (0, 0)]
)
def test_calculated_percent_is_rounded_down(reported: float, shown: int) -> None:
    """A refusal would fail the job for good, at the end of its work."""
    assert Progress.reported(reported, None).percent == shown


def test_finished_work_cannot_run_again_without_an_operator() -> None:
    for state in (JobState.SUCCEEDED, JobState.FAILED, JobState.CANCELLED, JobState.UNCERTAIN):
        with pytest.raises(InvalidTransitionError):
            require_transition(state, JobState.RUNNING)
    require_transition(JobState.FAILED, JobState.WAITING)
    require_transition(JobState.UNCERTAIN, JobState.SUCCEEDED)


def test_settings_precedence_and_units() -> None:
    environment = {"FAIRLANE_MAX_PAYLOAD_BYTES": "100"}
    assert Settings.load({}).max_payload_bytes == 64 * 1024
    assert Settings.load(environment).max_payload_bytes == 100
    assert Settings.load(environment, max_payload_bytes=7).max_payload_bytes == 7
    with pytest.raises(ConfigurationError, match="FAIRLANE_MAX_PAYLOAD_BYTES"):
        Settings.load({"FAIRLANE_MAX_PAYLOAD_BYTES": "64kb"})
    with pytest.raises(ConfigurationError, match="greater than zero"):
        Settings.load({}, max_payload_bytes=0)


def test_due_time_accepts_a_delay_from_now() -> None:
    due = datetime.now(UTC) + timedelta(hours=1)
    assert JobSubmission(tenant="a", kind="b", payload="{}", due_at=due).due_at == due


@pytest.mark.parametrize("value", ["nan", "inf", "-1"])
def test_setting_that_is_no_usable_number_is_refused(value: str) -> None:
    """NaN compares false with everything, so a lease of NaN seconds would never end."""
    with pytest.raises(ConfigurationError, match="lease_seconds"):
        Settings.load({"FAIRLANE_LEASE_SECONDS": value})


def test_number_and_text_that_python_cannot_convert_are_an_invalid_payload() -> None:
    codec = Codec(int)
    with pytest.raises(InvalidPayloadError):
        codec.encode(10**5000, max_bytes=65_536)
    with pytest.raises(InvalidPayloadError):
        codec.decode("[" * 100_000)
