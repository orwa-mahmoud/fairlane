"""What a worker may run is read from one place, and settings that contradict are refused."""

import logging
import os

import pytest

from fairlane import Client, JobRegistry, Settings
from fairlane.configuration.settings import known_variables, unknown_variables
from fairlane.domain.scheduling.capacity import Mode
from fairlane.domain.scheduling.resources import Resources
from fairlane.errors import ConfigurationError
from support.workers import running, until


def test_a_worker_runs_fifty_jobs_first_in_first_out_when_nothing_is_set() -> None:
    capacity = Settings.load({}).capacity
    assert (capacity.mode, capacity.total) == (Mode.FIFO, Resources(tasks=50))
    assert capacity.served == ("interactive", "standard", "heavy")


def test_cpu_and_memory_alone_choose_weighted_mode() -> None:
    environment = {"FAIRLANE_CPU_MILLICORES": "4000", "FAIRLANE_MEMORY_MIB": "8000"}
    capacity = Settings.load({**environment, "FAIRLANE_LANES": "replies:20%-50%"}).capacity
    assert capacity.mode is Mode.WEIGHTED
    assert capacity.total == Resources(cpu_millicores=4000, memory_mib=8000)
    assert capacity.lanes["replies"].kept == Resources(cpu_millicores=800, memory_mib=1600)
    assert capacity.obtainable("replies") == Resources(cpu_millicores=2000, memory_mib=4000)
    assert capacity.obtainable("standard") == Resources(cpu_millicores=3200, memory_mib=6400)


def test_auto_becomes_the_size_of_the_server() -> None:
    environment = {"FAIRLANE_CPU_MILLICORES": "auto", "FAIRLANE_MEMORY_MIB": "AUTO"}
    settings = Settings.load({**environment, "FAIRLANE_LANES": "replies:20%-50%"})
    with pytest.raises(ConfigurationError, match="for_server"):
        _ = settings.capacity
    size = Resources(cpu_millicores=2000, memory_mib=4096)
    capacity = settings.for_server(size).capacity
    assert capacity.total == size
    assert capacity.lanes["replies"].kept == Resources(cpu_millicores=400, memory_mib=819)
    part = Settings(cpu_millicores=500, memory_mib="auto").for_server(size)
    assert part.capacity.total == Resources(cpu_millicores=500, memory_mib=4096)


def test_code_wins_over_the_environment() -> None:
    assert Settings.load({"FAIRLANE_JOBS_AT_ONCE": "7"}, jobs_at_once=9).capacity.total.tasks == 9


@pytest.mark.parametrize(
    ("lanes", "order"),
    [
        ("replies,emails", ("interactive", "replies", "emails", "standard", "heavy")),
        ("replies,standard,emails", ("interactive", "replies", "standard", "emails", "heavy")),
        ("heavy:0-0", ("interactive", "standard")),
        ("replies:50-50", ("replies",)),
    ],
)
def test_lanes_keep_their_order_and_those_without_room_are_not_served(
    lanes: str, order: tuple[str, ...]
) -> None:
    assert Settings(lanes=lanes).capacity.served == order


@pytest.mark.parametrize(
    ("settings", "message"),
    [
        ({"jobs_at_once": 5, "cpu_millicores": 1, "memory_mib": 1}, "Remove jobs_at_once"),
        ({"cpu_millicores": 1000}, "Set memory_mib too"),
        ({"memory_mib": 1000}, "Set cpu_millicores too"),
        ({"jobs_at_once": 0}, "greater than zero"),
        ({"keep_error_messages": "false"}, "must be True or False"),
        ({"lanes": "replies:10"}, "the most it may use"),
        ({"lanes": "replies:many-few"}, "the most it may use"),
        ({"lanes": "replies:10%-20%"}, "numbers of jobs"),
        ({"lanes": "replies:20-10"}, "keeps more than its most"),
        ({"lanes": "replies:30-50,emails:30-50"}, "keeps more free than the worker has"),
        ({"lanes": "replies,replies"}, "twice"),
        ({"lanes": "my lane"}, "letters, digits"),
        ({"lanes": "interactive:0-0,standard:0-0,heavy:0-0"}, "no room for any lane"),
        ({"compute_max": "50%"}, "a number of jobs"),
        ({"cpu_millicores": "auto"}, "Set memory_mib too"),
        ({"jobs_at_once": 5, "cpu_millicores": "auto", "memory_mib": "auto"}, "not both"),
        ({"cpu_millicores": "all", "memory_mib": "auto"}, "greater than zero, or auto"),
        ({"pause_above_memory": "85%"}, "does not look at memory"),
        ({"pause_above_memory": 85, "cpu_millicores": 1, "memory_mib": 1}, "from 1% to 99%"),
        ({"pause_above_memory": "100%", "cpu_millicores": 1, "memory_mib": 1}, "from 1% to 99%"),
        ({"compute_max": 2, "cpu_millicores": 1, "memory_mib": 1}, "a percent"),
        ({"lanes": "a:1-2", "cpu_millicores": 1, "memory_mib": 1}, "percents of the worker"),
        ({"lanes": "a:0%-101%", "cpu_millicores": 1, "memory_mib": 1}, "percents of the worker"),
    ],
)
def test_settings_that_cannot_work_are_refused_with_what_to_change(
    settings: dict[str, int | str], message: str
) -> None:
    with pytest.raises(ConfigurationError, match=message):
        Settings.load({}, **settings)


def test_empty_variables_count_as_not_set() -> None:
    names = ("JOBS_AT_ONCE", "CPU_MILLICORES", "LANES", "COMPUTE_MAX", "KEEP_ERROR_MESSAGES")
    for empty in ("", " "):
        environment = {f"FAIRLANE_{name}": empty for name in names}
        assert Settings.load(environment) == Settings()


@pytest.mark.parametrize(("text", "kept"), [("true", True), ("False", False), (" true ", True)])
def test_error_messages_are_kept_when_the_environment_says_so(text: str, kept: bool) -> None:
    assert Settings.load({}).keep_error_messages is False
    assert Settings.load({"FAIRLANE_KEEP_ERROR_MESSAGES": text}).keep_error_messages is kept


def test_unclear_switch_is_refused() -> None:
    with pytest.raises(ConfigurationError, match="FAIRLANE_KEEP_ERROR_MESSAGES must be true or"):
        Settings.load({"FAIRLANE_KEEP_ERROR_MESSAGES": "maybe"})


@pytest.mark.parametrize("name", ["FAIRLANE_JOBS_AT_ONCE", "FAIRLANE_KEEP_ERROR_MESSAGES"])
def test_refused_variable_is_shown_with_the_quotes_it_came_with(name: str) -> None:
    """Docker passes on the quotes of an environment file as a part of the value."""
    with pytest.raises(ConfigurationError, match=f'{name}.*"10"'):
        Settings.load({name: '"10"'})


def _without_fairlane_variables(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in [key for key in os.environ if key.upper().startswith("FAIRLANE_")]:
        monkeypatch.delenv(name)


async def test_misspelled_variable_warns_once_without_its_value(
    client: Client, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """A worker that starts with a misspelled FAIRLANE_ name still runs, and says so once."""
    _without_fairlane_variables(monkeypatch)
    hidden = "hidden-value-4711"
    monkeypatch.setenv("FAIRLANE_JOB_AT_ONCE", hidden)
    monkeypatch.setenv("FAIRLANE_NOT_A_SETTING", "another-hidden-value")
    with caplog.at_level(logging.WARNING, "fairlane.worker"):
        async with running(client, JobRegistry()) as worker:
            await until(lambda: _worker_is_listed(client, worker.name))
    named = [
        message
        for message in caplog.messages
        if "FAIRLANE_JOB_AT_ONCE" in message or "FAIRLANE_NOT_A_SETTING" in message
    ]
    assert len(named) == 1
    assert "FAIRLANE_JOB_AT_ONCE" in named[0]
    assert "FAIRLANE_NOT_A_SETTING" in named[0]
    assert hidden not in caplog.text
    assert "another-hidden-value" not in caplog.text
    assert "FAIRLANE_JOBS_AT_ONCE" in named[0]


async def test_every_known_variable_gives_no_warning_when_a_worker_starts(
    client: Client, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """Each name Fairlane reads is silent when a worker starts, including those of the command."""
    _without_fairlane_variables(monkeypatch)
    for name in known_variables():
        monkeypatch.setenv(name, "kept-secret-9")
    with caplog.at_level(logging.WARNING, "fairlane.worker"):
        async with running(client, JobRegistry()) as worker:
            await until(lambda: _worker_is_listed(client, worker.name))
    assert "kept-secret-9" not in caplog.text
    assert not any("FAIRLANE_" in message for message in caplog.messages)


def test_unread_fairlane_name_is_unknown_and_a_known_name_in_another_case_is_not() -> None:
    """A test variable is unknown, and case does not make a real setting look unknown."""
    assert unknown_variables({"FAIRLANE_TEST_POSTGRES_URL": "hidden"}) == (
        "FAIRLANE_TEST_POSTGRES_URL",
    )
    assert unknown_variables({"fairlane_jobs_at_once": "5"}) == ()
    assert unknown_variables(dict.fromkeys(known_variables(), "1")) == ()


async def _worker_is_listed(client: Client, name: str) -> bool:
    return any(worker.report.name == name for worker in await client.workers())
