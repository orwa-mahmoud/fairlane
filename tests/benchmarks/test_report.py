"""Benchmark summaries say what they are based on and leave out what is not supported."""

import copy
from typing import Any

import pytest

from benchmarks.measure import Trial
from benchmarks.report import InvalidComparisonError, as_text, compare, summarise
from benchmarks.workloads import plan

MACHINE = {
    "revision": "a" * 40,
    "uncommitted_changes": False,
    "python": "3.12.13",
    "processor": "test",
    "processor_count": 4,
    "memory_mib": 1024,
    "platform": "test",
    "engine": "sqlite",
}


def trial(number: int, samples: int, *, expected: int) -> dict[str, Any]:
    made = Trial(number=number, expected_samples=expected, completed_jobs=samples)
    made.elapsed_seconds, made.cost = 2.0, {"cpu_seconds": float(number)}
    for index in range(samples):
        made.add("delay", float(index))
    made.check()
    return vars(made)


def result(*trials: dict[str, Any]) -> dict[str, Any]:
    return {
        "workload": "waits",
        "options": {"jobs": 20},
        "seed": 1,
        "warmup": 0,
        "environment": dict(MACHINE),
        "trials": list(trials),
    }


def test_trial_that_ended_early_is_named_and_left_out() -> None:
    mixed = result(trial(1, 20, expected=20), trial(2, 7, expected=20), trial(3, 0, expected=20))
    summary = summarise(mixed)
    assert summary["complete_trials"] == 1
    assert summary["samples"]["delay"]["count"] == 20
    assert summary["jobs_per_second"] == 10
    text = as_text(mixed)
    assert "trial 2 excluded: delay: 7 of 20 samples were taken" in text
    assert "trial 3 excluded: nothing was measured" in text
    assert "no result" in as_text(result(trial(1, 3, expected=20)))


def test_percentiles_need_enough_samples() -> None:
    few = summarise(result(trial(1, 10, expected=10)))["samples"]["delay"]
    assert (few["median"], few["p95"], few["p99"]) == (4.5, None, None)
    many = summarise(result(trial(1, 100, expected=100)))["samples"]["delay"]
    assert (many["p95"], many["p99"], many["max"]) == (94, 98, 99)


def test_results_from_different_conditions_are_not_compared() -> None:
    before = result(trial(1, 20, expected=20))
    assert "delay median: 9500.0 ms to 9500.0 ms" in compare(before, copy.deepcopy(before))
    other = copy.deepcopy(before)
    other["environment"]["processor"] = "another"
    other["seed"] = 2
    with pytest.raises(InvalidComparisonError, match=r"seed differs.*processor differs"):
        compare(before, other)
    partial = result(trial(1, 20, expected=20), trial(2, 1, expected=20))
    with pytest.raises(InvalidComparisonError, match="incomplete trials"):
        compare(before, partial)


def test_a_seed_always_gives_the_same_workload() -> None:
    first = plan(7, 50, tenants=3, keys=4)
    assert first == plan(7, 50, tenants=3, keys=4)
    assert first != plan(8, 50, tenants=3, keys=4)
