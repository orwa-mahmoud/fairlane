"""Random spread, so that processes started together do not act together."""

from random import SystemRandom

_RANDOM = SystemRandom()


def between(low: float, high: float) -> float:
    return _RANDOM.uniform(low, high)
