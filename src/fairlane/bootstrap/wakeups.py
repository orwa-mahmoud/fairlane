"""Opens the optional wake-up transport."""

from typing import TYPE_CHECKING

from fairlane.bootstrap.backends import REDIS_DRIVER
from fairlane.domain.jobs.entities import validate_name

if TYPE_CHECKING:
    from fairlane.application.wakeup import WakeTransport


def open_redis(url: str, *, namespace: str) -> "WakeTransport":
    """Build the Redis transport without connecting, or name the extra it needs."""
    REDIS_DRIVER.load()
    from fairlane.infrastructure.wakeup.redis import RedisWakeups

    validate_name("redis_namespace", namespace)
    return RedisWakeups(url, namespace=namespace)
