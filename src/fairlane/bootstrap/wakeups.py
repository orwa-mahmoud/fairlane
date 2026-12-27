"""Opens the optional wake-up transport."""

from typing import TYPE_CHECKING

from fairlane.bootstrap.backends import REDIS_DRIVER
from fairlane.domain.jobs.entities import validate_name
from fairlane.errors import ConfigurationError

if TYPE_CHECKING:
    from fairlane.application.wakeup import WakeTransport


def check_namespace(namespace: str, *, named: str = "redis_namespace") -> None:
    """Refuse a Redis namespace that cannot be stored and compared exactly."""
    validate_name(named, namespace)


def open_redis(url: str, *, namespace: str) -> "WakeTransport":
    """Build the Redis transport without connecting, or name the extra it needs."""
    REDIS_DRIVER.load()
    from fairlane.infrastructure.wakeup.redis import RedisWakeups

    check_namespace(namespace)
    try:
        return RedisWakeups(url.strip(), namespace=namespace)
    except ValueError:  # Its text may repeat a part of the password.
        raise ConfigurationError(
            "The Redis URL cannot be read. Write it like redis://user:password@host:6379/0, with "
            "%40 for an @ in the password, %2F for a / and so on for other signs."
        ) from None
