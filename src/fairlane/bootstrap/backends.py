"""Supported backends and the optional drivers they need."""

from dataclasses import dataclass
from enum import StrEnum
from importlib import import_module
from importlib.util import find_spec
from typing import TYPE_CHECKING

from fairlane.errors import MissingDriverError, UnknownBackendError

if TYPE_CHECKING:
    from types import ModuleType


class Backend(StrEnum):
    """A database that can hold the queue."""

    SQLITE = "sqlite"
    POSTGRES = "postgres"
    MYSQL = "mysql"
    SQLSERVER = "sqlserver"


URL_ALIASES = {"postgresql": Backend.POSTGRES, "mssql": Backend.SQLSERVER}
"""URL schemes other tools use for the same databases."""


@dataclass(frozen=True, slots=True)
class Driver:
    """The client module a feature imports and the extra that installs it."""

    feature: str
    module: str
    extra: str | None

    @property
    def installed(self) -> bool:
        return find_spec(self.module) is not None

    def load(self) -> "ModuleType":
        """Import the driver, or name the extra that provides it."""
        if self.extra is not None and not self.installed:
            raise MissingDriverError(self.feature, self.extra)
        return import_module(self.module)


BACKEND_DRIVERS = {
    Backend.SQLITE: Driver("SQLite", "sqlite3", None),
    Backend.POSTGRES: Driver("PostgreSQL", "asyncpg", "postgres"),
    Backend.MYSQL: Driver("MySQL", "asyncmy", "mysql"),
    Backend.SQLSERVER: Driver("SQL Server", "mssql_python", "sqlserver"),
}
RABBITMQ_DRIVER = Driver("RabbitMQ", "aio_pika", "rabbitmq")
KAFKA_DRIVER = Driver("Kafka", "aiokafka", "kafka")
SQS_DRIVER = Driver("Amazon SQS", "aiobotocore", "sqs")
NATS_DRIVER = Driver("NATS JetStream", "nats", "nats")
REDIS_DRIVER = Driver("Redis wake-ups", "redis", "redis")
WEB_SERVER = Driver("The admin page on its own", "uvicorn", "ui")
OPENTELEMETRY_DRIVER = Driver("OpenTelemetry", "opentelemetry", "opentelemetry")
DRIVERS = (
    *BACKEND_DRIVERS.values(),
    REDIS_DRIVER,
    RABBITMQ_DRIVER,
    KAFKA_DRIVER,
    SQS_DRIVER,
    NATS_DRIVER,
    WEB_SERVER,
    OPENTELEMETRY_DRIVER,
)
"""Everything that ``fairlane doctor`` looks for."""


def parse_backend(name: str) -> Backend:
    """Return the named backend, or list the supported names."""
    try:
        return Backend(name)
    except ValueError as exc:
        raise UnknownBackendError(name, tuple(Backend)) from exc
