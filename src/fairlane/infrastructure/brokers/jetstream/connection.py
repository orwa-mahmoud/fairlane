"""Opens a connection to NATS."""

from os import fspath
from typing import Final

import nats
from nats.aio.client import Client
from nats.errors import Error

from fairlane.errors import BrokerError, ConfigurationError
from fairlane.infrastructure.brokers.jetstream.settings import Nats

CONNECT_SECONDS: Final = 5


async def connect(server: Nats) -> Client:
    """Connect once. A connection that is lost is not opened again by itself."""
    causes: list[Exception] = []

    async def remember(cause: Exception) -> None:
        """Keep why each server failed. The client itself only says that none is left."""
        causes.append(cause)

    credentials = None if server.credentials is None else fspath(server.credentials)
    try:
        return await nats.connect(
            servers=list(server.servers),
            name="fairlane",
            user=server.user,
            password=server.password,
            token=server.token,
            user_credentials=credentials,
            tls=server.tls,
            allow_reconnect=False,
            max_reconnect_attempts=1,
            reconnect_time_wait=0,
            connect_timeout=CONNECT_SECONDS,
            error_cb=remember,
        )
    except ModuleNotFoundError as exc:
        raise ConfigurationError(
            "A credentials file of NATS needs one more package. Install nats-py[nkeys]."
        ) from exc
    except (Error, OSError) as exc:
        raise BrokerError(
            "NATS cannot be reached. Check that it runs, its address and how to sign in."
        ) from (causes[-1] if causes else exc)
